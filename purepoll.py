#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
wx_poller.py — Continuous producer (Standard SQS)

Config (poller_config.json):
{
  "output_queue_url": "https://sqs.us-east-2.amazonaws.com/123456789012/weather-klga",
  "endpoint_url": "https://aviationweather.gov/api/data/metar",
  "station": "KLGA",
  "poll_interval": 120,   // kept for compatibility; not used by schedule
  "hot_minute": 53        // active 1 Hz polling during this minute each hour
}

Behavior:
- Runs continuously (no start/stop window).
- HOT minute (hh:hot_minute:00–hh:hot_minute:59): aggressive conditional GET (ETag) + quick retries.
- NORMAL: aligned 5-minute cadence, sleeping to the earlier of (next 5-min boundary, next hot minute).
- On each *new* observation (obsTime strictly increases): send Standard SQS message:
    {
      "station": "<station>",
      "tempF": <int>,
      "obsEpoch": <int>,        // obsTime (UTC, seconds since epoch)
      "sentNs": "<ns since epoch>"  // captured at send-time
    }
- SQS client region is derived **from output_queue_url** (e.g., us-east-2), avoiding region mismatches.
"""

import argparse
import json
import logging
import sys
import time
import random
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple, List

import requests
import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError


# -------------------------- Logging --------------------------

def setup_logger() -> logging.Logger:
    logger = logging.getLogger("wx-poller")
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S%z"))
    logger.addHandler(handler)
    return logger


# -------------------------- Data classes --------------------------

@dataclass
class PollerConfig:
    output_queue_url: str
    endpoint_url: str
    station: str
    poll_interval: int  # kept for compatibility
    hot_minute: int     # e.g., 53


# -------------------------- Config I/O --------------------------

def _require_str(obj: Dict[str, Any], key: str) -> str:
    v = obj.get(key)
    if not isinstance(v, str) or not v.strip():
        raise RuntimeError(f"config {key} missing/invalid")
    return v.strip()

def load_config(path: str) -> PollerConfig:
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception as e:
        raise RuntimeError(f"failed to load config '{path}': {e}") from e

    if not isinstance(raw, dict):
        raise RuntimeError("config root must be an object")

    output_queue_url = _require_str(raw, "output_queue_url")
    endpoint_url     = _require_str(raw, "endpoint_url")
    station          = str(raw.get("station", "KLGA")).strip() or "KLGA"
    poll_interval    = int(raw.get("poll_interval", 120))
    hot_minute       = int(raw.get("hot_minute", 53))

    if poll_interval <= 0:
        raise RuntimeError("config poll_interval must be positive")
    if not (0 <= hot_minute <= 59):
        raise RuntimeError("config hot_minute must be 0..59")

    return PollerConfig(
        output_queue_url=output_queue_url,
        endpoint_url=endpoint_url,
        station=station,
        poll_interval=poll_interval,
        hot_minute=hot_minute,
    )


# -------------------------- Time helpers --------------------------

def local_now() -> datetime:
    return datetime.now().astimezone()

def _next_5min_boundary(now: datetime) -> datetime:
    add = (5 - (now.minute % 5)) % 5
    candidate = now.replace(second=0, microsecond=0) + timedelta(minutes=add)
    if candidate <= now.replace(microsecond=0):
        candidate += timedelta(minutes=5)
    return candidate

def _seconds_until(target: datetime, now: datetime) -> int:
    # ceil to next second, min 1
    return max(1, int((target - now).total_seconds() + 0.999))

def compute_sleep(hot_minute: int, *, treat_hot_as_active: bool = True) -> int:
    """
    If treat_hot_as_active: return 1s during the hot minute.
    Otherwise: sleep to earlier of (next 5-min boundary, next hh:hot_minute:00).
    """
    now = local_now()
    if treat_hot_as_active and now.minute == hot_minute:
        return 1

    base = now.replace(second=0, microsecond=0)
    next_hour = base.replace(minute=0) + timedelta(hours=1)
    if now.minute < hot_minute:
        next_hot = base.replace(minute=hot_minute)
    else:
        next_hot = next_hour.replace(minute=hot_minute)

    next_5 = _next_5min_boundary(now)
    target = next_hot if next_hot <= next_5 else next_5
    return _seconds_until(target, now)


# -------------------------- AWC fetch + parse --------------------------

def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0

def latest_temp_f_and_obs(record: Dict[str, Any]) -> Optional[Tuple[int, int]]:
    """
    From a METAR record, produce (tempF_int, obsTime_epoch). Return None if missing.
    """
    if record is None:
        return None
    t_c = record.get("temp")
    obs = record.get("obsTime")
    if t_c is None or obs is None:
        return None
    temp_f_int = int(round(c_to_f(float(t_c))))
    return (int(temp_f_int), int(obs))

def _base_headers(hot: bool) -> Dict[str, str]:
    h = {
        "User-Agent": "wx-poller/2.1 (+contact@example.com)",
        "Accept": "application/json",
    }
    if hot:
        h.update({
            "Cache-Control": "no-cache, max-age=0",
            "Pragma": "no-cache",
            "Connection": "close",
            "Accept-Encoding": "identity",
        })
    return h

def _http_get_json(
    endpoint: str,
    station: str,
    last_etag: Optional[str],
    hot: bool,
    *,
    use_nonce: bool,
    timeout_s: float,
    logger: logging.Logger,
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str], Dict[str, Any]]:
    params = {"ids": station, "format": "json", "hours": "1"}
    if use_nonce:
        params["_"] = f"{time.time_ns()}-{random.randint(0, 9999)}"

    headers = _base_headers(hot)
    if last_etag:
        headers["If-None-Match"] = last_etag

    r = requests.get(endpoint, params=params, headers=headers, timeout=timeout_s)
    status = r.status_code
    ctype = (r.headers.get("Content-Type") or "").lower()
    etag  = r.headers.get("ETag")
    age   = r.headers.get("Age")
    xcache = r.headers.get("X-Cache")
    date_hdr = r.headers.get("Date")
    clen = r.headers.get("Content-Length")
    head_snippet = (r.content[:200].decode("utf-8", errors="replace").strip() if r.content else "")

    dbg = {"status": status, "ctype": ctype, "etag": etag, "age": age, "xcache": xcache, "date": date_hdr, "len": clen}

    if status == 304:
        return None, (etag or last_etag), dbg

    r.raise_for_status()

    if not r.content:
        return None, etag, dbg
    if "application/json" not in ctype and not (head_snippet.startswith("[") or head_snippet.startswith("{")):
        return None, etag, dbg

    try:
        data = r.json()
    except Exception:
        return None, etag, dbg

    recs = data if isinstance(data, list) else (data.get("data") or [])
    if not recs:
        return None, etag, dbg

    return recs, etag, dbg

def fetch_latest(
    endpoint: str,
    station: str,
    last_etag: Optional[str],
    hot_mode: bool,
    logger: logging.Logger,
) -> Tuple[Optional[Dict[str, Any]], Optional[str], Dict[str, Any]]:
    if not hot_mode:
        recs, etag, dbg = _http_get_json(endpoint, station, last_etag, False, use_nonce=False, timeout_s=20.0, logger=logger)
        if not recs:
            return None, etag, dbg
        return max(recs, key=lambda x: x.get("obsTime", 0)), etag, dbg

    # HOT minute: short timeouts, quick retries; add nonce after first try
    max_tries = 16
    for i in range(1, max_tries + 1):
        use_nonce = (i > 1)
        timeout_s = 10.0
        try:
            recs, etag, dbg = _http_get_json(endpoint, station, last_etag, True, use_nonce=use_nonce, timeout_s=timeout_s, logger=logger)
        except requests.RequestException as e:
            logger.info(f"HOT GET failed try {i}/{max_tries}: {e}")
            time.sleep(0.25 + random.uniform(0, 0.25))
            continue

        if not recs:
            time.sleep(0.25 + random.uniform(0, 0.25))
            continue

        return max(recs, key=lambda x: x.get("obsTime", 0)), etag, dbg

    return None, last_etag, {}


# -------------------------- SQS (Standard) --------------------------

_REGION_RE = re.compile(
    r"^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/[^/]+/[^/]+$",
    flags=re.IGNORECASE,
)

def _region_from_queue_url(queue_url: str) -> str:
    """
    Extract region from a standard SQS queue URL, e.g.:
      https://sqs.us-east-2.amazonaws.com/123456789012/queueName  -> us-east-2
    """
    m = _REGION_RE.match(queue_url.strip())
    if not m:
        raise RuntimeError(f"Unable to parse region from queue URL: {queue_url!r}")
    return m.group(1)

def build_sqs_client_from_queue_url(queue_url: str, profile: Optional[str]) -> Any:
    region = _region_from_queue_url(queue_url)
    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    return session.client(
        "sqs",
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"})
    )

def send_standard_message(sqs, queue_url: str, body: str) -> Optional[str]:
    resp = sqs.send_message(QueueUrl=queue_url, MessageBody=body)
    return resp.get("MessageId")


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Continuous weather poller → Standard SQS (minimal messages).")
    ap.add_argument("--config", default="poller_config.json", help="Path to poller config (default: poller_config.json)")
    ap.add_argument("--profile", default=None, help="AWS profile for SQS client (optional)")
    args = ap.parse_args()

    try:
        cfg = load_config(args.config)
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(2)

    logger.info(f"Config OK. Station={cfg.station} Endpoint={cfg.endpoint_url} HotMinute=:{cfg.hot_minute:02d}")
    logger.info("Mode: Continuous (no start/stop window). HOT minute → 1 Hz; otherwise 5-min aligned.")

    # Build SQS (Standard) using region parsed from the queue URL
    try:
        sqs = build_sqs_client_from_queue_url(cfg.output_queue_url, args.profile)
        # preflight
        pre = {"hello": "wx-poller", "time_unix_nano": time.time_ns()}
        mid = send_standard_message(sqs, cfg.output_queue_url, json.dumps(pre, ensure_ascii=False))
        logger.info(f"SQS pre-flight OK (MessageId={mid})")
    except (BotoCoreError, ClientError, RuntimeError) as e:
        logger.error(f"SQS pre-flight failed: {e}")
        sys.exit(1)

    last_obs_epoch_seen: Optional[int] = None
    last_etag: Optional[str] = None

    try:
        while True:
            hot_mode = (local_now().minute == cfg.hot_minute)

            # Fetch latest record
            rec, etag, dbg = fetch_latest(cfg.endpoint_url, cfg.station, last_etag, hot_mode, logger)
            if etag:
                last_etag = etag

            got = latest_temp_f_and_obs(rec) if rec is not None else None

            if not got:
                sleep_s = 1 if hot_mode else compute_sleep(cfg.hot_minute)
                if hot_mode:
                    logger.info(f"HOT no usable data; sleep {sleep_s}s. dbg={dbg}")
                else:
                    logger.info(f"No data; sleep {sleep_s}s. dbg={dbg}")
                time.sleep(sleep_s)
                continue

            tempF, obs_epoch = got

            # Deduplicate by obsTime
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                sleep_s = 1 if hot_mode else compute_sleep(cfg.hot_minute)
                logger.info(
                    f"Duplicate/old obs @ {datetime.fromtimestamp(obs_epoch, tz=timezone.utc).isoformat()} "
                    f"tempF={tempF}; sleep {sleep_s}s. dbg={dbg}"
                )
                time.sleep(sleep_s)
                continue

            # New observation accepted → publish minimal message
            last_obs_epoch_seen = obs_epoch
            payload = {
                "station": cfg.station,
                "tempF": int(tempF),
                "obsEpoch": int(obs_epoch),     # UTC epoch seconds from obsTime
                "sentNs": str(time.time_ns()),  # send-time in ns
            }
            body = json.dumps(payload, ensure_ascii=False)
            try:
                msg_id = send_standard_message(sqs, cfg.output_queue_url, body)
                logger.info(
                    f"SENT station={cfg.station} obs={datetime.fromtimestamp(obs_epoch, tz=timezone.utc).isoformat()} "
                    f"tempF={tempF} MessageId={msg_id}"
                )
            except (BotoCoreError, ClientError) as e:
                logger.error(f"SEND FAILED: {e}")

            # After first fresh obs in the hot minute, exit hot polling immediately
            if hot_mode:
                sleep_s = compute_sleep(cfg.hot_minute, treat_hot_as_active=False)
                logger.info(f"HOT obs captured; switch to NORMAL. Next sleep {sleep_s}s.")
            else:
                sleep_s = compute_sleep(cfg.hot_minute)
                logger.info(f"Next sleep {sleep_s}s.")
            time.sleep(sleep_s)

    except KeyboardInterrupt:
        logger.info("Interrupted by user; exiting.")

if __name__ == "__main__":
    main()
