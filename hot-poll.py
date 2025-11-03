import argparse
import json
import logging
import sys
import time
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import boto3
import requests
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError
import re

# -------------------------- Logging --------------------------

def setup_logger() -> logging.Logger:
    logger = logging.getLogger("wx-hot2")
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S%z"))
    logger.addHandler(handler)
    return logger


# -------------------------- Config --------------------------

@dataclass
class PollerConfig:
    output_queue_url: str
    endpoint_url: str
    station: str
    poll_interval: int
    hot_minute: int   # e.g., 53 (HOT window spans minute 53 & 54)


def _require_str(obj: Dict[str, Any], key: str) -> str:
    v = obj.get(key)
    if not isinstance(v, str) or not v.strip():
        raise RuntimeError(f"config {key} missing/invalid")
    return v.strip()


def _coerce_int(x: Any) -> int:
    if isinstance(x, bool):
        raise ValueError("boolean not allowed for integer")
    if isinstance(x, int):
        return x
    s = str(x).strip()
    if s.lstrip("+-").isdigit():
        return int(s)
    f = float(s)
    if f.is_integer():
        return int(f)
    raise ValueError(f"non-integer value: {x!r}")


def load_config(path: str, logger: logging.Logger) -> PollerConfig:
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception as e:
        raise RuntimeError(f"failed to load config '{path}': {e}") from e

    if not isinstance(raw, dict):
        raise RuntimeError("config root must be an object")

    out_q = _require_str(raw, "output_queue_url")
    endpoint_url = _require_str(raw, "endpoint_url")
    station = _require_str(raw, "station")
    poll_interval = _coerce_int(raw.get("poll_interval", 120))
    hot_minute = _coerce_int(raw.get("hot_minute", 53))

    if not (0 <= hot_minute <= 59):
        raise RuntimeError("hot_minute must be 0..59")

    return PollerConfig(
        output_queue_url=out_q,
        endpoint_url=endpoint_url,
        station=station,
        poll_interval=poll_interval,
        hot_minute=hot_minute,
    )


# -------------------------- Time helpers (LOCAL TZ) --------------------------

def local_now() -> datetime:
    return datetime.now().astimezone()


def _next_5min_boundary(now: datetime) -> datetime:
    add = (5 - (now.minute % 5)) % 5
    candidate = (now.replace(second=0, microsecond=0) + timedelta(minutes=add))
    if candidate <= now.replace(microsecond=0):
        candidate += timedelta(minutes=5)
    return candidate


def _next_hot_start(now: datetime, hot_minute: int) -> datetime:
    """
    Next occurrence of the hot_minute in local time (second=0).
    If we've already passed it this hour, roll to next hour.
    """
    candidate = now.replace(minute=hot_minute, second=0, microsecond=0)
    if candidate <= now.replace(microsecond=0):
        candidate += timedelta(hours=1)
    return candidate


def _seconds_until(target: datetime, now: datetime) -> int:
    # ceil to next second, min 1
    return max(1, int((target - now).total_seconds() + 0.999))


def in_hot_window(hot_minute: int, t: Optional[datetime] = None) -> bool:
    """
    HOT2 window spans two minutes: [hot_minute, hot_minute+1] inclusive.
    Example: hot_minute=53 -> minutes 53 and 54 are HOT.
    """
    now = t or local_now()
    return now.minute == hot_minute or now.minute == ((hot_minute + 1) % 60)


def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0


def latest_temp_f_and_obs(record: Dict[str, Any]) -> Optional[Tuple[int, int, str]]:
    """
    From a METAR record, produce (tempF_int, obsTime_epoch, metarType_str).
    """
    if record is None:
        return None
    t_c = record.get("temp")
    obs = record.get("obsTime")
    mtype = (record.get("metarType") or "").upper()
    if t_c is None or obs is None:
        return None
    temp_f_int = int(round(c_to_f(float(t_c))))
    return (int(temp_f_int), int(obs), mtype)


def obs_iso_utc(epoch: int) -> str:
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except Exception:
        return str(epoch)


def obs_local_dt(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=local_now().tzinfo)


# -------------------------- SQS (Standard) --------------------------

REGION_RE = re.compile(
    r"^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/[^/]+/([^/]+)$",
    flags=re.IGNORECASE,
)

def _parse_region_and_name_from_url(queue_url: str) -> Tuple[str, str]:
    """
    Extract region and queue name from full SQS URL.
    Raises if it cannot parse.
    """
    m = REGION_RE.match(queue_url.strip())
    if not m:
        raise RuntimeError(f"Unable to parse region/name from queue URL: {queue_url!r}")
    region = m.group(1)
    qname = m.group(2)
    return region, qname


def build_sqs_client_for_queue(queue_url: str, profile: Optional[str]) -> Any:
    region, _ = _parse_region_and_name_from_url(queue_url)
    session = boto3.Session(profile_name=profile) if profile else boto3.Session()
    return session.client(
        "sqs",
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"})
    )


def ensure_queue_exists(sqs, queue_url: str, logger: logging.Logger) -> None:
    """
    For Standard SQS: if the given queue URL doesn't exist, attempt to create it using the inferred queue name.
    No attributes are set (defaults to Standard).
    """
    try:
        sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])
        return
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code != "AWS.SimpleQueueService.NonExistentQueue":
            # Might be access issue or other; re-raise
            raise

    # Create
    region, qname = _parse_region_and_name_from_url(queue_url)
    logger.info(f"Queue not found; creating Standard queue name={qname} in region={region}")
    try:
        resp = sqs.create_queue(QueueName=qname, Attributes={})
        created_url = resp.get("QueueUrl")
        if not created_url:
            logger.warning("create_queue returned no QueueUrl; continuing with configured URL anyway.")
        else:
            logger.info(f"Created queue at {created_url}")
    except ClientError as e:
        logger.error(f"create_queue failed: {e}")
        raise


def send_standard_message(sqs, queue_url: str, body: str) -> Optional[str]:
    resp = sqs.send_message(QueueUrl=queue_url, MessageBody=body)
    return resp.get("MessageId")


# -------------------------- HTTP (no ETag path) --------------------------

UA_BASE = "wx-hot2/1.0 (+contact@example.com)"

def _make_hot_headers(alt: bool) -> Dict[str, str]:
    """
    Aggressive cache-busting headers (no ETag), varied representation.
    alt=False/True toggles Accept variants to avoid sticky variants.
    """
    if not alt:
        accept = "application/json"
        enc = "identity"
    else:
        accept = "application/json;q=1, */*;q=0.8"
        enc = "identity"

    return {
        "User-Agent": f"{UA_BASE} hot",
        "Accept": accept,
        "Accept-Encoding": enc,
        "Cache-Control": "no-store, no-cache, max-age=0, must-revalidate",
        "Pragma": "no-cache",
        "Connection": "close",
    }


def _make_normal_headers() -> Dict[str, str]:
    return {
        "User-Agent": f"{UA_BASE} normal",
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "Connection": "close",
    }


def _http_get_once(
    endpoint_url: str,
    station: str,
    hot: bool,
    alt_variant: bool,
    timeout_s: float,
) -> Tuple[Optional[List[Dict[str, Any]]], Dict[str, Any]]:
    """
    Single GET. No If-None-Match/ETag handling.
    Returns (list_or_None, debug_headers)
    """
    params = {"ids": station, "format": "json", "hours": "1"}
    if hot:
        nonce = f"{time.time_ns()}-{random.randint(1000, 9999)}"
        params["_"] = nonce

    headers = _make_hot_headers(alt_variant) if hot else _make_normal_headers()

    with requests.Session() as s:
        r = s.get(endpoint_url, params=params, headers=headers, timeout=timeout_s)
        status = r.status_code
        ctype = (r.headers.get("Content-Type") or "").lower()
        etag  = r.headers.get("ETag")
        age   = r.headers.get("Age")
        xcache = r.headers.get("X-Cache")
        date_hdr = r.headers.get("Date")
        clen = r.headers.get("Content-Length")
        head_snippet = (r.content[:200].decode("utf-8", errors="replace").strip() if r.content else "")

        dbg = {
            "status": status,
            "ctype": ctype,
            "etag": etag,
            "age": age,
            "xcache": xcache,
            "date": date_hdr,
            "len": clen,
        }

        if status != 200:
            if status == 204:
                return None, dbg
            r.raise_for_status()

        if not r.content:
            return None, dbg
        if "application/json" not in ctype and not (head_snippet.startswith("[") or head_snippet.startswith("{")):
            return None, dbg

        try:
            data = r.json()
        except Exception:
            return None, dbg

        recs = data if isinstance(data, list) else (data.get("data") or [])
        if not recs:
            return None, dbg

        return recs, dbg


def fetch_latest_noetag(
    endpoint_url: str,
    station: str,
    mode_hot: bool,
    attempt_idx: int,
    logger: logging.Logger,
) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
    """
    Perform one fetch (no ETag). In HOT, vary Accept/headers each attempt and add nonce.
    Returns (newest_record_or_None, dbg_headers)
    """
    alt_variant = bool(attempt_idx % 2)
    timeout_s = 10.0 if mode_hot else 20.0

    try:
        recs, dbg = _http_get_once(endpoint_url, station, mode_hot, alt_variant, timeout_s)
    except requests.RequestException as e:
        logger.warning(f"HTTP GET failed: {e}")
        return None, {}

    if not recs:
        return None, dbg

    newest = max(recs, key=lambda x: x.get("obsTime", 0))
    return newest, dbg


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Continuous METAR poller (HOT2 freshness) → Standard SQS.")
    ap.add_argument("--config", default="poller_config.json", help="Path to poller config (default: poller_config.json)")
    ap.add_argument("--profile", default=None, help="AWS profile for SQS client (optional)")
    args = ap.parse_args()

    try:
        cfg = load_config(args.config, logger)
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(2)

    # SQS client & queue existence
    try:
        sqs = build_sqs_client_for_queue(cfg.output_queue_url, args.profile)
        ensure_queue_exists(sqs, cfg.output_queue_url, logger)
        # Preflight hello
        hello = {"hello": "wx-hot2", "time_unix_nano": time.time_ns()}
        send_standard_message(sqs, cfg.output_queue_url, json.dumps(hello, ensure_ascii=False))
        logger.info("SQS pre-flight OK")
    except (BotoCoreError, ClientError, RuntimeError) as e:
        logger.error(f"SQS setup/pre-flight failed: {e}")
        sys.exit(1)

    station = cfg.station
    endpoint = cfg.endpoint_url

    logger.info(
        f"Config OK. Station={station} Endpoint={endpoint} "
        f"Mode=HOT2(no ETag) HotMinute={cfg.hot_minute} (2-min window) Continuous service."
    )

    last_obs_epoch_seen: Optional[int] = None

    try:
        attempt_ctr = 0  # used to alternate Accept variants in HOT
        while True:
            now = local_now()
            mode_hot = in_hot_window(cfg.hot_minute, now)

            # One fetch
            rec, dbg = fetch_latest_noetag(endpoint, station, mode_hot, attempt_idx=attempt_ctr, logger=logger)
            attempt_ctr += 1

            if mode_hot:
                # Log every HOT attempt’s metadata
                logger.info(f"HOT attempt meta: {dbg if dbg else {}}")

            got = latest_temp_f_and_obs(rec) if rec is not None else None

            if not got:
                # No usable data; sleep cadence based on mode
                if mode_hot:
                    logger.info(f"HOT no usable data; sleep 1s. dbg={dbg if dbg else {}}")
                    time.sleep(1)
                else:
                    # NORMAL: Align to earlier of next 5-min boundary OR next HOT start
                    target_boundary = _next_5min_boundary(now)
                    target_hotstart = _next_hot_start(now, cfg.hot_minute)
                    target = min(target_boundary, target_hotstart)
                    sleep_s = _seconds_until(target, now)
                    logger.info(f"No data; sleep {sleep_s}s.")
                    time.sleep(sleep_s)
                continue

            tempF, obs_epoch, metar_type = got
            obs_utc = obs_iso_utc(obs_epoch)
            obs_loc_dt = obs_local_dt(obs_epoch)

            # Duplicate / older check
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                if mode_hot:
                    logger.info(f"HOT duplicate/old obs @ {obs_utc} tempF={tempF}; sleep 1s. dbg={dbg if dbg else {}}")
                    time.sleep(1)
                else:
                    target_boundary = _next_5min_boundary(now)
                    target_hotstart = _next_hot_start(now, cfg.hot_minute)
                    target = min(target_boundary, target_hotstart)
                    sleep_s = _seconds_until(target, now)
                    logger.info(f"Duplicate/old obs @ {obs_utc} tempF={tempF}; sleep {sleep_s}s.")
                    time.sleep(sleep_s)
                continue

            # New observation accepted
            last_obs_epoch_seen = obs_epoch
            logger.info(
                f"RECV obs @ {obs_utc} | local={obs_loc_dt.isoformat()} tempF={tempF} "
                f"(rawC={rec.get('temp') if rec else None}, type={metar_type or 'METAR'})"
            )

            # Emit to SQS
            payload = {
                "station": station,
                "tempF": int(tempF),
                "obsEpoch": int(obs_epoch),
                "sentNs": str(time.time_ns()),
            }
            try:
                mid = send_standard_message(sqs, cfg.output_queue_url, json.dumps(payload, ensure_ascii=False))
                logger.info(f"SENT wx obs to queue (MessageId={mid})")
            except (BotoCoreError, ClientError) as e:
                logger.error(f"SEND FAILED: {e}")

            # Decide next sleep
            now = local_now()
            if mode_hot:
                # TOP RULE: after fresh obs, immediately drop back to NORMAL cadence
                target_boundary = _next_5min_boundary(now)
                target_hotstart = _next_hot_start(now, cfg.hot_minute)
                target = min(target_boundary, target_hotstart)
                sleep_s = _seconds_until(target, now)
                logger.info(f"HOT fresh obs captured; switching to NORMAL. Next sleep {sleep_s}s.")
                time.sleep(sleep_s)
            else:
                target_boundary = _next_5min_boundary(now)
                target_hotstart = _next_hot_start(now, cfg.hot_minute)
                target = min(target_boundary, target_hotstart)
                sleep_s = _seconds_until(target, now)
                logger.info(f"Next sleep {sleep_s}s.")
                time.sleep(sleep_s)

    except KeyboardInterrupt:
        logger.info("Interrupted by user; exiting.")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
