#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
live_weather_triggers.py

Reads config.json with:
{
  "QUEUE_URL": "https://sqs.us-east-2.amazonaws.com/146668382264/poly.fifo",
  "group-id": "poly-group-1",

  "station": "KLGA",
  "start_time": "08:00",     // HH:MM (local time)
  "end_time":   "18:00",     // HH:MM (local time)
  "start_day":  "today",     // "today" or "tomorrow"
  "poll_interval": 120,      // seconds

  "items": [
    {"Name": "...", "Value": 60, "Direction": "No",  "Quantity": 100, "Price": 0.01},
    {"Name": "...", "Value": 61, "Direction": "Yes", "Quantity": 100, "Price": 0.01}
  ]
}

- SQS preflight (hello)
- Waits for start window (local time), polls latest METAR (no history) every poll_interval seconds
- For each **new** observation, converts temp °C → int °F (rounded), applies triggers:
    * "No":  tempF >  Value  → send once
    * "Yes": tempF >= Value  → send once
- Logs every obs received and every payload sent
- Exits when all items triggered OR when end_time passes

CLI:
  python live_weather_triggers.py --config config.json [--profile default]
"""

import argparse
import json
import logging
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

# Provided by you
from earnings_extractor.sqs_send import make_client, send_text_message, SqsError

AWC_URL = "https://aviationweather.gov/api/data/metar"


# -------------------------- Logging --------------------------

def setup_logger() -> logging.Logger:
    logger = logging.getLogger("wx-triggers")
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S%z"))
    logger.addHandler(handler)
    return logger


# -------------------------- Data classes --------------------------

@dataclass
class Item:
    name: str
    value: int          # integer threshold
    direction: str      # "Yes" or "No"
    quantity: int
    price: float
    triggered: bool = False

@dataclass
class Config:
    queue_url: str
    group_id: str
    station: str
    start_time: str
    end_time: str
    start_day: str
    poll_interval: int
    items: List[Item]


# -------------------------- Config I/O --------------------------

def coerce_int(val: Any) -> int:
    if isinstance(val, bool):
        raise ValueError("boolean not allowed where int expected")
    if isinstance(val, int):
        return val
    s = str(val).strip()
    if s.lstrip("+-").isdigit():
        return int(s)
    f = float(s)  # may raise
    if f.is_integer():
        return int(f)
    raise ValueError(f"non-integer value: {val!r}")

def load_config(path: str, logger: logging.Logger) -> Config:
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception as e:
        raise RuntimeError(f"failed to load config '{path}': {e}") from e

    if not isinstance(raw, dict):
        raise RuntimeError("config root must be an object")

    qurl = raw.get("QUEUE_URL")
    gid = raw.get("group-id")

    station = raw.get("station", "KLGA")
    start_time = raw.get("start_time", "08:00")
    end_time = raw.get("end_time", "18:00")
    start_day = str(raw.get("start_day", "today")).strip().lower()
    poll_interval = raw.get("poll_interval", 120)
    items_raw = raw.get("items")

    if not isinstance(qurl, str) or not qurl.strip():
        raise RuntimeError("config QUEUE_URL missing/invalid")
    if not isinstance(gid, str) or not gid.strip():
        raise RuntimeError("config group-id missing/invalid")
    if not isinstance(items_raw, list):
        raise RuntimeError("config items must be an array")

    # Basic validation for schedule fields
    for lbl, val in (("start_time", start_time), ("end_time", end_time)):
        if not isinstance(val, str) or len(val.split(":")) != 2:
            raise RuntimeError(f"config {lbl} must be 'HH:MM' string")
        hh, mm = val.split(":")
        if not (hh.isdigit() and mm.isdigit()):
            raise RuntimeError(f"config {lbl} must be 'HH:MM' with digits")
        if not (0 <= int(hh) <= 23 and 0 <= int(mm) <= 59):
            raise RuntimeError(f"config {lbl} out of range: {val}")
    if start_day not in ("today", "tomorrow"):
        raise RuntimeError("config start_day must be 'today' or 'tomorrow'")
    try:
        poll_interval = coerce_int(poll_interval)
        if poll_interval <= 0:
            raise ValueError
    except Exception:
        raise RuntimeError("config poll_interval must be a positive integer")

    # Items
    items: List[Item] = []
    for it in items_raw:
        if not isinstance(it, dict):
            logger.warning(f"Skipping non-object item: {it!r}")
            continue
        missing = [k for k in ("Name", "Value", "Direction", "Quantity", "Price") if k not in it]
        if missing:
            logger.warning(f"Skipping item (missing {missing}): {it}")
            continue
        try:
            name = str(it["Name"]).strip()
            value = coerce_int(it["Value"])
            direction = str(it["Direction"]).strip().title()  # "Yes" / "No"
            quantity = coerce_int(it["Quantity"])
            price = float(it["Price"])
            if direction not in ("Yes", "No"):
                raise ValueError("Direction must be 'Yes' or 'No'")
            if not name:
                raise ValueError("Name empty")
        except Exception as e:
            logger.warning(f"Skipping item (bad fields): {it} ({e})")
            continue

        items.append(Item(name=name, value=value, direction=direction, quantity=quantity, price=price))

    if not items:
        raise RuntimeError("no valid items in config")

    return Config(
        queue_url=qurl,
        group_id=gid,
        station=station,
        start_time=start_time,
        end_time=end_time,
        start_day=start_day,
        poll_interval=poll_interval,
        items=items,
    )


# -------------------------- Time window helpers --------------------------

def local_now() -> datetime:
    return datetime.now().astimezone()

def build_window(start_day: str, start_hhmm: str, end_hhmm: str) -> Tuple[datetime, datetime]:
    tznow = local_now()
    base_date = tznow.date() if start_day == "today" else (tznow.date() + timedelta(days=1))
    sh, sm = [int(x) for x in start_hhmm.split(":")]
    eh, em = [int(x) for x in end_hhmm.split(":")]

    start_dt = datetime(base_date.year, base_date.month, base_date.day, sh, sm, 0, tzinfo=tznow.tzinfo)
    end_dt = datetime(base_date.year, base_date.month, base_date.day, eh, em, 0, tzinfo=tznow.tzinfo)

    # If end <= start, assume end is the same day but later invalidly set; enforce end > start
    if end_dt <= start_dt:
        end_dt = start_dt + timedelta(hours=1)
    return start_dt, end_dt


# -------------------------- Weather --------------------------

def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0

def fetch_latest_metar(station: str, logger: logging.Logger) -> Optional[Dict[str, Any]]:
    """
    Fetch METAR records for last hour and return the newest record (dict) or None.
    """
    try:
        r = requests.get(
            AWC_URL,
            params={"ids": station, "format": "json", "hours": "1"},
            headers={"User-Agent": "wx-live/1.1 (+contact@example.com)"},
            timeout=20,
        )
        r.raise_for_status()
        data = r.json()
        recs = data if isinstance(data, list) else (data.get("data") or [])
        if not recs:
            return None
        newest = max(recs, key=lambda x: x.get("obsTime", 0))
        return newest
    except Exception as e:
        logger.warning(f"METAR fetch failed: {e}")
        return None

def latest_temp_f_and_obs(record: Dict[str, Any]) -> Optional[Tuple[int, int]]:
    """
    From a METAR record, produce (tempF_int, obsTime_epoch)
    """
    if record is None:
        return None
    t_c = record.get("temp")
    obs = record.get("obsTime")
    if t_c is None or obs is None:
        return None
    temp_f_int = int(round(c_to_f(float(t_c))))
    return (temp_f_int, int(obs))

def obs_iso_utc(epoch: int) -> str:
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except Exception:
        return str(epoch)


# -------------------------- Trigger logic --------------------------

def should_trigger(item: Item, temp_f: int) -> bool:
    if item.triggered:
        return False
    if item.direction == "No":
        return temp_f > item.value
    if item.direction == "Yes":
        return temp_f >= item.value
    return False

def make_payload(item: Item) -> Dict[str, Any]:
    return {
        "Name": item.name,
        "Direction": item.direction,
        "Price": float(item.price),
        "Quantity": int(item.quantity),
        "time": str(time.time_ns()),
    }


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Live weather triggers → SQS (scheduled window, one-shot per item, exit when done).")
    ap.add_argument("--config", default="config.json", help="Path to config JSON (default: config.json)")
    ap.add_argument("--profile", default=None, help="AWS profile for SQS client (optional)")
    args = ap.parse_args()

    # Load config
    try:
        cfg = load_config(args.config, logger)
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(2)

    station = cfg.station
    poll_interval = cfg.poll_interval
    start_dt, end_dt = build_window(cfg.start_day, cfg.start_time, cfg.end_time)

    logger.info(f"Config loaded. Station={station} Window=[{start_dt.isoformat()} → {end_dt.isoformat()}] Poll={poll_interval}s Items={len(cfg.items)}")

    # SQS preflight
    try:
        sqs = make_client(cfg.queue_url, profile=args.profile)
        hello = {"hello": "poller", "time_unix_nano": time.time_ns()}
        send_text_message(sqs, cfg.queue_url, cfg.group_id, json.dumps(hello, ensure_ascii=False))
        logger.info("SQS pre-flight OK")
    except SqsError as e:
        logger.error(f"SQS pre-flight failed: {e}")
        sys.exit(1)

    # Wait until start window if needed
    now = local_now()
    if now < start_dt:
        secs = (start_dt - now).total_seconds()
        logger.info(f"Waiting {int(secs)}s until start window…")
        time.sleep(max(1, int(secs)))

    # Poll loop
    last_obs_epoch_seen: Optional[int] = None
    try:
        while True:
            # Exit if window ended
            if local_now() >= end_dt:
                logger.info("End of window reached. Exiting.")
                break

            # Exit if all items triggered
            remaining = [it for it in cfg.items if not it.triggered]
            if not remaining:
                logger.info("All items triggered. Exiting.")
                break

            rec = fetch_latest_metar(station, logger)
            if rec is None:
                logger.info("No METAR records in the last hour; will retry.")
                time.sleep(poll_interval)
                continue

            got = latest_temp_f_and_obs(rec)
            if not got:
                logger.info("Latest record missing temp/obsTime; will retry.")
                time.sleep(poll_interval)
                continue

            tempF, obs_epoch = got

            # Ignore duplicate/older observation
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                logger.info(f"Duplicate/old obs @ {obs_iso_utc(obs_epoch)} tempF={tempF}; waiting…")
                time.sleep(poll_interval)
                continue
            last_obs_epoch_seen = obs_epoch

            # Log receive
            logger.info(f"RECV obs @ {obs_iso_utc(obs_epoch)} tempF={tempF} (rawC={rec.get('temp')})")

            # Evaluate triggers & send
            any_sent = False
            for it in cfg.items:
                if it.triggered:
                    continue
                if should_trigger(it, tempF):
                    payload = make_payload(it)
                    body_text = json.dumps(payload, ensure_ascii=False)
                    try:
                        meta = send_text_message(sqs, cfg.queue_url, cfg.group_id, body_text)
                        msg_id = (meta or {}).get("MessageId")
                        logger.info(f"SENT '{it.name}' MessageId={msg_id}")
                        it.triggered = True
                        any_sent = True
                    except SqsError as e:
                        logger.error(f"SEND FAILED '{it.name}': {e}")

            if not any_sent:
                logger.info("No triggers on this observation.")

            time.sleep(poll_interval)

    except KeyboardInterrupt:
        logger.info("Interrupted by user; exiting.")


if __name__ == "__main__":
    main()
