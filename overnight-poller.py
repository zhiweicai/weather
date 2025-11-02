#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
weather_smart_poller.py

Smart, local-time–aware poller that:
- Loads config.json with:
  {
    "QUEUE_URL": "...fifo",
    "group-id": "poly-group-1",
    "station": "KLGA",
    "start_time": "08:00",     // HH:MM (local time)
    "end_time":   "18:00",     // HH:MM (local time)
    "start_day":  "today",     // "today" or "tomorrow"
    "poll_interval": 120,      // seconds (base slow interval)
    "items": [
      {"Name": "...", "Value": 60, "Direction": "No",  "Quantity": 100, "Price": 0.01},
      {"Name": "...", "Value": 61, "Direction": "Yes", "Quantity": 100, "Price": 0.01}
    ]
  }

Behavior:
- SQS preflight "hello"
- Waits until start window (local), then polls AWC latest METAR (no history)
- Uses adaptive polling intervals by local minute-of-hour:
    * :00–:44  -> base_slow (e.g., 120s)
    * :45–:47  -> 60s
    * :47–:53  -> 60s (compose/lockout)
    * :53–:59  -> 15s (issuance window)
    * :00–:02  -> 15s (just after the hour; propagation)
  Plus a 30s "boost" for 15 minutes after each new obs (or SPECI)
- Converts temp °C → integer °F (rounded)
- One-shot triggers:
    * "No":  tempF >  Value  → send once
    * "Yes": tempF >= Value  → send once
- **Midnight-start fix**: skips any METAR whose *local* obs time < start_dt
- Logs every obs received/skipped and every payload sent
- Exits when all items triggered OR end of window reached

Run:
  python weather_smart_poller.py --config config.json [--profile default]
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
    logger = logging.getLogger("wx-smart")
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
    start_time: str      # "HH:MM"
    end_time: str        # "HH:MM"
    start_day: str       # "today" | "tomorrow"
    poll_interval: int   # base slow interval (seconds)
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
    f = float(s)
    if f.is_integer():
        return int(f)
    raise ValueError(f"non-integer value: {val!r}")

def coerce_int_strict(x):
    if x is None:
        return None
    if isinstance(x, bool):
        raise ValueError("boolean not allowed for integer")
    if isinstance(x, int):
        return x
    s = str(x).strip()
    if s.lstrip("+-").isdigit():
        return int(s)
    f = float(s)  # may raise
    if f.is_integer():
        return int(f)
    raise ValueError(f"non-integer value: {x!r}")

def coerce_float_strict(x):
    if x is None:
        return None
    if isinstance(x, bool):
        raise ValueError("boolean not allowed for float")
    if isinstance(x, (int, float)):
        return float(x)
    return float(str(x).strip())     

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


    global_qty_raw   = raw.get("Quantity", None)
    global_price_raw = raw.get("Price", None)

    global_qty   = coerce_int_strict(global_qty_raw)        # -> int or None
    global_price = coerce_float_strict(global_price_raw)    # -> float or None

    if global_qty is not None and global_qty <= 0:
        raise RuntimeError(f"Global Quantity must be positive, got {global_qty}")
    if global_price is not None and global_price < 0:
        raise RuntimeError(f"Global Price must be >= 0, got {global_price}")


    items_raw = raw.get("items")


    if not isinstance(qurl, str) or not qurl.strip():
        raise RuntimeError("config QUEUE_URL missing/invalid")
    if not isinstance(gid, str) or not gid.strip():
        raise RuntimeError("config group-id missing/invalid")
    if not isinstance(items_raw, list):
        raise RuntimeError("config items must be an array")

    for key, val in (("start_time", start_time), ("end_time", end_time)):
        if not isinstance(val, str) or len(val.split(":")) != 2:
            raise RuntimeError(f"config {key} must be 'HH:MM'")
        hh, mm = val.split(":")
        if not (hh.isdigit() and mm.isdigit()):
            raise RuntimeError(f"config {key} must be 'HH:MM' digits")
        if not (0 <= int(hh) <= 23 and 0 <= int(mm) <= 59):
            raise RuntimeError(f"config {key} out of range: {val}")
    if start_day not in ("today", "tomorrow"):
        raise RuntimeError("config start_day must be 'today' or 'tomorrow'")

    try:
        poll_interval = coerce_int(poll_interval)
        if poll_interval <= 0:
            raise ValueError
    except Exception:
        raise RuntimeError("config poll_interval must be a positive integer")

    items: List[Item] = []
    for it in items_raw:
        if not isinstance(it, dict):
            logger.warning(f"Skipping non-object item: {it!r}")
            continue
        missing = [k for k in ("Name", "Value", "Direction") if k not in it]
        if missing:
            logger.warning(f"Skipping item (missing {missing}): {it}")
            continue
        try:
            name = str(it["Name"]).strip()
            value = coerce_int(it["Value"])
            direction = str(it["Direction"]).strip().title()

            # If item omits the key, use global; otherwise use the item’s value as-is.
            qty_src   = it["Quantity"] if "Quantity" in it else global_qty
            price_src = it["Price"]    if "Price"    in it else global_price

            # If still None, we have no value from either place.
            if qty_src is None or price_src is None:
                logger.warning("Skipping item (Quantity/Price missing and no global defaults): %s", it)
                continue

            quantity = coerce_int_strict(qty_src)
            price    = coerce_float_strict(price_src)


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
        queue_url=qurl, group_id=gid, station=station,
        start_time=start_time, end_time=end_time, start_day=start_day,
        poll_interval=poll_interval, items=items
    )


# -------------------------- Time helpers (LOCAL TZ) --------------------------

def local_now() -> datetime:
    return datetime.now().astimezone()

def build_window(start_day: str, start_hhmm: str, end_hhmm: str) -> Tuple[datetime, datetime]:
    tznow = local_now()
    base_date = tznow.date() if start_day == "today" else (tznow.date() + timedelta(days=1))
    sh, sm = [int(x) for x in start_hhmm.split(":")]
    eh, em = [int(x) for x in end_hhmm.split(":")]

    start_dt = datetime(base_date.year, base_date.month, base_date.day, sh, sm, 0, tzinfo=tznow.tzinfo)
    end_dt   = datetime(base_date.year, base_date.month, base_date.day, eh, em, 0, tzinfo=tznow.tzinfo)
    if end_dt <= start_dt:
        # Prevent zero/negative or cross-midnight without explicit request
        end_dt = start_dt + timedelta(hours=1)
    return start_dt, end_dt


# -------------------------- AWC fetch + parse --------------------------

def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0


def fetch_latest_metar(station: str, logger: logging.Logger) -> Optional[Dict[str, Any]]:
    """
    Fetch METARs from the last hour and return the newest record, or None.
    Hardened against intermittent non-JSON/HTML responses, throttling, and caching.
    """
    import random

    AWC_PARAMS = {"ids": station, "format": "json", "hours": "1"}
    headers = {"User-Agent": "wx-smart/1.2 (+contact@example.com)", "Accept": "application/json"}

    max_tries = 5
    for attempt in range(1, max_tries + 1):
        try:
            params = dict(AWC_PARAMS)
            params["_"] = str(int(time.time()))  # cache buster
            r = requests.get(AWC_URL, params=params, headers=headers, timeout=20)
            status = r.status_code

            if status in (429, 502, 503, 504):
                ra = r.headers.get("Retry-After")
                try:
                    sleep_s = max(1.0, float(ra)) if ra else 1.5 * attempt
                except Exception:
                    sleep_s = 1.5 * attempt
                logger.warning(f"METAR fetch throttled/5xx (status={status}); retrying in {sleep_s:.1f}s…")
                time.sleep(sleep_s + random.uniform(0, 0.5))
                continue

            r.raise_for_status()

            ctype = (r.headers.get("Content-Type") or "").lower()
            head = r.content[:200].decode("utf-8", errors="replace").strip()
            if "application/json" not in ctype and not (head.startswith("[") or head.startswith("{")):
                logger.warning(f"METAR fetch non-JSON (Content-Type={ctype!r}); head={head[:120]!r}")
                time.sleep(1.0 * attempt + random.uniform(0, 0.5))
                continue

            try:
                data = r.json()
            except Exception as je:
                logger.warning(f"METAR fetch JSON parse failed: {je}; head={head[:120]!r}")
                time.sleep(1.0 * attempt + random.uniform(0, 0.5))
                continue

            recs = data if isinstance(data, list) else (data.get("data") or [])
            if not recs:
                logger.info("METAR fetch succeeded but returned no records.")
                return None

            return max(recs, key=lambda x: x.get("obsTime", 0))

        except requests.RequestException as e:
            sleep_s = 1.0 * attempt
            logger.warning(f"METAR fetch failed (attempt {attempt}/{max_tries}): {e}; retrying in {sleep_s:.1f}s…")
            time.sleep(sleep_s + random.uniform(0, 0.5))
        except Exception as e:
            logger.warning(f"METAR fetch unexpected error: {e}")
            return None

    logger.warning("METAR fetch failed after maximum retries.")
    return None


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
    return (temp_f_int, int(obs), mtype)

def obs_iso_utc(epoch: int) -> str:
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except Exception:
        return str(epoch)

def obs_local_dt(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=local_now().tzinfo)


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


# -------------------------- Smart interval logic (LOCAL TIME) --------------------------

def compute_adaptive_interval(base_slow: int,
                              boost_until: Optional[datetime]) -> int:
    """
    Decide the next sleep interval (seconds) based on local minute-of-hour and any active boost window.
    Windows (local clock):
      :00–:44  -> base_slow
      :45–:47  -> 60s
      :47–:53  -> 60s (compose/lockout)
      :53–:59  -> 15s
      :00–:02  -> 15s (just after the hour)
    """
    now = local_now()

    # Temporary boost window after a new obs or SPECI
    if boost_until and now < boost_until:
        return 30

    m = now.minute
    if 0 <= m <= 2:
        return 15
    if 3 <= m <= 44:
        return base_slow
    if 45 <= m <= 47:
        return 60
    if 48 <= m <= 53:
        return 60
    if 54 <= m <= 59:
        return 15
    return base_slow


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Local-time smart METAR poller → SQS (one-shot triggers; exits when done or window ends).")
    ap.add_argument("--config", default="config.json", help="Path to config JSON (default: config.json)")
    ap.add_argument("--profile", default=None, help="AWS profile for SQS client (optional)")
    args = ap.parse_args()

    # Config
    try:
        cfg = load_config(args.config, logger)
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(2)

    station = cfg.station
    base_slow = cfg.poll_interval
    start_dt, end_dt = build_window(cfg.start_day, cfg.start_time, cfg.end_time)

    logger.info(f"Config OK. Station={station} Window=[{start_dt.isoformat()} → {end_dt.isoformat()}] BasePoll={base_slow}s Items={len(cfg.items)}")

    # SQS preflight
    try:
        sqs = make_client(cfg.queue_url, profile=args.profile)
        hello = {"hello": "poller", "time_unix_nano": time.time_ns()}
        send_text_message(sqs, cfg.queue_url, cfg.group_id, json.dumps(hello, ensure_ascii=False))
        logger.info("SQS pre-flight OK")
    except SqsError as e:
        logger.error(f"SQS pre-flight failed: {e}")
        sys.exit(1)

    # Wait for start window
    now = local_now()
    if now < start_dt:
        secs = max(1, int((start_dt - now).total_seconds()))
        logger.info(f"Waiting {secs}s for start window…")
        time.sleep(secs)

    last_obs_epoch_seen: Optional[int] = None
    boost_until: Optional[datetime] = None  # temporary boost after new obs or SPECI

    try:
        while True:
            # End of window?
            if local_now() >= end_dt:
                logger.info("End of window reached. Exiting.")
                break

            # All triggered?
            if all(it.triggered for it in cfg.items):
                logger.info("All items triggered. Exiting.")
                break

            # Fetch newest record
            rec = fetch_latest_metar(station, logger)
            got = latest_temp_f_and_obs(rec) if rec is not None else None
            if not got:
                sleep_s = compute_adaptive_interval(base_slow, boost_until)
                logger.info(f"No METAR available; sleeping {sleep_s}s.")
                time.sleep(sleep_s)
                continue

            tempF, obs_epoch, metar_type = got
            obs_utc = obs_iso_utc(obs_epoch)
            obs_loc_dt = obs_local_dt(obs_epoch)

            # --- Midnight-start/local-window FIX ---
            # If obs local time is before the start of today's window, skip it.
            if obs_loc_dt < start_dt:
                sleep_s = compute_adaptive_interval(base_slow, boost_until)
                logger.info(
                    f"SKIP obs (pre-window): obs_local={obs_loc_dt.isoformat()} obs_utc={obs_utc} "
                    f"start_dt={start_dt.isoformat()} sleeping {sleep_s}s."
                )
                time.sleep(sleep_s)
                continue

            # Ignore duplicate/older observation (based on obsTime)
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                sleep_s = compute_adaptive_interval(base_slow, boost_until)
                logger.info(f"Duplicate/old obs @ {obs_utc} tempF={tempF}; sleeping {sleep_s}s.")
                time.sleep(sleep_s)
                continue

            # New observation accepted
            last_obs_epoch_seen = obs_epoch
            logger.info(f"RECV obs @ {obs_utc} | local={obs_loc_dt.isoformat()} tempF={tempF} (rawC={rec.get('temp')}, type={metar_type or 'METAR'})")

            # Boost polling for a short time after any new obs (and SPECIs)
            boost_until = local_now() + timedelta(minutes=15)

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

            # Decide next sleep / exit if done
            if all(it.triggered for it in cfg.items):
                logger.info("All items triggered after this observation. Exiting.")
                break

            sleep_s = compute_adaptive_interval(base_slow, boost_until)
            if any_sent:
                logger.info(f"Triggered {sum(it.triggered for it in cfg.items)}/{len(cfg.items)}; next sleep {sleep_s}s.")
            else:
                logger.info(f"No triggers on this observation; next sleep {sleep_s}s.")
            time.sleep(sleep_s)

    except KeyboardInterrupt:
        logger.info("Interrupted by user; exiting.")


if __name__ == "__main__":
    main()
