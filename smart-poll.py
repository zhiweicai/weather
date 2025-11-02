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
    "poll_interval": 120,      // kept for compatibility (unused by new schedule)
    "items": [
      {"Name": "...", "Value": 60, "Direction": "No",  "Quantity": 100, "Price": 0.01},
      {"Name": "...", "Value": 61, "Direction": "Yes", "Quantity": 100, "Price": 0.01}
    ]
  }

Behavior (unchanged except polling/fetch strategy):
- SQS preflight "hello"
- Waits until start window (local), then polls AWC latest METAR (no history)
- **New schedule & fetch strategy for freshest possible at :53**
    * Scheduler never misses :53:00 (sleeps to min(next 5-min boundary, next :53:00)).
    * From hh:53:00–hh:53:59 → HOT53 mode: aggressive conditional GET with revalidation headers,
      quick retries on empty/wrong content, cache-buster nonce only on retry; exit HOT53 as soon
      as a newer obs is confirmed by obsTime.
    * Outside :53 → NORMAL mode: aligned 5-minute cadence using a single conditional GET (no nonce).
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
import random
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
    poll_interval: int   # kept for compatibility; not used by new schedule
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

            qty_src   = it["Quantity"] if "Quantity" in it else global_qty
            price_src = it["Price"]    if "Price"    in it else global_price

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

def obs_iso_utc(epoch: int) -> str:
    try:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except Exception:
        return str(epoch)

def obs_local_dt(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=local_now().tzinfo)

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

def _base_headers(hot: bool) -> Dict[str, str]:
    # Always request JSON; in HOT53, add revalidation hints and close to avoid flaky keep-alives
    h = {
        "User-Agent": "wx-smart/1.3 (+contact@example.com)",
        "Accept": "application/json",
    }
    if hot:
        h.update({
            "Cache-Control": "no-cache, max-age=0",
            "Pragma": "no-cache",
            "Connection": "close",
        })
    return h

def _http_get_metar(
    station: str,
    last_etag: Optional[str],
    hot: bool,
    logger: logging.Logger,
    use_nonce: bool = False,
    timeout_s: float = 10.0,
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str], Dict[str, Any]]:
    """
    Single HTTP GET with optional conditional revalidation and optional nonce.
    Returns: (records_list_or_None, etag_or_None, debug_headers_dict)
    """
    params = {"ids": station, "format": "json", "hours": "1"}
    if use_nonce:
        params["_"] = f"{time.time_ns()}-{random.randint(0, 9999)}"

    headers = _base_headers(hot)
    if last_etag:
        headers["If-None-Match"] = last_etag

    r = requests.get(AWC_URL, params=params, headers=headers, timeout=timeout_s)
    status = r.status_code
    ctype = (r.headers.get("Content-Type") or "").lower()
    etag = r.headers.get("ETag")
    age  = r.headers.get("Age")
    xcache = r.headers.get("X-Cache")
    date_hdr = r.headers.get("Date")
    clen = r.headers.get("Content-Length")
    head_snippet = (r.content[:200].decode("utf-8", errors="replace").strip() if r.content else "")

    debug = {
        "status": status,
        "ctype": ctype,
        "etag": etag,
        "age": age,
        "xcache": xcache,
        "date": date_hdr,
        "len": clen,
    }

    # 304 Not Modified (when If-None-Match provided)
    if status == 304:
        # Note: ETag may or may not echo; keep last_etag if missing
        return None, (etag or last_etag), debug

    # Non-200 → raise for caller to handle
    r.raise_for_status()

    # Validate body presence & type
    if not r.content:
        logger.warning(f"METAR empty body (status={status}); headers={debug}")
        return None, etag, debug
    if "application/json" not in ctype and not (head_snippet.startswith("[") or head_snippet.startswith("{")):
        logger.warning(f"METAR non-JSON (Content-Type={ctype!r}); head={head_snippet[:120]!r} headers={debug}")
        return None, etag, debug

    try:
        data = r.json()
    except Exception as je:
        logger.warning(f"METAR JSON parse failed: {je}; head={head_snippet[:120]!r} headers={debug}")
        return None, etag, debug

    recs = data if isinstance(data, list) else (data.get("data") or [])
    if not recs:
        logger.info(f"METAR OK but no records. headers={debug}")
        return None, etag, debug

    return recs, etag, debug

def fetch_latest_metar_fresh(
    station: str,
    last_etag: Optional[str],
    mode_hot53: bool,
    logger: logging.Logger,
) -> Tuple[Optional[Dict[str, Any]], Optional[str], Dict[str, Any]]:
    """
    Freshness-focused wrapper:
      - NORMAL: single conditional GET (no nonce).
      - HOT53:  short timeout, fast retries on empty/wrong content; nonce on retry.
    Returns (newest_record_or_None, etag, last_debug_headers)
    """
    if not mode_hot53:
        recs, etag, dbg = _http_get_metar(station, last_etag, hot=False, logger=logger, use_nonce=False, timeout_s=20.0)
        if not recs:
            return None, etag, dbg
        newest = max(recs, key=lambda x: x.get("obsTime", 0))
        return newest, etag, dbg

    # HOT53 aggressive loop
    max_tries = 8
    for i in range(1, max_tries + 1):
        use_nonce = (i > 1)  # only add nonce after first attempt
        timeout_s = 10.0 if i < max_tries else 8.0
        try:
            recs, etag, dbg = _http_get_metar(station, last_etag, hot=True, logger=logger, use_nonce=use_nonce, timeout_s=timeout_s)
        except requests.RequestException as e:
            logger.warning(f"HOT53 GET failed (try {i}/{max_tries}): {e}")
            time.sleep(0.2 + random.uniform(0, 0.2))
            continue

        # 304 or empty/invalid → quick retry
        if not recs:
            time.sleep(0.25 + random.uniform(0, 0.25))
            continue

        newest = max(recs, key=lambda x: x.get("obsTime", 0))
        return newest, etag, dbg

    logger.warning("HOT53 exhausted attempts without usable METAR.")
    return None, last_etag, {}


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


# -------------------------- Scheduler (LOCAL TIME) --------------------------

def _next_5min_boundary(now: datetime) -> datetime:
    add = (5 - (now.minute % 5)) % 5
    candidate = (now.replace(second=0, microsecond=0) + timedelta(minutes=add))
    if candidate <= now.replace(microsecond=0):
        candidate += timedelta(minutes=5)
    return candidate

def _seconds_until(target: datetime, now: datetime) -> int:
    # ceil to next second, min 1
    return max(1, int((target - now).total_seconds() + 0.999))

def compute_adaptive_interval(_: int, __: Optional[datetime], *, treat_53_as_hot: bool = True) -> int:
    """
    If treat_53_as_hot:  return 1s during the :53 minute.
    Otherwise:           schedule to the earlier of (next 5-min boundary, next hh:53:00).
    """
    now = local_now()
    if treat_53_as_hot and now.minute == 53:
        return 1

    # Next hh:53:00 marker (ensure we don't overshoot the next hot minute)
    base = now.replace(second=0, microsecond=0)
    next_hour = base.replace(minute=0) + timedelta(hours=1)
    next_53 = (base.replace(minute=53) if now.minute < 53 else next_hour.replace(minute=53))

    next_5 = _next_5min_boundary(now)
    target = next_53 if next_53 <= next_5 else next_5
    return _seconds_until(target, now)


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
    start_dt, end_dt = build_window(cfg.start_day, cfg.start_time, cfg.end_time)

    logger.info(f"Config OK. Station={station} Window=[{start_dt.isoformat()} → {end_dt.isoformat()}] Items={len(cfg.items)}")
    logger.info("Polling strategy: HOT53 (aggressive revalidation at :53) → NORMAL (5-min aligned).")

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
    last_etag: Optional[str] = None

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

            now = local_now()
            mode_hot53 = (now.minute == 53)

            # Fetch newest record using freshness-aware method
            rec, etag, dbg = fetch_latest_metar_fresh(station, last_etag, mode_hot53, logger)
            if etag:
                last_etag = etag

            got = latest_temp_f_and_obs(rec) if rec is not None else None

            if not got:
                # No usable record this cycle; schedule next attempt
                sleep_s = 1 if mode_hot53 else compute_adaptive_interval(0, None)
                if mode_hot53:
                    logger.info(f"HOT53 no usable METAR; sleeping {sleep_s}s. dbg={dbg}")
                else:
                    logger.info(f"No METAR available; sleeping {sleep_s}s. dbg={dbg}")
                time.sleep(sleep_s)
                continue

            tempF, obs_epoch, metar_type = got
            obs_utc = obs_iso_utc(obs_epoch)
            obs_loc_dt = obs_local_dt(obs_epoch)

            # --- Midnight-start/local-window FIX ---
            if obs_loc_dt < start_dt:
                sleep_s = 1 if mode_hot53 else compute_adaptive_interval(0, None)
                logger.info(
                    f"SKIP obs (pre-window): obs_local={obs_loc_dt.isoformat()} obs_utc={obs_utc} "
                    f"sleeping {sleep_s}s. dbg={dbg}"
                )
                time.sleep(sleep_s)
                continue

            # Ignore duplicate/older observation (based on obsTime)
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                sleep_s = 1 if mode_hot53 else compute_adaptive_interval(0, None)
                logger.info(f"Duplicate/old obs @ {obs_utc} tempF={tempF}; sleeping {sleep_s}s. dbg={dbg}")
                time.sleep(sleep_s)
                continue

            # New observation accepted
            last_obs_epoch_seen = obs_epoch
            logger.info(
                f"RECV obs @ {obs_utc} | local={obs_loc_dt.isoformat()} tempF={tempF} (rawC={rec.get('temp')}, type={metar_type or 'METAR'}) "
                f"headers={dbg}"
            )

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

            # If all done, exit; otherwise decide next sleep
            if all(it.triggered for it in cfg.items):
                logger.info("All items triggered after this observation. Exiting.")
                break

            if mode_hot53:
                # After first fresh obs within :53, leave 1 Hz immediately.
                sleep_s = compute_adaptive_interval(0, None, treat_53_as_hot=False)
                logger.info(f"HOT53 fresh obs captured; switching to NORMAL. Next sleep {sleep_s}s.")
            else:
                sleep_s = compute_adaptive_interval(0, None)
                if any_sent:
                    logger.info(f"Triggered {sum(it.triggered for it in cfg.items)}/{len(cfg.items)}; next sleep {sleep_s}s.")
                else:
                    logger.info(f"No triggers on this observation; next sleep {sleep_s}s.")

            time.sleep(sleep_s)

    except KeyboardInterrupt:
        logger.info("Interrupted by user; exiting.")


if __name__ == "__main__":
    main()

