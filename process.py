#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
wx_processor.py — Weather event processor (Standard SQS)

Config (processor_config.json):
{
  "input_queue_url":  "https://sqs.us-east-2.amazonaws.com/146668382264/wx-obs",
  "output_queue_url": "https://sqs.us-east-2.amazonaws.com/146668382264/orders",
  "Quantity": 200,
  "Price": 0.999,
  "event-slug": "highest-temperature-in-nyc-on-november-2"
}

Input message schema (from poller):
{
  "station": "<string>",
  "tempF": <int>,
  "obsEpoch": <int>,        # seconds since epoch (UTC) for the observation
  "sentNs": "<string>"      # ns since epoch when poller sent the message
}

Output message schema (to downstream orders queue):
{
  "Name": "<slug>",
  "Direction": "Yes" | "No",
  "Price": <float>,
  "Quantity": <int>,
  "time": "<ns since epoch>"
}
"""

import argparse
import json
import logging
import sys
import time
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime, timezone, date

import boto3
import requests
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except Exception:  # pragma: no cover
    ZoneInfo = None  # type: ignore


# -------------------------- Logging --------------------------

def setup_logger() -> logging.Logger:
    logger = logging.getLogger("wx-processor")
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S%z"))
    logger.addHandler(handler)
    return logger


# -------------------------- Config --------------------------

@dataclass
class ProcessorConfig:
    input_queue_url: str
    output_queue_url: str
    quantity: int
    price: float
    event_slug: str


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
    f = float(s)  # may raise
    if f.is_integer():
        return int(f)
    raise ValueError(f"non-integer value: {x!r}")


def _coerce_float(x: Any) -> float:
    if isinstance(x, bool):
        raise ValueError("boolean not allowed for float")
    if isinstance(x, (int, float)):
        return float(x)
    return float(str(x).strip())


def load_config(path: str, logger: logging.Logger) -> ProcessorConfig:
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception as e:
        raise RuntimeError(f"failed to load config '{path}': {e}") from e

    if not isinstance(raw, dict):
        raise RuntimeError("config root must be an object")

    in_q  = _require_str(raw, "input_queue_url")
    out_q = _require_str(raw, "output_queue_url")
    qty   = _coerce_int(raw.get("Quantity"))
    price = _coerce_float(raw.get("Price"))
    if qty <= 0:
        raise RuntimeError("Quantity must be positive")
    if price < 0:
        raise RuntimeError("Price must be >= 0")

    # Accept 'event-slug' (preferred) or fallback to legacy 'event-name'
    if "event-slug" in raw:
        event_slug = _require_str(raw, "event-slug")
    else:
        event_slug = _require_str(raw, "event-name")
        logger.warning("Config uses 'event-name'; treating it as the exact event slug. Prefer 'event-slug'.")

    return ProcessorConfig(
        input_queue_url=in_q,
        output_queue_url=out_q,
        quantity=qty,
        price=price,
        event_slug=event_slug,
    )


# -------------------------- Polymarket: fetch markets by event slug --------------------------

GAMMA_BASE = "https://gamma-api.polymarket.com"
UA = "wx-processor/1.1 (+contact@example.com)"


def _http_get_json(url: str, params: Optional[Dict[str, Any]] = None, timeout: float = 20.0) -> Any:
    r = requests.get(url, params=params, headers={"User-Agent": UA, "Accept": "application/json"}, timeout=timeout)
    r.raise_for_status()
    return r.json()


def fetch_event_by_slug(event_slug: str) -> Dict[str, Any]:
    url = f"{GAMMA_BASE}/events/slug/{event_slug}"
    return _http_get_json(url)


def is_market_active_and_not_closed(m: Dict[str, Any]) -> bool:
    return (m.get("active") is True) and (m.get("closed") is False)


# -------------------------- Parsing helpers --------------------------
# support hyphen/en-dash, optional degree symbol, optional “fahrenheit” word, flexible spacing

DEG = r"[°º]?"            # optional degree sign
FUNIT = rf"{DEG}\s*[fF](?:ahrenheit)?"

RE_BETWEEN = re.compile(
    rf"between\s+(\d+)\s*[–-]\s*(\d+)\s*{FUNIT}\b", re.IGNORECASE
)
RE_OR_BELOW = re.compile(
    rf"(\d+)\s*{FUNIT}\s*[- ]?or\s*[- ]?below\b", re.IGNORECASE
)
RE_OR_HIGHER = re.compile(
    rf"(\d+)\s*{FUNIT}\s*[- ]?or\s*[- ]?higher\b", re.IGNORECASE
)

# Event location+date from EVENT slug:
#   highest-temperature-in-nyc-on-november-2
#   highest-temperature-in-new-york-city-on-november-2
RE_LOC_DATE_EVENT = re.compile(
    r"\bin-([a-z0-9-]+)-on-([a-z]+)-(\d{1,2})\b", re.IGNORECASE
)

MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12
}

# Minimal tz map (extend as needed)
LOCATION_TZ = {
    "new-york-city": "America/New_York",
    "new-york": "America/New_York",
    "nyc": "America/New_York",
    "los-angeles": "America/Los_Angeles",
    "san-francisco": "America/Los_Angeles",
    "chicago": "America/Chicago",
    "miami": "America/New_York",
}


@dataclass
class Item:
    name: str
    value: int
    direction: str   # "Yes" or "No"
    quantity: int
    price: float
    triggered: bool = False


@dataclass
class EventContext:
    location_slug: str
    location_tz: str
    month: int
    day: int
    cutoff_epoch_utc: int


def _normalize_slug_text(s: str) -> str:
    s = str(s or "")
    if "," in s:
        s = s.split(",", 1)[0]
    return s.strip().lower()


def parse_item_from_market(m: Dict[str, Any], quantity: int, price: float) -> Tuple[Item, int, str]:
    """
    Return (Item, threshold_value, slug_used). Raises ValueError if cannot parse.
    """
    slug = _normalize_slug_text(m.get("slug") or m.get("url") or m.get("title") or m.get("question") or "")
    title = str(m.get("title") or m.get("question") or slug)
    hay = f"{slug} {title}".lower()

    # between X–Yf -> No at max(X, Y)
    mm = RE_BETWEEN.search(hay)
    if mm:
        a, b = int(mm.group(1)), int(mm.group(2))
        value = max(a, b)
        item = Item(name=slug, value=value, direction="No", quantity=quantity, price=price)
        return item, value, slug

    # Zf-or-below -> No at Z
    mm = RE_OR_BELOW.search(hay)
    if mm:
        value = int(mm.group(1))
        item = Item(name=slug, value=value, direction="No", quantity=quantity, price=price)
        return item, value, slug

    # Wf-or-higher -> Yes at W
    mm = RE_OR_HIGHER.search(hay)
    if mm:
        value = int(mm.group(1))
        item = Item(name=slug, value=value, direction="Yes", quantity=quantity, price=price)
        return item, value, slug

    raise ValueError(f"Unable to extract threshold/direction from market: slug={slug!r} title={title!r}")


def extract_event_context_from_event_slug(event_slug: str, logger: logging.Logger) -> EventContext:
    if ZoneInfo is None:
        raise RuntimeError("Python zoneinfo is unavailable; please use Python 3.9+.")
    s = _normalize_slug_text(event_slug)

    m = RE_LOC_DATE_EVENT.search(s)
    if not m:
        raise RuntimeError(f"Unable to extract location/date from event slug: {event_slug!r}")
    loc = m.group(1).strip().lower()
    mon_name = m.group(2).strip().lower()
    day = int(m.group(3))

    month = MONTHS.get(mon_name)
    if not month:
        raise RuntimeError(f"Unknown month name '{mon_name}' in event slug: {event_slug!r}")

    tzname = LOCATION_TZ.get(loc)
    if not tzname:
        raise RuntimeError(f"Unknown/unsupported location '{loc}' (no timezone mapping).")

    tz = ZoneInfo(tzname)
    now_local = datetime.now(tz=tz)
    year = now_local.year

    parsed_d = date(year, month, day)
    today_local = now_local.date()
    if today_local > parsed_d:
        raise RuntimeError(
            f"Current local date {today_local} in {tzname} is AFTER event date {parsed_d}; aborting per policy."
        )

    cut_local_dt = datetime(year, month, day, 0, 0, 0, tzinfo=tz)
    cutoff_utc = int(cut_local_dt.astimezone(timezone.utc).timestamp())

    logger.info(f"Event context: location={loc} tz={tzname} date={parsed_d} cutoffEpochUtc={cutoff_utc}")
    return EventContext(location_slug=loc, location_tz=tzname, month=month, day=day, cutoff_epoch_utc=cutoff_utc)


# -------------------------- SQS (Standard) --------------------------

REGION_RE = re.compile(
    r"^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/[^/]+/[^/]+$",
    flags=re.IGNORECASE,
)

def _region_from_queue_url(queue_url: str) -> str:
    m = REGION_RE.match(queue_url.strip())
    if not m:
        raise RuntimeError(f"Unable to parse region from queue URL: {queue_url!r}")
    return m.group(1)

def build_sqs_client_for_queue(queue_url: str, profile: Optional[str]) -> Any:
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


# -------------------------- Trigger logic --------------------------

def should_trigger(direction: str, value: int, temp_f: int) -> bool:
    if direction == "No":
        return temp_f > value
    if direction == "Yes":
        return temp_f >= value
    return False


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Weather processor → Standard SQS (orders).")
    ap.add_argument("--config", default="processor_config.json", help="Path to processor config (default: processor_config.json)")
    ap.add_argument("--profile", default=None, help="AWS profile for SQS clients (optional)")
    args = ap.parse_args()

    try:
        cfg = load_config(args.config, logger)
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(2)

    # Build SQS clients for both queues (regions may differ)
    try:
        sqs_in  = build_sqs_client_for_queue(cfg.input_queue_url, args.profile)
        sqs_out = build_sqs_client_for_queue(cfg.output_queue_url, args.profile)
        logger.info("SQS clients ready.")
    except (BotoCoreError, ClientError, RuntimeError) as e:
        logger.error(f"Failed to build SQS clients: {e}")
        sys.exit(1)

    # Fetch event and markets (API order not guaranteed)
    try:
        event = fetch_event_by_slug(cfg.event_slug)
    except requests.HTTPError as e:
        logger.error(f"Failed to fetch event by slug: {e}")
        sys.exit(2)
    except Exception as e:
        logger.error(f"Error fetching event: {e}")
        sys.exit(1)

    markets: List[Dict[str, Any]] = event.get("markets") or []
    if not markets:
        logger.error("No markets found under this event; exiting.")
        sys.exit(1)

    # ---- Log ALL discovered markets first ----
    logger.info("All discovered markets (before filtering):")
    for m in markets:
        slug = str(m.get("slug") or "").strip().lower()
        active = m.get("active")
        closed = m.get("closed")
        logger.info(f"  slug={slug} active={active} closed={closed}")

    # Filter to active & not closed (order not guaranteed)
    open_markets: List[Dict[str, Any]] = [m for m in markets if is_market_active_and_not_closed(m)]

    # ---- Log kept (active & not closed) markets next ----
    logger.info(f"Open markets (active=True & closed=False) kept={len(open_markets)}:")
    for m in open_markets:
        slug = str(m.get("slug") or "").strip().lower()
        logger.info(f"  kept slug={slug}")

    if not open_markets:
        logger.error("Zero markets meet (active=True & closed=False); exiting.")
        sys.exit(1)

    # Event context from the EVENT slug (not a market slug)
    try:
        evt_ctx = extract_event_context_from_event_slug(cfg.event_slug, logger)
    except Exception as e:
        logger.error(f"Failed to extract event context (location/date) from event slug: {e}")
        sys.exit(1)

    # Build items from each kept market (parse → dedupe by value → sort ascending)
    parsed_items: List[Tuple[Item, int, str]] = []
    for m in open_markets:
        try:
            item, value, used_slug = parse_item_from_market(m, cfg.quantity, cfg.price)
            parsed_items.append((item, value, used_slug))
        except Exception as e:
            logger.error(f"Failed to parse threshold/direction from market; exiting. Error: {e}")
            sys.exit(1)

    # Dedupe by threshold value
    by_value: Dict[int, Item] = {}
    for it, value, used_slug in parsed_items:
        if value in by_value:
            logger.error(f"Duplicate threshold value detected: {value} (slugs: {by_value[value].name} vs {used_slug}); exiting.")
            sys.exit(1)
        by_value[value] = it

    # Sort ascending by value
    items: List[Item] = [by_value[v] for v in sorted(by_value.keys())]

    # Log parsed (unsorted) and final (sorted)
    logger.info("Parsed thresholds (unsorted):")
    for it, value, used_slug in parsed_items:
        logger.info(f"  slug={used_slug} -> value={value} dir={it.direction}")

    logger.info("Final items (sorted ascending by value):")
    for it in items:
        logger.info(f"  Name={it.name}  Value={it.value}  Direction={it.direction}  Qty={it.quantity}  Price={it.price}")

    # Runtime state
    last_obs_epoch_seen: Optional[int] = None
    total_processed = total_discarded_stale = total_discarded_precut = total_triggered = 0

    logger.info("Running continuously. Freshness gate: 3s; Event cutoff gate: obsEpoch >= cutoffEpochUtc.")
    try:
        while True:
            try:
                res = sqs_in.receive_message(
                    QueueUrl=cfg.input_queue_url,
                    MaxNumberOfMessages=10,
                    WaitTimeSeconds=20,     # long polling
                    VisibilityTimeout=60,
                    AttributeNames=["All"],
                    MessageAttributeNames=["All"],
                )
            except (BotoCoreError, ClientError) as e:
                logger.error(f"ReceiveMessage error: {e}")
                time.sleep(1.0)
                continue

            messages = res.get("Messages", [])
            if not messages:
                continue

            for m in messages:
                try:
                    total_processed += 1

                    body = m.get("Body", "")
                    if not body:
                        logger.warning("Empty message body; discarding.")
                        continue

                    try:
                        msg = json.loads(body)
                    except Exception:
                        logger.warning("Body is not valid JSON; discarding.")
                        continue

                    sent_ns_raw = msg.get("sentNs")
                    obs_epoch   = msg.get("obsEpoch")
                    temp_f      = msg.get("tempF")

                    if sent_ns_raw is None or obs_epoch is None or temp_f is None:
                        logger.warning("Missing required fields sentNs/obsEpoch/tempF; discarding.")
                        continue

                    try:
                        sent_ns = int(str(sent_ns_raw))
                        obs_epoch = int(obs_epoch)
                        temp_f = int(temp_f)
                    except Exception:
                        logger.warning("Invalid sentNs/obsEpoch/tempF types; discarding.")
                        continue

                    # Freshness gate (3s)
                    now_ns = time.time_ns()
                    drift_ns = now_ns - sent_ns if now_ns >= sent_ns else sent_ns - now_ns
                    if drift_ns > 3_000_000_000:  # 3 seconds
                        total_discarded_stale += 1
                        logger.info(f"Discard stale message (|now-sent|={drift_ns}ns > 3s) tempF={temp_f} obsEpoch={obs_epoch}")
                        continue

                    # Event cutoff gate
                    if obs_epoch < evt_ctx.cutoff_epoch_utc:
                        total_discarded_precut += 1
                        logger.info(f"Discard pre-cutoff obsEpoch={obs_epoch} < cutoff={evt_ctx.cutoff_epoch_utc}")
                        continue

                    # Monotone obsEpoch gate
                    if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                        logger.info(f"Ignoring duplicate/old obsEpoch={obs_epoch} (last={last_obs_epoch_seen}).")
                        continue

                    # Accept and update last seen
                    last_obs_epoch_seen = obs_epoch

                    # Evaluate triggers (one-shot)
                    any_sent = False
                    for it in items:
                        if it.triggered:
                            continue
                        if should_trigger(it.direction, it.value, temp_f):
                            payload = {
                                "Name": it.name,
                                "Direction": it.direction,
                                "Price": float(it.price),
                                "Quantity": int(it.quantity),
                                "time": str(time.time_ns()),
                            }
                            out_body = json.dumps(payload, ensure_ascii=False)
                            try:
                                mid = send_standard_message(sqs_out, cfg.output_queue_url, out_body)
                                it.triggered = True
                                total_triggered += 1
                                any_sent = True
                                logger.info(f"SENT order for '{it.name}' (Dir={it.direction}, Price={it.price}, Qty={it.quantity}) MessageId={mid}")
                            except (BotoCoreError, ClientError) as e:
                                logger.error(f"Send to output queue failed: {e}")

                    if any_sent:
                        done = sum(1 for x in items if x.triggered)
                        logger.info(f"Triggered {done}/{len(items)} so far.")

                finally:
                    # ALWAYS delete the message (even if discarded)
                    rh = m.get("ReceiptHandle")
                    if rh:
                        try:
                            sqs_in.delete_message(QueueUrl=cfg.input_queue_url, ReceiptHandle=rh)
                        except (BotoCoreError, ClientError) as e:
                            logger.error(f"DeleteMessage failed: {e}")

    except KeyboardInterrupt:
        logger.info(
            f"Interrupted. Stats: processed={total_processed}, stale_discarded={total_discarded_stale}, "
            f"precutoﬀ_discarded={total_discarded_precut}, triggered={total_triggered}"
        )
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()


