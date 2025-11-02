#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
testinput.py (integer-only input & config Value)

Config shape:
{
  "QUEUE_URL": "<fifo queue url>",
  "group-id": "<fifo message group id>",
  "items": [
    {"Name": "...", "Value": 60, "Direction": "No",  "Quantity": 100, "Price": 0.01},
    {"Name": "...", "Value": 61, "Direction": "Yes", "Quantity": 100, "Price": 0.01}
  ]
}

Behavior changes:
- Input number is always an integer (via --number INT or interactive int()).
- Each item's Value must be an integer; non-integer Values are skipped.

Trigger rules:
- If Direction == "No":  trigger when input_int >  Value_int
- If Direction == "Yes": trigger when input_int >= Value_int
"""

import argparse
import json
import logging
import sys
import time
from typing import Any, Dict, List

# Provided by you
from earnings_extractor.sqs_send import make_client, send_text_message, SqsError


# -------------------------- Logging --------------------------

def setup_logger() -> logging.Logger:
    logger = logging.getLogger("testinput")
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


# -------------------------- Config I/O --------------------------

def load_config(path: str) -> Dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict):
            raise ValueError("config root must be an object")
        if "QUEUE_URL" not in cfg or "group-id" not in cfg:
            raise ValueError("config must include 'QUEUE_URL' and 'group-id'")
        if "items" not in cfg or not isinstance(cfg["items"], list):
            raise ValueError("config must include 'items' array")
        return cfg
    except Exception as e:
        raise RuntimeError(f"failed to load config '{path}': {e}") from e


def coerce_int(val: Any) -> int:
    """
    Coerce to int strictly:
      - ints pass
      - numeric strings like "60" pass
      - floats like 60.0 pass ONLY if integer-valued
      - anything else raises ValueError
    """
    if isinstance(val, bool):
        raise ValueError("boolean is not allowed for integer value")
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if val.is_integer():
            return int(val)
        raise ValueError(f"non-integer float: {val!r}")
    # strings / others
    s = str(val).strip()
    # allow "+60" / "-60" (negatives not expected, but parser is strict & generic)
    if s.lstrip("+-").isdigit():
        return int(s)
    # reject things like "60.0"
    try:
        f = float(s)
        if f.is_integer():
            return int(f)
    except Exception:
        pass
    raise ValueError(f"cannot coerce to int: {val!r}")


def validate_item(i: Dict[str, Any], logger: logging.Logger) -> bool:
    required = ["Name", "Value", "Direction", "Quantity", "Price"]
    for k in required:
        if k not in i:
            logger.warning(f"Skipping item (missing '{k}'): {i}")
            return False
    # Types & constraints
    try:
        _value = coerce_int(i["Value"])           # must be INT
        _qty   = coerce_int(i["Quantity"])        # must be INT
        _price = float(i["Price"])                # price may be float
    except Exception as e:
        logger.warning(f"Skipping item (bad field types): {i} ({e})")
        return False
    direction_ok = str(i["Direction"]).strip().lower() in ("yes", "no")
    if not direction_ok:
        logger.warning(f"Skipping item (Direction must be 'Yes' or 'No'): {i}")
        return False
    name_ok = isinstance(i["Name"], str) and i["Name"].strip() != ""
    if not name_ok:
        logger.warning(f"Skipping item (invalid Name): {i}")
        return False
    return True


# -------------------------- Trigger logic --------------------------

def should_trigger(direction: str, input_int: int, value_int: int) -> bool:
    d = direction.strip().lower()
    if d == "no":
        return input_int > value_int
    if d == "yes":
        return input_int >= value_int
    return False  # validated elsewhere


def make_payload(item: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "Name": item["Name"],
        "Direction": item["Direction"],
        "Price": float(item["Price"]),
        "Quantity": int(coerce_int(item["Quantity"])),
        "time": str(time.time_ns()),
    }


# -------------------------- Main --------------------------

def main():
    logger = setup_logger()

    ap = argparse.ArgumentParser(description="Integer input → trigger SQS messages per config rules (Yes: >=, No: >).")
    ap.add_argument("--config", default="config.json", help="Path to config JSON (default: config.json)")
    ap.add_argument("--number", type=int, help="Optional integer to use instead of interactive prompt")
    ap.add_argument("--profile", default=None, help="Optional AWS profile name for SQS client")
    args = ap.parse_args()

    # Load config
    try:
        cfg = load_config(args.config)
    except RuntimeError as e:
        logger.error(str(e)); sys.exit(2)

    queue_url: str = cfg["QUEUE_URL"]
    group_id: str = cfg["group-id"]
    items_raw: List[Dict[str, Any]] = cfg["items"]

    # Validate items and coerce Value to int
    items: List[Dict[str, Any]] = []
    for it in items_raw:
        if validate_item(it, logger):
            it = dict(it)  # shallow copy
            it["Value"] = coerce_int(it["Value"])
            it["Quantity"] = coerce_int(it["Quantity"])
            items.append(it)

    if not items:
        logger.info("No valid items to process. Exiting.")
        sys.exit(0)

    # SQS preflight
    try:
        sqs = make_client(queue_url, profile=args.profile)
        hello = {"hello": "poller", "time_unix_nano": time.time_ns()}
        send_text_message(sqs, queue_url, group_id, json.dumps(hello, ensure_ascii=False))
        logger.info("SQS pre-flight OK")
    except SqsError as e:
        logger.error(f"SQS pre-flight failed: {e}"); sys.exit(1)

    # Integer input only
    if args.number is not None:
        input_int = int(args.number)
    else:
        try:
            s = input("Enter integer: ").strip()
            input_int = int(s)
        except Exception:
            logger.error("Invalid integer input."); sys.exit(1)

    # Evaluate & send
    any_sent = False
    for item in items:
        value_int = int(item["Value"])
        direction = str(item["Direction"])
        if should_trigger(direction, input_int, value_int):
            payload = make_payload(item)
            print (payload)
            body_text = json.dumps(payload, ensure_ascii=False)
            try:
                meta = send_text_message(sqs, queue_url, group_id, body_text)
                msg_id = (meta or {}).get("MessageId")
                logger.info(f"Sent payload for '{item['Name']}' (MessageId={msg_id})")
                any_sent = True
            except SqsError as e:
                logger.error(f"Send failed for '{item['Name']}': {e}")

    if not any_sent:
        logger.info("No items triggered. Nothing sent.")


if __name__ == "__main__":
    main()
