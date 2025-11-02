#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Extract temperature ranges for all ACTIVE & OPEN markets in a Polymarket EVENT.

- Input:  --event-slug <event-slug>
- Output: CSV with columns: slug, low, high

Parsing rules (case/format tolerant):
  "between 59 and 60f", "59-60f", "59–60f", "59 to 60f"   -> [59, 60]
  "61f or higher", "61 and higher", "at least 61f"        -> [61, 200]
  "50f or below", "50 and lower", "at most 50f"           -> [0, 50]
  Fallback: single number "62f"                           -> [62, 62]
"""

import argparse
import csv
import re
import sys
from typing import Any, Dict, List, Optional, Tuple

import requests

GAMMA_BASE = "https://gamma-api.polymarket.com"
UA = "pmkt-range-extractor/1.1 (+contact@example.com)"

def http_get_json(url: str, params: Optional[Dict[str, Any]] = None) -> Any:
    r = requests.get(url, params=params, headers={"User-Agent": UA}, timeout=25)
    r.raise_for_status()
    return r.json()

def fetch_event_by_slug(slug: str) -> Dict[str, Any]:
    return http_get_json(f"{GAMMA_BASE}/events/slug/{slug}")

def is_open_market(m: Dict[str, Any]) -> bool:
    """
    Consider a market open if:
      - active == True
      - resolved != True
      - (status == 'open') OR (closed == False)  (be tolerant to field presence)
    """
    if m.get("resolved"):
        return False
    if not m.get("active", True):
        return False
    status = (m.get("status") or "").lower()
    if status:
        return status == "open"
    return not m.get("closed", False)

# ---------------- Parsing helpers ----------------

# Normalize strings for parsing
def norm_text(s: str) -> str:
    s = (s or "").lower().strip()
    # Normalize different dashes to a simple hyphen
    s = s.replace("—", "-").replace("–", "-")
    # Replace separators with spaces for simpler regex windows
    s = s.replace("-", " ")
    s = re.sub(r"\s+", " ", s)
    return s

DEG = r"(?:\s*°?\s*f)?"
NUM = r"(\d{1,3})"

# phrase sets
OR_HIGHER = r"(?:or\s+higher|and\s+higher|or\s+more|and\s+above|or\s+above|at\s+least)"
OR_LOWER  = r"(?:or\s+lower|and\s+lower|or\s+less|and\s+below|or\s+below|at\s+most)"
RANGE_JOIN = r"(?:to|through|and)"

def parse_range_from_text(text: str) -> Optional[Tuple[int, int]]:
    s = norm_text(text)

    # 1) X or higher
    m = re.search(rf"\b{NUM}{DEG}\s+{OR_HIGHER}\b", s)
    if m:
        x = int(m.group(1))
        return (x, 200)

    # 2) X or lower
    m = re.search(rf"\b{NUM}{DEG}\s+{OR_LOWER}\b", s)
    if m:
        y = int(m.group(1))
        return (0, y)

    # 3) between X and Y
    m = re.search(rf"\bbetween\s+{NUM}{DEG}\s+and\s+{NUM}{DEG}\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        lo, hi = (a, b) if a <= b else (b, a)
        return (lo, hi)

    # 4) X to/through/and Y  (handles "59 to 60", "59 through 60", "59 and 60")
    m = re.search(rf"\b{NUM}{DEG}\s+{RANGE_JOIN}\s+{NUM}{DEG}\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        lo, hi = (a, b) if a <= b else (b, a)
        return (lo, hi)

    # 5) compact "59 60 f" patterns are unlikely after normalization, but just in case:
    m = re.search(rf"\b{NUM}\s+{NUM}{DEG}\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        lo, hi = (a, b) if a <= b else (b, a)
        return (lo, hi)

    # 6) single number fallback
    m = re.search(rf"\b{NUM}{DEG}\b", s)
    if m:
        x = int(m.group(1))
        return (x, x)

    return None

def label_for_parsing(m: Dict[str, Any]) -> str:
    # prefer slug; then title/question/name
    for k in ("slug", "title", "question", "name"):
        v = m.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return str(m)

# ---------------- Main ----------------

def main():
    ap = argparse.ArgumentParser(description="Extract [low, high] temperature ranges for active/open markets in a Polymarket event.")
    ap.add_argument("--event-slug", required=True, help="Event slug (e.g., highest-temperature-in-nyc-on-october-31)")
    ap.add_argument("--out", default="ranges.csv", help="Output CSV path (default: ranges.csv)")
    args = ap.parse_args()

    try:
        event = fetch_event_by_slug(args.event_slug)
    except requests.HTTPError as e:
        print(f"[error] Failed to fetch event: {e}", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"[error] {e}", file=sys.stderr)
        sys.exit(1)

    markets: List[Dict[str, Any]] = event.get("markets") or []
    open_markets = [m for m in markets if is_open_market(m)]

    rows: List[Tuple[str, Optional[int], Optional[int]]] = []
    for m in open_markets:
        label = label_for_parsing(m)
        low_high = parse_range_from_text(label)
        if low_high is None:
            # try description as a fallback
            desc = m.get("description") or ""
            if isinstance(desc, str) and desc.strip():
                low_high = parse_range_from_text(desc)
        if low_high is None:
            rows.append((m.get("slug") or label, None, None))
        else:
            rows.append((m.get("slug") or label, low_high[0], low_high[1]))

    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["slug", "low", "high"])
        for slug, lo, hi in rows:
            w.writerow([slug, "" if lo is None else lo, "" if hi is None else hi])

    print(f"[done] wrote {len(rows)} rows to {args.out}")

if __name__ == "__main__":
    main()
