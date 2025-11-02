#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Poll latest temperature and eliminate Polymarket 'range' sub-markets by marking NO when tempF > high.

- Inputs:
    --event-slug  Polymarket event slug (e.g., highest-temperature-in-nyc-on-october-31)
    --station     METAR station (default: KLGA)
    --interval    Poll interval seconds (default: 120)
    --out         Output CSV path (default: live_report.csv)
    --hi-cap      Hard upper cap when parsing "X or higher" (default: 200)
    --lo-floor    Hard lower floor when parsing "Y or lower" (default: 0)

- Behavior:
    * Fetch event, list markets; keep only 'active & open'
    * Parse each market's slug/title into [low, high]
    * On each poll:
        - fetch latest METAR(s) for the last hour
        - pick the newest by obsTime
        - compute tempF = round(C->F)
        - for each market not already NO:
            if tempF > high -> mark result = "NO"
    * Write CSV on every update: columns: slug,low,high,result
    * Stop automatically if all markets are marked NO
    * Ctrl+C clean exit

Notes:
    - We only eliminate when tempF is ABOVE the upper bound. We do NOT eliminate below-low cases.
    - We round to nearest int °F for comparison (to align with WU-style rounding you used).
"""

import argparse
import csv
import re
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

import requests

GAMMA_BASE = "https://gamma-api.polymarket.com"
UA = "pmkt-live-no-eliminator/1.0 (+contact@example.com)"
AWC_URL = "https://aviationweather.gov/api/data/metar"

# ------------------------ HTTP helpers ------------------------

def http_get_json(url: str, params: Optional[Dict[str, Any]] = None, timeout: int = 25) -> Any:
    r = requests.get(url, params=params, headers={"User-Agent": UA}, timeout=timeout)
    r.raise_for_status()
    return r.json()

# ------------------------ Polymarket helpers ------------------------

def fetch_event_by_slug(slug: str) -> Dict[str, Any]:
    return http_get_json(f"{GAMMA_BASE}/events/slug/{slug}")

def is_open_market(m: Dict[str, Any]) -> bool:
    """
    Consider a market open if:
      - active == True
      - resolved != True
      - (status == 'open') OR (closed == False)
    """
    if m.get("resolved"):
        return False
    if not m.get("active", True):
        return False
    status = (m.get("status") or "").lower()
    if status:
        return status == "open"
    return not m.get("closed", False)

def label_for_parsing(m: Dict[str, Any]) -> str:
    for k in ("slug", "title", "question", "name"):
        v = m.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return str(m)

# ------------------------ Range parsing ------------------------

def norm_text(s: str) -> str:
    s = (s or "").lower().strip()
    s = s.replace("—", "-").replace("–", "-")
    # turn dashes into spaces so "59-60f" becomes "59 60f" (we also handle explicit 'between/to/and')
    s = s.replace("-", " ")
    s = re.sub(r"\s+", " ", s)
    return s

DEG = r"(?:\s*°?\s*f)?"
NUM = r"(\d{1,3})"

OR_HIGHER = r"(?:or\s+higher|and\s+higher|or\s+more|and\s+above|or\s+above|at\s+least)"
OR_LOWER  = r"(?:or\s+lower|and\s+lower|or\s+less|and\s+below|or\s+below|at\s+most)"
RANGE_JOIN = r"(?:to|through|and)"

def parse_range_from_text(text: str, *, hi_cap: int, lo_floor: int) -> Optional[Tuple[int, int]]:
    s = norm_text(text)

    # 1) X or higher / at least X
    m = re.search(rf"\b{NUM}{DEG}\s+{OR_HIGHER}\b", s)
    if m:
        x = int(m.group(1))
        return (x, hi_cap)

    # 2) X or lower / at most X
    m = re.search(rf"\b{NUM}{DEG}\s+{OR_LOWER}\b", s)
    if m:
        y = int(m.group(1))
        return (lo_floor, y)

    # 3) between X and Y
    m = re.search(rf"\bbetween\s+{NUM}{DEG}\s+and\s+{NUM}{DEG}\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        lo, hi = (a, b) if a <= b else (b, a)
        return (lo, hi)

    # 4) X to/through/and Y
    m = re.search(rf"\b{NUM}{DEG}\s+{RANGE_JOIN}\s+{NUM}{DEG}\b", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        lo, hi = (a, b) if a <= b else (b, a)
        return (lo, hi)

    # 5) fallback single number
    m = re.search(rf"\b{NUM}{DEG}\b", s)
    if m:
        x = int(m.group(1))
        return (x, x)

    return None

# ------------------------ AWC (latest temp) ------------------------

def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0

def fetch_latest_temp_f(station: str) -> Optional[Tuple[int, int]]:
    """
    Return (tempF_int, obsTime_epoch) from the newest METAR in the last hour.
    """
    data = http_get_json(AWC_URL, params={"ids": station, "format": "json", "hours": "1"})
    recs = data if isinstance(data, list) else (data.get("data") or [])
    if not recs:
        return None
    # pick newest by obsTime
    rec = max(recs, key=lambda r: r.get("obsTime", 0))
    t_c = rec.get("temp")
    if t_c is None:
        return None
    temp_f_int = int(round(c_to_f(float(t_c))))
    obs_epoch = int(rec.get("obsTime", 0))
    return (temp_f_int, obs_epoch)

# ------------------------ CSV I/O ------------------------

def write_report_csv(path: str, rows: List[Dict[str, Any]]) -> None:
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["slug", "low", "high", "result"])
        w.writeheader()
        for r in rows:
            w.writerow({"slug": r["slug"], "low": r["low"], "high": r["high"], "result": r.get("result", "")})

# ------------------------ Main loop ------------------------

def main():
    ap = argparse.ArgumentParser(description="Poll latest temperature and mark Polymarket range markets NO when tempF > high.")
    ap.add_argument("--event-slug", required=True, help="Polymarket event slug (e.g., highest-temperature-in-nyc-on-october-31)")
    ap.add_argument("--station", default="KLGA", help="METAR station ICAO (default: KLGA)")
    ap.add_argument("--interval", type=int, default=120, help="Poll interval in seconds (default: 120)")
    ap.add_argument("--out", default="live_report.csv", help="Output CSV path (default: live_report.csv)")
    ap.add_argument("--hi-cap", type=int, default=200, help="Upper bound for 'X or higher' parsing (default: 200)")
    ap.add_argument("--lo-floor", type=int, default=0, help="Lower bound for 'Y or lower' parsing (default: 0)")
    args = ap.parse_args()

    # 1) Fetch markets & build state
    try:
        event = fetch_event_by_slug(args.event_slug)
    except requests.HTTPError as e:
        print(f"[error] failed to fetch event: {e}", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"[error] {e}", file=sys.stderr)
        sys.exit(1)

    markets: List[Dict[str, Any]] = event.get("markets") or []
    open_markets = [m for m in markets if is_open_market(m)]
    if not open_markets:
        print("[info] no open/active markets found.", file=sys.stderr)
        write_report_csv(args.out, [])
        sys.exit(0)

    # Build working set: slug -> {low, high, result}
    work: Dict[str, Dict[str, Any]] = {}
    unresolved_count = 0
    for m in open_markets:
        label = label_for_parsing(m)
        rng = parse_range_from_text(label, hi_cap=args.hi_cap, lo_floor=args.lo_floor)
        if rng is None:
            # try description once
            desc = m.get("description") or ""
            rng = parse_range_from_text(desc, hi_cap=args.hi_cap, lo_floor=args.lo_floor) if isinstance(desc, str) else None
        low, high = (rng if rng is not None else (None, None))
        slug = m.get("slug") or label
        work[slug] = {"slug": slug, "low": low, "high": high, "result": ""}
        if low is not None and high is not None:
            unresolved_count += 1

    # Initial write
    write_report_csv(args.out, list(work.values()))
    print(f"[info] tracking {unresolved_count} market(s) with parsed ranges; polling every {args.interval}s…", file=sys.stderr)

    # 2) Polling loop
    last_obs_epoch_seen: Optional[int] = None
    try:
        while True:
            # If everything that had a range is already NO, stop.
            if all((v["result"] == "NO") or (v["low"] is None or v["high"] is None) for v in work.values()):
                print("[info] all ranged markets are marked NO; exiting.", file=sys.stderr)
                write_report_csv(args.out, list(work.values()))
                break

            try:
                got = fetch_latest_temp_f(args.station)
            except requests.HTTPError as e:
                print(f"[warn] METAR fetch HTTP error: {e}", file=sys.stderr)
                time.sleep(args.interval)
                continue
            except Exception as e:
                print(f"[warn] METAR fetch error: {e}", file=sys.stderr)
                time.sleep(args.interval)
                continue

            if not got:
                print("[warn] no METAR records in last hour; retrying…", file=sys.stderr)
                time.sleep(args.interval)
                continue

            tempF, obs_epoch = got
            # Skip if same obs as last time
            if last_obs_epoch_seen is not None and obs_epoch <= last_obs_epoch_seen:
                time.sleep(args.interval)
                continue
            last_obs_epoch_seen = obs_epoch

            # Evaluate markets not yet marked NO and with a parsed range
            changed = False
            for v in work.values():
                if v["result"] == "NO":
                    continue
                if v["low"] is None or v["high"] is None:
                    continue
                if tempF > v["high"]:
                    v["result"] = "NO"
                    changed = True

            if changed:
                print(f"[info] obs @ {obs_epoch} tempF={tempF} -> updated results.", file=sys.stderr)
                write_report_csv(args.out, list(work.values()))
            else:
                print(f"[info] obs @ {obs_epoch} tempF={tempF} -> no changes.", file=sys.stderr)

            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\n[info] interrupted; writing final report…", file=sys.stderr)
        write_report_csv(args.out, list(work.values()))

if __name__ == "__main__":
    main()
