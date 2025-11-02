#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Given a Polymarket EVENT slug, fetch the event and print ALL sub-market slugs.
Usage:
  python list_market_slugs.py --event-slug highest-temperature-in-nyc-on-october-31
"""

import argparse
import sys
from typing import Any, Dict, List, Optional

import requests

GAMMA_BASE = "https://gamma-api.polymarket.com"
UA = "pmkt-slug-lister/1.0 (+contact@example.com)"

def http_get_json(url: str, params: Optional[Dict[str, Any]] = None) -> Any:
    r = requests.get(url, params=params, headers={"User-Agent": UA}, timeout=25)
    r.raise_for_status()
    return r.json()

def fetch_event_by_slug(slug: str) -> Dict[str, Any]:
    url = f"{GAMMA_BASE}/events/slug/{slug}"
    return http_get_json(url)

def main():
    ap = argparse.ArgumentParser(description="List all market slugs for a Polymarket event.")
    ap.add_argument("--event-slug", required=True, help="Polymarket event slug (e.g., highest-temperature-in-nyc-on-october-31)")
    args = ap.parse_args()

    try:
        event = fetch_event_by_slug(args.event_slug)
    except requests.HTTPError as e:
        print(f"[error] failed to fetch event: {e}", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"[error] {e}", file=sys.stderr)
        sys.exit(1)

    markets: List[Dict[str, Any]] = event.get("markets") or []
    if not markets:
        print("[info] no markets found under this event", file=sys.stderr)
        sys.exit(0)

    # Print each market's slug (fallback to title if slug missing)
    for m in markets:
        slug = m.get("slug") or m.get("title") or m.get("question") or ""
        if isinstance(slug, str) and slug.strip():
            print(slug.strip())

if __name__ == "__main__":
    main()
