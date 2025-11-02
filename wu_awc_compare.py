#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Compare AWC METAR history (today) with Weather Underground's 'Daily Observations' table,
but ONLY for: Temperature (°F) and Dew Point (°F).

Outputs:
  - result.csv           : AWC -> WU-formatted rows (+ TimeRecordFetched)
  - compare_report.csv   : comparisons for Time + Temp + Dew only

Usage:
  python wu_awc_compare.py --station KLGA \
    --wu-url "https://www.wunderground.com/history/daily/us/ny/new-york-city/KLGA"
"""

import argparse
import csv
import math
import re
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import requests
from bs4 import BeautifulSoup
from zoneinfo import ZoneInfo

# Optional dynamic render (Playwright) for JS-rendered WU table
try:
    from playwright.sync_api import sync_playwright
    HAVE_PLAYWRIGHT = True
except Exception:
    HAVE_PLAYWRIGHT = False

API_URL = "https://aviationweather.gov/api/data/metar"
USER_AGENT = "wu-klga-compare/1.4 (contact@example.com)"
LOCAL_TZ = ZoneInfo("America/New_York")   # adjust if comparing a non-Eastern station

# We still write a full WU-style CSV for AWC, but only compare Temp & Dew.
FIELDNAMES = [
    "Time",              # local 12-hour string e.g. 7:51 AM
    "Temperature (°F)",
    "Dew Point (°F)",
    "Humidity (%)",
    "Wind",              # Cardinal + mph, e.g., WSW 15  (or Calm)
    "Gust (mph)",
    "Visibility (mi)",   # "10" or "10+"
    "Pressure (in)",     # e.g., 29.32 (Axxxx)
    "Precip. (in)",      # last-hour precip
    "Condition",
    "TimeRecordFetched", # local "YYYY-MM-DD HH:MM:SS"
]

COMPARE_FIELDS = ["Temperature (°F)", "Dew Point (°F)"]

# ---------------- Unit conversions & helpers ----------------

def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0

def kt_to_mph(kt: float) -> float:
    return kt * 1.15078

def hpa_to_inhg(hpa: float) -> float:
    return hpa * 0.0295299830714

def rel_humidity_from_temp_dew_c(t_c: float, td_c: float) -> int:
    """Approximate RH from temp/dewpoint in °C (Magnus)."""
    a, b = 17.625, 243.04
    alpha_t = (a * t_c) / (b + t_c)
    alpha_td = (a * td_c) / (b + td_c)
    rh = 100.0 * math.exp(alpha_td - alpha_t)
    return int(round(max(0.0, min(100.0, rh))))

def wind_dir_to_cardinal(deg: Optional[float]) -> str:
    if deg is None or deg < 0:
        return "Calm"
    dirs = ["N","NNE","NE","ENE","E","ESE","SE","SSE",
            "S","SSW","SW","WSW","W","WNW","NW","NNW"]
    ix = int((deg + 11.25) // 22.5) % 16
    return dirs[ix]

def extract_visibility_miles(visib_field: Any) -> str:
    if visib_field is None:
        return ""
    if isinstance(visib_field, str) and "+" in visib_field:
        return "10+"
    try:
        val = float(visib_field)
        return f"{int(round(val))}" if abs(val - round(val)) < 1e-6 else f"{val:.1f}"
    except Exception:
        return str(visib_field)

def parse_altimeter_inhg_from_raw(raw_metar: str) -> str:
    """Parse Axxxx exactly → '29.32' (no float math)."""
    m = re.search(r'\sA(\d{4})\b', raw_metar)
    if not m:
        return ""
    d = m.group(1)
    return f"{d[:2]}.{d[2:]}"

def parse_hourly_precip_inches_from_rmk(raw_metar: str) -> Optional[float]:
    """Parse 'Pxxxx' (hundredths of inches) from RMK → float inches."""
    for tk in raw_metar.split():
        if len(tk) == 5 and tk.startswith("P") and tk[1:].isdigit():
            return round(int(tk[1:]) / 100.0, 2)
    return None

WX_MAP = {
    "TS": "Thunderstorm",
    "+TSRA": "Heavy Thunderstorm Rain", "-TSRA": "Light Thunderstorm Rain", "TSRA": "Thunderstorm Rain",
    "VCTS": "Nearby Thunderstorms",
    "+RA": "Heavy Rain", "RA": "Rain", "-RA": "Light Rain",
    "+SHRA": "Heavy Showers", "SHRA": "Showers", "-SHRA": "Light Showers",
    "+SN": "Heavy Snow", "SN": "Snow", "-SN": "Light Snow",
    "FZRA": "Freezing Rain", "PL": "Ice Pellets",
    "DZ": "Drizzle", "-DZ": "Light Drizzle", "+DZ": "Heavy Drizzle",
    "BR": "Mist", "FG": "Fog", "HZ": "Haze", "DU": "Dust", "FU": "Smoke",
    "SG": "Snow Grains", "GS": "Small Hail", "GR": "Hail", "IC": "Ice Crystals",
}
CLOUD_CONDITION_MAP = {
    "SKC": "Clear", "CLR": "Clear", "NSC": "Clear", "CAVOK": "Clear",
    "FEW": "Partly Cloudy", "SCT": "Partly Cloudy",
    "BKN": "Mostly Cloudy", "OVC": "Overcast"
}

def infer_condition(raw_metar: str, cover: Optional[str]) -> str:
    tokens = raw_metar.split()
    for tk in sorted(tokens, key=len, reverse=True):
        if tk in WX_MAP:
            return WX_MAP[tk]
        for code in WX_MAP.keys():
            if tk.startswith(code):
                return WX_MAP[code]
    if cover and cover in CLOUD_CONDITION_MAP:
        return CLOUD_CONDITION_MAP[cover]
    return "Fair"

# ---------------- Robust cleaners ----------------

NBSP = "\u00a0"

def clean_text(s: str) -> str:
    return (s or "").replace(NBSP, " ").strip()

def clean_number_str(s: str) -> str:
    """Remove all but digits, sign, and dot, e.g. '29.27°in' -> '29.27'."""
    s = clean_text(s)
    s = s.replace(",", ".")
    return re.sub(r"[^0-9\.\-\+]", "", s)

def to_int_or_blank(s: str):
    s2 = clean_number_str(s)
    if s2 == "" or s2 in {"+", "-", ".", "+.", "-."}:
        return ""
    try:
        return int(round(float(s2)))
    except ValueError:
        return ""

# ---------------- HTTP helpers ----------------

def http_get(url: str, params: Optional[dict] = None, ua: Optional[str] = None, timeout: int = 25) -> requests.Response:
    headers = {"User-Agent": ua or USER_AGENT}
    r = requests.get(url, params=params, headers=headers, timeout=timeout)
    r.raise_for_status()
    return r

# ---------------- AWC fetch/format ----------------

def hours_since_local_midnight(tz: ZoneInfo) -> int:
    now_local = datetime.now(tz)
    start_local = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    hrs = max(1, int(math.ceil((now_local - start_local).total_seconds() / 3600.0)))
    return hrs

def fetch_awc_metars_today(station: str, tz: ZoneInfo) -> List[Dict[str, Any]]:
    hrs = hours_since_local_midnight(tz)
    r = http_get(API_URL, params={"ids": station, "format": "json", "hours": str(hrs)})
    data = r.json()
    recs = data if isinstance(data, list) else data.get("data", [])
    recs.sort(key=lambda x: x.get("obsTime", 0))
    return recs

def local_dt_from_obs_epoch(epoch_sec: Optional[float], tz: ZoneInfo) -> datetime:
    if epoch_sec is None:
        dt_utc = datetime.now(timezone.utc)
    else:
        dt_utc = datetime.fromtimestamp(epoch_sec, tz=timezone.utc)
    return dt_utc.astimezone(tz)

def to_wu_like_row(rec: Dict[str, Any], fetched_local_dt: datetime, tz: ZoneInfo) -> Dict[str, Any]:
    dt_local = local_dt_from_obs_epoch(rec.get("obsTime"), tz)
    time_str = dt_local.strftime("%I:%M %p").lstrip("0")
    t_f = int(round(c_to_f(float(rec["temp"])))) if rec.get("temp") is not None else ""
    td_f = int(round(c_to_f(float(rec["dewp"])))) if rec.get("dewp") is not None else ""

    # RH not compared anymore, but still written to result.csv for completeness
    rh = ""
    if rec.get("temp") is not None and rec.get("dewp") is not None:
        rh = rel_humidity_from_temp_dew_c(float(rec["temp"]), float(rec["dewp"]))

    wspd = rec.get("wspd"); wdir = rec.get("wdir"); gspd = rec.get("wgst")
    if isinstance(wspd, (int, float)) and wspd > 0:
        wind_mph = int(round(kt_to_mph(float(wspd))))
        cardinal = wind_dir_to_cardinal(float(wdir) if wdir is not None else -1)
        wind_str = f"{cardinal} {wind_mph}"
    else:
        wind_str = "Calm"
    gust_str = int(round(kt_to_mph(float(gspd)))) if isinstance(gspd, (int, float)) and gspd > 0 else ""

    vis_str = extract_visibility_miles(rec.get("visib"))
    raw_ob = rec.get("rawOb", "") or ""
    pressure_in = parse_altimeter_inhg_from_raw(raw_ob)
    if not pressure_in:
        alt = rec.get("altim")
        if isinstance(alt, (int, float)):
            alt_in = alt if alt < 60 else hpa_to_inhg(float(alt))
            pressure_in = f"{alt_in:.2f}"
    precip_hr = parse_hourly_precip_inches_from_rmk(raw_ob)
    precip_str = f"{precip_hr:.2f}" if precip_hr is not None else "0.00"
    condition = infer_condition(raw_ob, rec.get("cover"))
    fetched_str = fetched_local_dt.strftime("%Y-%m-%d %H:%M:%S")

    row = {
        "Time": time_str,
        "Temperature (°F)": t_f,
        "Dew Point (°F)": td_f,
        "Humidity (%)": rh if rh != "" else "",
        "Wind": wind_str,
        "Gust (mph)": gust_str,
        "Visibility (mi)": vis_str,
        "Pressure (in)": pressure_in,
        "Precip. (in)": precip_str,
        "Condition": condition,
        "TimeRecordFetched": fetched_str,
    }
    row["_obs_dt_local"] = dt_local  # for matching
    return row

def write_csv(path: str, rows: List[Dict[str, Any]], fieldnames: List[str]) -> None:
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fieldnames})

# ---------------- WU scraping (static + dynamic fallback) ----------------

def parse_wu_table_from_html(html: str) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")

    # Find a table that has at least Time, Temperature, Dew Point
    tables = soup.find_all("table")
    target = None
    for t in tables:
        headers = [th.get_text(strip=True) for th in t.find_all("th")]
        if not headers:
            continue
        hset = {h.lower() for h in headers}
        if "time" in hset and any("temperature" in h for h in hset) \
           and any("dew point" in h for h in hset):
            target = t
            break

    if not target:
        return []

    headers = [th.get_text(strip=True) for th in target.find_all("th")]
    idx = {h: i for i, h in enumerate(headers)}

    def find_col(*cands) -> Optional[int]:
        for cand in cands:
            for h, i in idx.items():
                if cand.lower() == h.lower():
                    return i
        return None

    cTime = find_col("Time")
    cTemp = find_col("Temperature", "Temp", "Temperature (°F)")
    cDew  = find_col("Dew Point", "Dew Point (°F)")

    out = []
    for tr in target.find_all("tr"):
        tds = tr.find_all("td")
        if not tds:
            continue

        def get(i):
            if i is None or i >= len(tds): return ""
            return tds[i].get_text(strip=True)

        time_str = clean_text(get(cTime))
        if not time_str:
            continue

        row = {
            "Time": time_str,
            "Temperature (°F)": to_int_or_blank(get(cTemp).replace("°", "")),
            "Dew Point (°F)": to_int_or_blank(get(cDew).replace("°", "")),
        }
        out.append(row)
    return out

def fetch_wu_daily_rows(url: str) -> List[Dict[str, Any]]:
    """Try static scrape first; if empty, fall back to Playwright (if available)."""
    # Static attempt
    try:
        r = http_get(url, ua=USER_AGENT)
        rows = parse_wu_table_from_html(r.text)
        if rows:
            return rows
        print("[info] WU table not found in static HTML; trying dynamic render…", file=sys.stderr)
    except Exception as e:
        print(f"[warn] Static fetch failed: {e}", file=sys.stderr)

    # Dynamic fallback
    if not HAVE_PLAYWRIGHT:
        print("[warn] Playwright not installed; cannot render JS. Install with 'pip install playwright' then 'python -m playwright install'.", file=sys.stderr)
        return []

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(user_agent=USER_AGENT, viewport={"width": 1280, "height": 2000})
            page = ctx.new_page()
            page.goto(url, wait_until="domcontentloaded")
            page.wait_for_selector("table", timeout=15000)
            page.wait_for_timeout(2500)
            page.mouse.wheel(0, 1500)
            page.wait_for_timeout(1000)
            html = page.content()
            rows = parse_wu_table_from_html(html)
            browser.close()
            return rows
    except Exception as e:
        print(f"[warn] Dynamic render failed: {e}", file=sys.stderr)
        return []

# ---------------- Matching & comparison ----------------

def minute_key(dt: datetime) -> int:
    return int(dt.timestamp() // 60)

def parse_wu_time_to_minutes(time_str: str, tz: ZoneInfo) -> Optional[int]:
    try:
        today = datetime.now(tz)
        dt = datetime.strptime(time_str.strip(), "%I:%M %p")
        dt_full = today.replace(hour=dt.hour, minute=dt.minute, second=0, microsecond=0)
        return minute_key(dt_full)
    except Exception:
        return None

def compare_rows(awc_rows: List[Dict[str, Any]], wu_rows: List[Dict[str, Any]], tz: ZoneInfo,
                 tolerance_min: int = 5) -> List[Dict[str, Any]]:
    """
    For each WU row, find the nearest AWC row within ±tolerance_min and compare ONLY:
    Temperature (°F) and Dew Point (°F).
    """
    # Build AWC index by minute
    awc_index: Dict[int, Dict[str, Any]] = {}
    for r in awc_rows:
        dt = r["_obs_dt_local"]
        awc_index[minute_key(dt)] = r

    result: List[Dict[str, Any]] = []
    for w in wu_rows:
        tkey = parse_wu_time_to_minutes(w["Time"], tz)
        best = None
        best_delta = 10**9
        if tkey is not None:
            for d in range(-tolerance_min, tolerance_min + 1):
                cand = awc_index.get(tkey + d)
                if cand and abs(d) < best_delta:
                    best = cand
                    best_delta = abs(d)

        if not best:
            result.append({
                "Time(WU)": w["Time"], "Time(AWC)": "", "MinutesDelta": "",
                "Field": "ALL(Temp/Dew)", "WU": "<row>", "AWC": "<missing within tolerance>", "Status": "no-awc"
            })
            continue

        for f in COMPARE_FIELDS:
            wu_val = w.get(f, "")
            awc_val = best.get(f, "")
            # Normalize: both are integers
            try:
                wu_val = int(wu_val) if wu_val != "" else wu_val
            except Exception:
                pass
            try:
                awc_val = int(awc_val) if awc_val != "" else awc_val
            except Exception:
                pass
            status = "match" if wu_val == awc_val else "diff"
            result.append({
                "Time(WU)": w["Time"],
                "Time(AWC)": best["Time"],
                "MinutesDelta": best_delta,
                "Field": f,
                "WU": wu_val,
                "AWC": awc_val,
                "Status": status
            })
    return result

# ---------------- CLI ----------------

def main():
    ap = argparse.ArgumentParser(description="Compare AWC METAR history with WU Daily Observations (Temp/Dew only).")
    ap.add_argument("--station", default="KLGA", help="ICAO station id (default: KLGA)")
    ap.add_argument("--wu-url", required=True, help="WU 'history/daily' page URL for the station")
    ap.add_argument("--result-csv", default="result.csv", help="Output CSV for AWC->WU-like rows")
    ap.add_argument("--report-csv", default="compare_report.csv", help="Output CSV for comparison report (Temp + Dew)")
    ap.add_argument("--tolerance-min", type=int, default=5, help="Time matching tolerance in minutes (default 5)")
    args = ap.parse_args()

    station = args.station
    tz = LOCAL_TZ

    print(f"[info] Fetching AWC (hours since local midnight) for {station}…", file=sys.stderr)
    awc_raw = fetch_awc_metars_today(station, tz)
    fetched_local_dt = datetime.now(tz)
    awc_rows = [to_wu_like_row(rec, fetched_local_dt, tz) for rec in awc_raw]
    write_csv(args.result_csv, awc_rows, FIELDNAMES)
    print(f"[info] Wrote {len(awc_rows)} AWC rows to {args.result_csv}", file=sys.stderr)

    print(f"[info] Fetching WU Daily Observations table…", file=sys.stderr)
    wu_rows = fetch_wu_daily_rows(args.wu_url)
    print(f"[info] Parsed {len(wu_rows)} WU rows.", file=sys.stderr)

    print(f"[info] Comparing ONLY Temp/Dew with ±{args.tolerance_min} minute tolerance…", file=sys.stderr)
    report = compare_rows(awc_rows, wu_rows, tz, tolerance_min=args.tolerance_min)

    report_fields = ["Time(WU)", "Time(AWC)", "MinutesDelta", "Field", "WU", "AWC", "Status"]
    with open(args.report_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=report_fields)
        w.writeheader()
        for row in report:
            w.writerow(row)

    total = len(report)
    diffs = sum(1 for r in report if r["Status"] == "diff")
    missing = sum(1 for r in report if r["Status"] == "no-awc")
    matches = total - diffs - missing
    print(f"[summary] comparisons: {total} | matches: {matches} | diffs: {diffs} | no-awc: {missing}", file=sys.stderr)
    print(f"[info] Wrote comparison details to {args.report_csv}", file=sys.stderr)

if __name__ == "__main__":
    try:
        main()
    except requests.HTTPError as e:
        print(f"[error] HTTP: {e}", file=sys.stderr)
        sys.exit(2)
    except Exception as e:
        print(f"[error] {e}", file=sys.stderr)
        sys.exit(1)

