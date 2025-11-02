#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import math
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from zoneinfo import ZoneInfo  # Python 3.9+

# ==========================
# Config
# ==========================
STATION_ID = "KLGA"
API_URL = "https://aviationweather.gov/api/data/metar"
USER_AGENT = "wu-klga-poller/1.2 (contact@example.com)"
POLL_INTERVAL_SECONDS = 300  # 5 minutes
LOCAL_TZ = ZoneInfo("America/New_York")
CSV_PATH = "result.csv"

# Weather Underground-like columns + our extra fetch-time column
FIELDNAMES = [
    "Time",              # local, 12-hour like "7:51 AM"
    "Temperature (°F)",
    "Dew Point (°F)",
    "Humidity (%)",
    "Wind",              # e.g., "WSW 15" (mph)
    "Gust (mph)",
    "Visibility (mi)",   # e.g., "10" or "10+"
    "Pressure (in)",     # e.g., "29.32"
    "Precip. (in)",      # hourly precip
    "Condition",
    "TimeRecordFetched", # local "YYYY-MM-DD HH:MM:SS"
]

# ==========================
# Unit conversions & helpers
# ==========================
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
        # Preserve "10+"
        return "10+"
    try:
        val = float(visib_field)
        return f"{int(round(val))}" if abs(val - round(val)) < 1e-6 else f"{val:.1f}"
    except Exception:
        return str(visib_field)

def parse_altimeter_inhg_from_raw(raw_metar: str) -> str:
    """
    Parse Axxxx exactly → '29.32'. Avoid float math to match WU.
    """
    m = re.search(r'\sA(\d{4})\b', raw_metar)
    if not m:
        return ""
    d = m.group(1)
    return f"{d[:2]}.{d[2:]}"

def parse_hourly_precip_inches_from_rmk(raw_metar: str) -> Optional[float]:
    """
    Parse 'Pxxxx' (hundredths of inches) from RMK → float inches.
    """
    for tk in raw_metar.split():
        if len(tk) == 5 and tk.startswith("P") and tk[1:].isdigit():
            return round(int(tk[1:]) / 100.0, 2)
    return None

# Present weather / condition mapping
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
    # Prefer longest tokens first for matches like +TSRA
    for tk in sorted(tokens, key=len, reverse=True):
        if tk in WX_MAP:
            return WX_MAP[tk]
        for code in WX_MAP.keys():
            if tk.startswith(code):
                return WX_MAP[code]
    if cover and cover in CLOUD_CONDITION_MAP:
        return CLOUD_CONDITION_MAP[cover]
    return "Fair"

# ==========================
# HTTP with retries
# ==========================
def _get_with_retries(url, params, headers, timeout=20, tries=3, backoffs=(0.8, 2.5, 5.0)):
    last_exc = None
    for i in range(tries):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=timeout)
            # Treat 5xx as retryable
            if r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code} server error", response=r)
            r.raise_for_status()
            return r
        except Exception as e:
            last_exc = e
            if i < tries - 1:
                time.sleep(backoffs[min(i, len(backoffs)-1)])
            else:
                raise last_exc

# ==========================
# Fetching & transforms
# ==========================
def fetch_metars(ids: str, *, hours: Optional[int] = None,
                 start_iso: Optional[str] = None, end_iso: Optional[str] = None) -> List[Dict[str, Any]]:
    params = {"ids": ids, "format": "json"}
    if hours is not None:
        params["hours"] = str(hours)
    if start_iso and end_iso:
        params["date"] = f"{start_iso}/{end_iso}"
    headers = {"User-Agent": USER_AGENT}
    r = _get_with_retries(API_URL, params, headers)
    data = r.json()
    return data if isinstance(data, list) else data.get("data", [])

def local_time_str_from_epoch(epoch_sec: Optional[float]) -> Tuple[datetime, str]:
    if epoch_sec is None:
        dt_utc = datetime.now(timezone.utc)
    else:
        dt_utc = datetime.fromtimestamp(epoch_sec, tz=timezone.utc)
    dt_local = dt_utc.astimezone(LOCAL_TZ)
    return dt_local, dt_local.strftime("%I:%M %p").lstrip("0")

def format_row_like_wu(rec: Dict[str, Any], fetched_local_dt: datetime) -> Dict[str, Any]:
    # Time
    obs_epoch = rec.get("obsTime")
    _, time_str = local_time_str_from_epoch(obs_epoch)

    # Temps
    t_f = int(round(c_to_f(float(rec["temp"])))) if rec.get("temp") is not None else ""
    td_f = int(round(c_to_f(float(rec["dewp"])))) if rec.get("dewp") is not None else ""

    # Humidity
    rh = ""
    if rec.get("temp") is not None and rec.get("dewp") is not None:
        rh = rel_humidity_from_temp_dew_c(float(rec["temp"]), float(rec["dewp"]))

    # Wind / gust
    wspd = rec.get("wspd")
    wdir = rec.get("wdir")
    gspd = rec.get("wgst")
    if isinstance(wspd, (int, float)) and wspd > 0:
        wind_mph = int(round(kt_to_mph(float(wspd))))
        cardinal = wind_dir_to_cardinal(float(wdir) if wdir is not None else -1)
        wind_str = f"{cardinal} {wind_mph}"
    else:
        wind_str = "Calm"
    gust_str = int(round(kt_to_mph(float(gspd)))) if isinstance(gspd, (int, float)) and gspd > 0 else ""

    # Visibility
    vis_str = extract_visibility_miles(rec.get("visib"))

    # Pressure
    raw_ob = rec.get("rawOb", "") or ""
    pressure_in = parse_altimeter_inhg_from_raw(raw_ob)
    if not pressure_in:
        alt = rec.get("altim")
        if isinstance(alt, (int, float)):
            alt_in = alt if alt < 60 else hpa_to_inhg(float(alt))
            pressure_in = f"{alt_in:.2f}"

    # Precip (hourly)
    precip_hr = parse_hourly_precip_inches_from_rmk(raw_ob)
    precip_str = f"{precip_hr:.2f}" if precip_hr is not None else "0.00"

    # Condition
    condition = infer_condition(raw_ob, rec.get("cover"))

    # TimeRecordFetched (local)
    fetched_str = fetched_local_dt.strftime("%Y-%m-%d %H:%M:%S")

    return {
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

def write_csv_header_if_needed(path: str, fieldnames: List[str]) -> None:
    try:
        with open(path, "x", newline="") as f:
            csv.DictWriter(f, fieldnames=fieldnames).writeheader()
    except FileExistsError:
        pass

def load_existing_signatures(path: str) -> set:
    """
    Build a set of 'signatures' from the CSV if it exists.
    Signature = (Time, Pressure, Precip, Condition, Temp, Dew)
    (Heuristic to avoid duplicates across restarts.)
    """
    sigs = set()
    try:
        with open(path, "r", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                sig = (r.get("Time"), r.get("Pressure (in)"), r.get("Precip. (in)"),
                       r.get("Condition"), r.get("Temperature (°F)"), r.get("Dew Point (°F)"))
                sigs.add(sig)
    except FileNotFoundError:
        pass
    return sigs

def append_rows(path: str, rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        for row in rows:
            writer.writerow(row)

# Keep a runtime set of METAR signatures to avoid duplicates during a single run
_seen_runtime: set = set()

def rec_signature_runtime(rec: Dict[str, Any]) -> Tuple:
    return (
        rec.get("icaoId"),
        rec.get("obsTime"),
        rec.get("reportTime"),
        rec.get("rawOb"),
    )

# ==========================
# Backfill window helpers
# ==========================
def today_local_midnight_utc_range() -> Tuple[str, str]:
    now_local = datetime.now(LOCAL_TZ)
    start_local = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    end_local = now_local
    start_utc = start_local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_utc = end_local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return start_utc, end_utc

def hours_since_local_midnight() -> int:
    now_local = datetime.now(LOCAL_TZ)
    start_local = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    hrs = max(1, int(math.ceil((now_local - start_local).total_seconds() / 3600.0)))
    return hrs

# ==========================
# Main
# ==========================
def main():
    print(f"[info] Writing to {CSV_PATH}", file=sys.stderr)
    write_csv_header_if_needed(CSV_PATH, FIELDNAMES)
    existing_csv_sigs = load_existing_signatures(CSV_PATH)

    # --- Backfill: from local midnight to now ---
    start_utc, end_utc = today_local_midnight_utc_range()
    print(f"[info] Backfilling from {start_utc} to {end_utc} (UTC)", file=sys.stderr)

    try:
        backfill = fetch_metars(STATION_ID, start_iso=start_utc, end_iso=end_utc)
    except Exception as e:
        # Fallback: compute hours since local midnight and use 'hours='
        hrs = hours_since_local_midnight()
        print(f"[warn] date-window backfill failed ({e}); retrying with hours={hrs}", file=sys.stderr)
        backfill = fetch_metars(STATION_ID, hours=hrs)

    # Sort ascending by observation time
    backfill.sort(key=lambda r: r.get("obsTime", 0))
    bf_rows: List[Dict[str, Any]] = []
    fetched_local_dt = datetime.now(LOCAL_TZ)
    for rec in backfill:
        sig_runtime = rec_signature_runtime(rec)
        if sig_runtime in _seen_runtime:
            continue
        row = format_row_like_wu(rec, fetched_local_dt)
        # CSV duplicate heuristic (WU doesn't carry a unique id)
        sig_csv = (row["Time"], row["Pressure (in)"], row["Precip. (in)"],
                   row["Condition"], str(row["Temperature (°F)"]), str(row["Dew Point (°F)"]))
        if sig_csv in existing_csv_sigs:
            continue
        bf_rows.append(row)
        _seen_runtime.add(sig_runtime)
        existing_csv_sigs.add(sig_csv)

    if bf_rows:
        append_rows(CSV_PATH, bf_rows)
        print(f"[info] Backfilled {len(bf_rows)} rows.", file=sys.stderr)
    else:
        print("[info] Nothing to backfill (CSV already up to date).", file=sys.stderr)

    # --- Live polling loop every 5 minutes ---
    print(f"[info] Entering live polling every {POLL_INTERVAL_SECONDS//60} minutes…", file=sys.stderr)
    while True:
        try:
            recs = fetch_metars(STATION_ID, hours=2)
            recs.sort(key=lambda r: r.get("obsTime", 0))
            rows: List[Dict[str, Any]] = []
            fetched_local_dt = datetime.now(LOCAL_TZ)
            for rec in recs:
                sig_runtime = rec_signature_runtime(rec)
                if sig_runtime in _seen_runtime:
                    continue
                row = format_row_like_wu(rec, fetched_local_dt)
                sig_csv = (row["Time"], row["Pressure (in)"], row["Precip. (in)"],
                           row["Condition"], str(row["Temperature (°F)"]), str(row["Dew Point (°F)"]))
                if sig_csv in existing_csv_sigs:
                    _seen_runtime.add(sig_runtime)
                    continue
                rows.append(row)
                _seen_runtime.add(sig_runtime)
                existing_csv_sigs.add(sig_csv)
            if rows:
                append_rows(CSV_PATH, rows)
                print(f"[info] Appended {len(rows)} new row(s); last at {rows[-1]['Time']}", file=sys.stderr)
        except Exception as e:
            print(f"[warn] Poll failed: {e}", file=sys.stderr)

        time.sleep(POLL_INTERVAL_SECONDS)

if __name__ == "__main__":
    main()
