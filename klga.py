#!/usr/bin/env python3
import time
import math
import csv
import sys
from datetime import datetime, timezone
from typing import Dict, Any, Optional, Tuple, List

import requests
from zoneinfo import ZoneInfo  # Python 3.9+

# ==========================
# Config
# ==========================
STATION_ID = "KLGA"
POLL_INTERVAL_SECONDS = 300  # 5 minutes
API_URL = "https://aviationweather.gov/api/data/metar"
USER_AGENT = "wu-klga-poller/1.0 (contact@example.com)"
LOCAL_TZ = ZoneInfo("America/New_York")  # WU displays station-local time
CSV_PATH = "klga_daily_observations.csv"

# ==========================
# Helpers: unit conversions
# ==========================
def c_to_f(c: float) -> float:
    return c * 9.0 / 5.0 + 32.0

def kt_to_mph(kt: float) -> float:
    return kt * 1.15078

def hpa_to_inhg(hpa: float) -> float:
    # Altimeter is given separately in the JSON; when present, prefer 'altim' (hPa-ish) or raw 'Axxxx'.
    return hpa * 0.0295299830714

# ==========================
# Helpers: meteorology
# ==========================
def rel_humidity_from_temp_dew_c(t_c: float, td_c: float) -> int:
    """Approximate RH from temp/dewpoint in °C (Magnus formula), as integer percent."""
    # Magnus-Tetens constants
    a, b = 17.625, 243.04
    alpha_t = (a * t_c) / (b + t_c)
    alpha_td = (a * td_c) / (b + td_c)
    rh = 100.0 * math.exp(alpha_td - alpha_t)
    rh = max(0.0, min(100.0, rh))
    return int(round(rh))

def wind_dir_to_cardinal(deg: Optional[float]) -> str:
    if deg is None or deg < 0:
        return "Calm"
    dirs = ["N","NNE","NE","ENE","E","ESE","SE","SSE",
            "S","SSW","SW","WSW","W","WNW","NW","NNW"]
    ix = int((deg + 11.25) // 22.5) % 16
    return dirs[ix]

# ==========================
# Helpers: METAR decoding
# ==========================
WX_MAP = {
    "TS": "Thunderstorm",
    "+TSRA": "Heavy Thunderstorm Rain",
    "-TSRA": "Light Thunderstorm Rain",
    "TSRA": "Thunderstorm Rain",
    "VCTS": "Nearby Thunderstorms",
    "+RA": "Heavy Rain", "RA": "Rain", "-RA": "Light Rain",
    "+SHRA": "Heavy Showers", "SHRA": "Showers", "-SHRA": "Light Showers",
    "+SN": "Heavy Snow", "SN": "Snow", "-SN": "Light Snow",
    "FZRA": "Freezing Rain", "PL": "Ice Pellets",
    "DZ": "Drizzle", "-DZ": "Light Drizzle", "+DZ": "Heavy Drizzle",
    "BR": "Mist", "FG": "Fog", "HZ": "Haze", "DU": "Dust", "FU": "Smoke",
    "SG": "Snow Grains", "GS": "Small Hail", "GR": "Hail",
    "IC": "Ice Crystals",
}

CLOUD_CONDITION_MAP = {
    "SKC": "Clear", "CLR": "Clear", "NSC": "Clear", "CAVOK": "Clear",
    "FEW": "Partly Cloudy", "SCT": "Partly Cloudy",
    "BKN": "Mostly Cloudy", "OVC": "Overcast"
}

def infer_condition(raw_metar: str, cover: Optional[str]) -> str:
    # Look for weather codes in raw METAR remarks/body first
    tokens = raw_metar.split()
    # Prefer longest matches first (e.g., +TSRA over TS)
    for tk in sorted(tokens, key=len, reverse=True):
        if tk in WX_MAP:
            return WX_MAP[tk]
        # Handle common prefixed codes like -RA, +RA, -SN, etc.
        # Also things like VCTS, SHRA typically appear as standalone tokens
        for code in WX_MAP.keys():
            if tk.startswith(code):
                return WX_MAP[code]
    # Fall back to cloud cover into a sky condition
    if cover and cover in CLOUD_CONDITION_MAP:
        return CLOUD_CONDITION_MAP[cover]
    return "Fair"

def parse_hourly_precip_inches_from_rmk(raw_metar: str) -> Optional[float]:
    """
    Parse 'Pxxxx' (hourly precip in hundredths of inches) from RMK.
    Returns inches as float or None if not present.
    """
    # Example: 'P0000' (0.00"), 'P0012' (0.12"), 'P0123' (1.23")
    parts = raw_metar.split()
    for i, tk in enumerate(parts):
        if tk.startswith("P") and len(tk) == 5 and tk[1:].isdigit():
            hundredths = int(tk[1:])
            return round(hundredths / 100.0, 2)
    return None

def extract_visibility_miles(visib_field: Any) -> str:
    """
    AWC JSON visib can be '10+' or a number (SM). WU shows '10 mi' or '10+' style.
    We'll render as '10 mi' normally; keep '10+' if source says '10+'.
    """
    if visib_field is None:
        return ""
    if isinstance(visib_field, str) and "+" in visib_field:
        return "10+"
    try:
        val = float(visib_field)
        # Format like WU: whole number if close to int, else one decimal
        if abs(val - round(val)) < 1e-6:
            return f"{int(round(val))}"
        return f"{val:.1f}"
    except Exception:
        return str(visib_field)

# ==========================
# Formatting for WU table
# ==========================
def format_row_like_wu(rec: Dict[str, Any]) -> Dict[str, Any]:
    """
    Convert one AWC JSON record into WU 'Daily Observations' style fields.
    Expected keys in 'rec' are from AWC API (metar json).
    """
    # Time (local, 12-hour)
    # Prefer obsTime (epoch seconds); fall back to reportTime
    dt_utc = None
    if "obsTime" in rec and isinstance(rec["obsTime"], (int, float)):
        dt_utc = datetime.fromtimestamp(rec["obsTime"], tz=timezone.utc)
    elif "reportTime" in rec:
        dt_utc = datetime.fromisoformat(rec["reportTime"].replace("Z", "+00:00"))
    else:
        dt_utc = datetime.now(timezone.utc)
    dt_local = dt_utc.astimezone(LOCAL_TZ)
    time_str = dt_local.strftime("%I:%M %p").lstrip("0")  # e.g., "7:51 AM"

    # Temperature / Dew (°F) rounded the way WU presents
    t_f = None
    td_f = None
    if rec.get("temp") is not None:
        t_f = int(round(c_to_f(float(rec["temp"]))))
    if rec.get("dewp") is not None:
        td_f = int(round(c_to_f(float(rec["dewp"]))))

    # Humidity (%)
    rh = ""
    if rec.get("temp") is not None and rec.get("dewp") is not None:
        rh = rel_humidity_from_temp_dew_c(float(rec["temp"]), float(rec["dewp"]))

    # Wind (cardinal + mph)
    wdir = rec.get("wdir")
    wspd = rec.get("wspd")
    gspd = rec.get("wgst")  # knots
    wind_str = "Calm"
    wind_mph = 0
    gust_mph = ""
    if isinstance(wspd, (int, float)) and wspd > 0:
        wind_mph = int(round(kt_to_mph(float(wspd))))
        cardinal = wind_dir_to_cardinal(float(wdir) if wdir is not None else -1)
        wind_str = f"{cardinal} {wind_mph}"
    else:
        wind_str = "Calm"
    if isinstance(gspd, (int, float)) and gspd > 0:
        gust_mph = int(round(kt_to_mph(float(gspd))))

    # Visibility (mi)
    vis = extract_visibility_miles(rec.get("visib"))
    vis_str = f"{vis}" if vis else ""

    # Pressure (inHg) — AWC JSON 'altim' appears in hPa-ish here for many stations; but rawOb has Axxxx.
    # Prefer 'rawOb' altimeter group if present for exact hundredths, else convert 'altim' to inches.
    pressure_in = ""
    raw_ob = rec.get("rawOb", "")
    a_idx = raw_ob.find(" A")
    altimeter_from_raw = None
    if a_idx != -1 and len(raw_ob) >= a_idx + 6:
        maybe = raw_ob[a_idx + 2:a_idx + 6]  # e.g., '2932'
        if maybe.isdigit() and len(maybe) == 4:
            altimeter_from_raw = float(maybe[:2] + "." + maybe[2:])  # 29.32
    if altimeter_from_raw is not None:
        pressure_in = f"{altimeter_from_raw:.2f}"
    elif rec.get("altim") is not None:
        # Some feeds place altim in hPa; if value ~990-1050, convert; if ~29-31, assume already inches.
        alt = float(rec["altim"])
        pressure_in = f"{(alt if alt < 100 else hpa_to_inhg(alt)):.2f}"

    # Precip (in) — WU shows hourly precip in that column.
    # Use 'Pxxxx' from RMK when available; otherwise 0.00 as many METARs omit it.
    precip_hr = parse_hourly_precip_inches_from_rmk(raw_ob)
    precip_str = f"{precip_hr:.2f}" if precip_hr is not None else "0.00"

    # Condition — from weather codes; else from cloud cover
    cover = rec.get("cover")
    condition = infer_condition(raw_ob, cover)

    # Build final row
    return {
        "Time": time_str,
        "Temperature (°F)": "" if t_f is None else t_f,
        "Dew Point (°F)": "" if td_f is None else td_f,
        "Humidity (%)": rh if rh != "" else "",
        "Wind": wind_str,                 # e.g., "WSW 15" (mph implied by column)
        "Gust (mph)": gust_mph,           # blank if none
        "Visibility (mi)": vis_str,       # e.g., "10" or "10+"
        "Pressure (in)": pressure_in,     # e.g., "29.32"
        "Precip. (in)": precip_str,       # hourly precip
        "Condition": condition
    }

# ==========================
# I/O
# ==========================
def fetch_latest_metars(ids: str, hours: int = 2) -> List[Dict[str, Any]]:
    params = {
        "ids": ids,
        "format": "json",
        "hours": str(hours)
    }
    headers = {"User-Agent": USER_AGENT}
    r = requests.get(API_URL, params=params, headers=headers, timeout=15)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, list):
        return data
    # Some responses wrap in dict; normalize
    if isinstance(data, dict) and "data" in data:
        return data["data"]
    return []

def write_csv_header_if_needed(path: str, fieldnames: List[str]) -> None:
    try:
        with open(path, "x", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
    except FileExistsError:
        pass

def append_rows(path: str, rows: List[Dict[str, Any]], fieldnames: List[str]) -> None:
    if not rows:
        return
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        for row in rows:
            writer.writerow(row)

# Keep a simple in-memory set of report identifiers to avoid duplicate rows
_seen_reports = set()

def report_signature(rec: Dict[str, Any]) -> Tuple:
    return (
        rec.get("icaoId"),
        rec.get("obsTime"),
        rec.get("reportTime"),
        rec.get("rawOb")
    )

# ==========================
# Main loop
# ==========================
FIELDNAMES = [
    "Time",
    "Temperature (°F)",
    "Dew Point (°F)",
    "Humidity (%)",
    "Wind",
    "Gust (mph)",
    "Visibility (mi)",
    "Pressure (in)",
    "Precip. (in)",
    "Condition",
]

def main():
    write_csv_header_if_needed(CSV_PATH, FIELDNAMES)
    print(f"Polling {STATION_ID} every {POLL_INTERVAL_SECONDS//60} min; writing to {CSV_PATH}", file=sys.stderr)
    while True:
        try:
            recs = fetch_latest_metars(STATION_ID, hours=2)
            # Sort by obsTime ascending so the CSV reads top-to-bottom in time
            recs.sort(key=lambda r: r.get("obsTime", 0))
            out_rows = []
            for rec in recs:
                sig = report_signature(rec)
                if sig in _seen_reports:
                    continue
                row = format_row_like_wu(rec)
                out_rows.append(row)
                _seen_reports.add(sig)
            if out_rows:
                append_rows(CSV_PATH, out_rows, FIELDNAMES)
                # Also echo the most recent row to stdout for convenience
                print(out_rows[-1])
        except Exception as e:
            print(f"[warn] {e}", file=sys.stderr)
        time.sleep(POLL_INTERVAL_SECONDS)

if __name__ == "__main__":
    main()
