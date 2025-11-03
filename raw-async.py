# lambda_function.py  (Python 3.11+)
import json
import logging
import random
import re
import time
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, Iterable, Optional, Tuple
from urllib import parse as uparse
from urllib import request as ureq
from urllib.error import HTTPError, URLError

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError


# ---------------------------- logging ----------------------------
log = logging.getLogger("wx-hot-lambda")
if not log.handlers:
    h = logging.StreamHandler()
    h.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s"))
    log.addHandler(h)
log.setLevel(logging.INFO)


# ---------------------------- constants & regex ----------------------------
UA = "wx-hot/v1 (lambda)"
STATION_RE = r"[A-Z]{4}"  # ICAO
RE_LINE_HEAD = r"^(METAR|SPECI)\s+{station}\b"
RE_ZULU = r"\b(\d{2})(\d{2})(\d{2})Z\b"             # DD HH MM
RE_TGROUP = r"\bT([01])(\d{3})([01])(\d{3})\b"      # T sn TTT sn TdTdTd
SQS_URL_REGION = re.compile(r"^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/\d+/.+$", re.I)


# ---------------------------- HTTP helpers ----------------------------
def _headers() -> Dict[str, str]:
    return {
        "User-Agent": UA,
        "Accept": "text/plain",
        "Accept-Encoding": "identity",
        "Cache-Control": "no-store, no-cache, max-age=0, must-revalidate",
        "Pragma": "no-cache",
        "Connection": "close",
    }


def _build_url(base: str, params: Dict[str, str]) -> str:
    parsed = uparse.urlparse(base)
    q = dict(uparse.parse_qsl(parsed.query, keep_blank_values=True))
    q.update(params)
    return uparse.urlunparse(parsed._replace(query=uparse.urlencode(q)))


def _http_get_text_blocking(url: str, timeout: float) -> Optional[str]:
    req = ureq.Request(url, headers=_headers(), method="GET")
    with ureq.urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        if status == 204:
            return None
        if status != 200:
            raise HTTPError(url, status, f"HTTP {status}", resp.headers, None)
        body = resp.read()
        if not body:
            return None
        return body.decode("utf-8", errors="replace")


async def http_get_text(url: str, timeout: float) -> Optional[str]:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, _http_get_text_blocking, url, timeout)


def _iter_lines(s: str) -> Iterable[str]:
    for line in s.splitlines():
        line = line.strip()
        if line:
            yield line


# ---------------------------- parsing helpers ----------------------------
def _parse_tgroup_temp_tenths(line: str) -> Optional[int]:
    m = re.search(RE_TGROUP, line)
    if not m:
        return None
    sign_bit = int(m.group(1))
    ttt = int(m.group(2))
    return -ttt if sign_bit == 1 else ttt  # tenths °C (signed)


def _extract_utc_epoch_from_zulu(now_utc: datetime, day: int, hh: int, mm: int) -> int:
    """
    Reconstruct UTC datetime using current UTC year/month with (day, hh, mm).
    If constructed time is > now+3h, assume previous month.
    """
    year = now_utc.year
    month = now_utc.month
    dt = datetime(year, month, day, hh, mm, 0, tzinfo=timezone.utc)
    if dt - now_utc > timedelta(hours=3):
        if month == 1:
            p_year, p_month = year - 1, 12
        else:
            p_year, p_month = year, month - 1
        from calendar import monthrange
        last_day = monthrange(p_year, p_month)[1]
        safe_day = min(day, last_day)
        dt = datetime(p_year, p_month, safe_day, hh, mm, 0, tzinfo=timezone.utc)
    return int(dt.timestamp())


def _pick_newest_valid_line(lines: Iterable[str], station: str) -> Optional[Tuple[str, int, int]]:
    """
    Valid line must:
      - Start with METAR|SPECI and exact station
      - Contain Z time group (DDHHMMZ)
      - Contain T-group (strict)
    Return newest by obsEpoch: (line, obsEpoch, temp_tenthsC)
    """
    head_re = re.compile(RE_LINE_HEAD.format(station=re.escape(station)), re.IGNORECASE)
    zulu_re = re.compile(RE_ZULU)
    now_utc = datetime.now(timezone.utc)

    best: Optional[Tuple[str, int, int]] = None
    for ln in lines:
        if not head_re.search(ln):
            continue
        zm = zulu_re.search(ln)
        if not zm:
            continue
        t10 = _parse_tgroup_temp_tenths(ln)
        if t10 is None:
            continue

        day = int(zm.group(1)); hh = int(zm.group(2)); mm = int(zm.group(3))
        try:
            epoch = _extract_utc_epoch_from_zulu(now_utc, day, hh, mm)
        except Exception as e:
            log.debug(f"Epoch compute failed; skip line. err={e} line={ln}")
            continue

        if best is None or epoch > best[1]:
            best = (ln, epoch, t10)

    return best


def _f_from_tenths_c_half_down(t10: int) -> Tuple[int, bool]:
    """
    Exact Fahrenheit rounding:
      F = 32 + (9 * t10) / 50
    Round to nearest integer; ties (.5) round DOWN.
    Returns (F_int, was_tie).
    """
    num = t10 * 9 + 1600  # numerator over 50
    q, r = divmod(num, 50)  # floor division even for negatives
    if r < 25:
        return q, False
    if r > 25:
        return q + 1, False
    return q, True  # tie → DOWN


# ---------------------------- SQS ----------------------------
def _sqs_client_for_url(queue_url: str):
    m = SQS_URL_REGION.match(queue_url)
    if not m:
        raise RuntimeError(f"Cannot parse region from SQS URL: {queue_url}")
    region = m.group(1)
    return boto3.client("sqs", region_name=region, config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"}))


def _send_to_sqs(queue_url: str, body: Dict[str, Any]) -> Optional[str]:
    sqs = _sqs_client_for_url(queue_url)
    try:
        resp = sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(body, ensure_ascii=False))
        return resp.get("MessageId")
    except (BotoCoreError, ClientError) as e:
        log.error(f"SQS send failed: {e}")
        return None


# ---------------------------- SNS parsing ----------------------------
def _parse_sns_event(event) -> Optional[Dict[str, Any]]:
    # SNS envelope
    try:
        recs = event.get("Records")
        if isinstance(recs, list) and recs and recs[0].get("EventSource") == "aws:sns":
            msg_raw = recs[0]["Sns"]["Message"]
            return json.loads(msg_raw)
    except Exception:
        pass
    # direct invoke (console test)
    if isinstance(event, dict) and "schema" in event:
        return event
    if isinstance(event, str):
        try:
            return json.loads(event)
        except Exception:
            return None
    return None


# ---------------------------- async poll loop ----------------------------
async def poll_once(endpoint_url: str, station: str, per_try_timeout: float) -> Optional[Tuple[int, int]]:
    """
    One async attempt:
      - GET raw METAR (cache-busted)
      - Pick newest valid line with T-group
      - Return (obsEpoch, tempF) or None if not found yet
    """
    url = _build_url(
        endpoint_url,
        {
            "ids": station,
            "format": "raw",
            "taf": "false",
            "hours": "1.5",
            "_": f"{time.time_ns()}-{random.randint(1000, 9999)}",
        },
    )
    try:
        txt = await http_get_text(url, timeout=per_try_timeout)
        if not txt:
            return None
        pick = _pick_newest_valid_line(_iter_lines(txt), station)
        if not pick:
            return None
        line, obs_epoch, t10 = pick
        f_int, was_tie = _f_from_tenths_c_half_down(t10)
        if was_tie:
            log.info(f"Rounding tie at F=({f_int}+0.5) from T-group (t10={t10}); rounding DOWN to {f_int}. line={line}")
        return obs_epoch, f_int
    except (HTTPError, URLError) as e:
        log.debug(f"HTTP error: {e}")
        return None
    except Exception as e:
        log.warning(f"Unexpected error during poll_once: {e}")
        return None


# ---------------------------- handler ----------------------------
def lambda_handler(event, context):
    """
    SNS JSON required:
    {
      "schema": "wx.hot.v1",
      "station": "KLGA",
      "endpoint_url": "https://aviationweather.gov/api/data/metar",
      "output_queue_url": "https://sqs.us-east-2.amazonaws.com/146668382264/weather-klga",
      "run_id": "auto"
    }
    """
    log.info(f"START event={json.dumps(event) if isinstance(event, (dict, list)) else str(event)}")

    msg = _parse_sns_event(event)
    if not isinstance(msg, dict):
        log.error("Invalid or missing SNS message; abort.")
        return {"ok": False, "reason": "bad_sns_message"}

    schema = str(msg.get("schema", "")).strip()
    station = str(msg.get("station", "")).strip().upper()
    endpoint_url = str(msg.get("endpoint_url", "")).strip()
    out_q = str(msg.get("output_queue_url", "")).strip()
    run_id = msg.get("run_id")

    if schema != "wx.hot.v1" or not station or not endpoint_url or not out_q:
        log.error("Missing/invalid fields. Need schema=wx.hot.v1, station, endpoint_url, output_queue_url.")
        return {"ok": False, "reason": "bad_config"}
    if not re.fullmatch(STATION_RE, station):
        log.error(f"Invalid ICAO station: {station!r}")
        return {"ok": False, "reason": "bad_station"}

    max_tries = 100
    per_try_timeout = 3.0  # seconds
    safety_ms = 2000

    async def main_async():
        for attempt in range(1, max_tries + 1):
            # Respect Lambda remaining time
            try:
                if context.get_remaining_time_in_millis() <= safety_ms:
                    log.warning("Near Lambda timeout; exiting without sending.")
                    return {"ok": False, "reason": "near_timeout"}
            except Exception:
                pass

            t0 = time.monotonic()
            result = await poll_once(endpoint_url, station, per_try_timeout)
            if result is not None:
                obs_epoch, tempF = result
                payload: Dict[str, Any] = {
                    "station": station,
                    "obsEpoch": int(obs_epoch),
                    "tempF": int(tempF),
                    "sentNs": str(time.time_ns()),
                }
                if run_id is not None:
                    payload["run_id"] = run_id

                mid = _send_to_sqs(out_q, payload)
                if mid:
                    log.info(f"SENT to SQS MessageId={mid} payload={json.dumps(payload, ensure_ascii=False)}")
                    return {"ok": True, "messageId": mid, "attempt": attempt}
                else:
                    log.error("SQS send returned no MessageId; continue trying.")

            # pace to ~1 Hz
            dt = time.monotonic() - t0
            sleep_for = max(0.0, 1.0 - dt)
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)

        log.info("No valid T-group METAR within 100 attempts; exiting without sending.")
        return {"ok": False, "reason": "no_valid_tgroup"}

    return asyncio.run(main_async())
