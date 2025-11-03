# lambda_function.py — JSON endpoint, blocking HTTP/1.1, SNS-config override, 90s window,
# half-down rounding, no meta, no freshness, no T-group parsing.

import os
import json
import time
import random
import logging
import re
from typing import Any, Dict, List, Optional
from urllib import request as ureq
from urllib import parse as uparse
from urllib.error import URLError, HTTPError
from decimal import Decimal, ROUND_HALF_DOWN

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

# ---------- Env defaults (used only if SNS message does not provide them) ----------
ENV_ENDPOINT_URL  = os.environ.get("ENDPOINT_URL", "").strip()
ENV_STATION       = os.environ.get("STATION", "").strip()
ENV_SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "").strip()

# ---------- Logging ----------
log = logging.getLogger("wx-lambda")
if not log.handlers:
    h = logging.StreamHandler()
    h.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s %(message)s"))
    log.addHandler(h)
log.setLevel(logging.INFO)

# ---------- SQS region helper ----------
_REGION_RE = re.compile(r"^https://sqs[.-]([a-z0-9-]+)\.amazonaws\.com/\d+/.+$", re.I)
def _region_from_queue_url(url: str) -> str:
    m = _REGION_RE.match(url)
    if not m:
        raise RuntimeError(f"Cannot parse region from SQS URL: {url}")
    return m.group(1)

def _build_sqs(queue_url: str):
    return boto3.client(
        "sqs",
        region_name=_region_from_queue_url(queue_url),
        config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"}),
    )

# ---------- HTTP helpers (urllib, HTTP/1.1, blocking) ----------
UA_BASE = "wx-hot2/1.0 (+contact@example.com)"

def _headers(alt: bool) -> Dict[str, str]:
    accept = "application/json" if not alt else "application/json;q=1, */*;q=0.8"
    return {
        "User-Agent": f"{UA_BASE} lambda",
        "Accept": accept,
        "Accept-Encoding": "identity",
        "Cache-Control": "no-store, no-cache, max-age=0, must-revalidate",
        "Pragma": "no-cache",
        "Connection": "keep-alive",
    }

def _build_url(base: str, params: Dict[str, str]) -> str:
    parsed = uparse.urlparse(base)
    q = dict(uparse.parse_qsl(parsed.query, keep_blank_values=True))
    q.update(params)
    new_query = uparse.urlencode(q)
    return uparse.urlunparse(parsed._replace(query=new_query))

def _http_get_json(url: str, headers: Dict[str, str], timeout: float) -> Any:
    req = ureq.Request(url, headers=headers, method="GET")
    with ureq.urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        ctype = resp.headers.get("Content-Type", "").lower()
        body = resp.read()
        if status != 200:
            if status == 204:
                return None
            raise HTTPError(url, status, f"HTTP {status}", resp.headers, None)
        if "application/json" not in ctype and not (body.startswith(b"[") or body.startswith(b"{")):
            return None
        try:
            return json.loads(body.decode("utf-8"))
        except Exception:
            return None

def _extract_records(data: Any) -> List[Dict[str, Any]]:
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        inner = data.get("data")
        if isinstance(inner, list):
            return inner
    return []

def _pick_record(recs: List[Dict[str, Any]]) -> Dict[str, Any]:
    def key(r: Dict[str, Any]) -> int:
        try:
            return int(r.get("obsTime", 0))
        except Exception:
            return 0
    return max(recs, key=key) if recs else {}

# ---------- Celsius → Fahrenheit (half-down ties, with tie logging) ----------
def _c_to_f_half_down_int(c_val: float) -> int:
    c = Decimal(str(c_val))
    f = (c * Decimal(9) / Decimal(5)) + Decimal(32)
    frac = f - f.to_integral_value(rounding="ROUND_FLOOR")
    if frac == Decimal("0.5"):
        log.info(f"Half-tie at {f}°F from {c}°C; rounding DOWN per policy.")
    return int(f.quantize(Decimal("1"), rounding=ROUND_HALF_DOWN))

# ---------- SNS config parsing ----------
def _get_sns_message(event: Any) -> Optional[Dict[str, Any]]:
    """
    If event is an SNS envelope, return the JSON-decoded message dict.
    Otherwise return None.
    """
    try:
        if isinstance(event, dict) and "Records" in event:
            recs = event.get("Records") or []
            if recs and isinstance(recs, list):
                r0 = recs[0]
                if r0.get("EventSource") == "aws:sns" and "Sns" in r0:
                    msg_raw = r0["Sns"].get("Message")
                    if isinstance(msg_raw, str):
                        return json.loads(msg_raw)
                    if isinstance(msg_raw, dict):
                        return msg_raw
        return None
    except Exception:
        return None

def _resolve_config(event: Any) -> Dict[str, str]:
    """
    Resolve endpoint_url, station, output_queue_url.
    Preference: SNS message overrides → fallback to environment.
    """
    sns_cfg = _get_sns_message(event) or {}
    endpoint_url = (sns_cfg.get("endpoint_url") or ENV_ENDPOINT_URL).strip()
    station = (sns_cfg.get("station") or ENV_STATION).strip()
    output_queue_url = (sns_cfg.get("output_queue_url") or ENV_SQS_QUEUE_URL).strip()

    missing = [k for k, v in [
        ("endpoint_url", endpoint_url),
        ("station", station),
        ("output_queue_url", output_queue_url),
    ] if not v]

    if missing:
        raise RuntimeError(f"Missing required config values: {', '.join(missing)} "
                           f"(SNS overrides + env fallback both empty)")

    return {
        "endpoint_url": endpoint_url,
        "station": station,
        "output_queue_url": output_queue_url,
    }

# ---------- Lambda handler ----------
def lambda_handler(event, context):
    log.info(f"START event={json.dumps(event) if isinstance(event, (dict, list)) else str(event)}")

    # Resolve config (SNS overrides first, then env)
    cfg = _resolve_config(event)
    ENDPOINT_URL = cfg["endpoint_url"]
    STATION = cfg["station"]
    SQS_QUEUE_URL = cfg["output_queue_url"]
    SQS = _build_sqs(SQS_QUEUE_URL)

    # Poll up to ~90s
    end_by = time.monotonic() + 90.0
    safety_ms = 2000
    attempt = 0
    per_req_timeout = 3.0  # seconds

    while True:
        if time.monotonic() >= end_by:
            log.info("No data within 90s window; exiting without sending.")
            return {"ok": False, "reason": "no_data_90s"}
        if context.get_remaining_time_in_millis() <= safety_ms:
            log.warning("Near Lambda timeout; exiting without sending.")
            return {"ok": False, "reason": "near_timeout"}

        # Build URL with strong cache-busting nonce
        params = {
            "ids": STATION,
            "format": "json",
            "hours": "1",
            "_": f"{time.time_ns()}-{random.randint(1000, 9999)}",
        }
        url = _build_url(ENDPOINT_URL, params)
        headers = _headers(alt=bool(attempt % 2))

        t0 = time.monotonic()
        try:
            data = _http_get_json(url, headers, timeout=per_req_timeout)
            recs = _extract_records(data) if data is not None else []
            if recs:
                rec = _pick_record(recs)
                payload: Dict[str, Any] = {
                    "station": STATION,
                    "sentNs": str(time.time_ns()),
                }
                # Include obsEpoch if available
                try:
                    if "obsTime" in rec:
                        payload["obsEpoch"] = int(rec["obsTime"])
                except Exception:
                    pass
                # Include tempF if available, using half-down rounding
                try:
                    if rec.get("temp") is not None:
                        payload["tempF"] = _c_to_f_half_down_int(float(rec["temp"]))
                except Exception:
                    pass

                # Send once to SQS (Standard) on first usable record
                try:
                    r = SQS.send_message(
                        QueueUrl=SQS_QUEUE_URL,
                        MessageBody=json.dumps(payload, ensure_ascii=False),
                    )
                    mid = r.get("MessageId")
                    log.info(f"SENT message to SQS (MessageId={mid}) payload={json.dumps(payload)}")
                    return {"ok": True, "messageId": mid, "sent": payload}
                except (BotoCoreError, ClientError) as e:
                    log.error(f"SQS send failed: {e}")
                    # keep looping until window ends; next tick may succeed
            # else: empty or non-json → keep trying
        except (HTTPError, URLError) as e:
            # network/HTTP error; keep looping
            log.debug(f"HTTP error: {e}")

        # pace to ~1 req/sec
        attempt += 1
        dt = time.monotonic() - t0
        sleep_for = max(0.0, 1.0 - dt)
        if sleep_for > 0:
            time.sleep(sleep_for)