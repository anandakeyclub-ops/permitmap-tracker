"""Minimize telemetry before it is stored. Allowlist-based: free text is never kept."""
from __future__ import annotations

import re
from urllib.parse import urlsplit

from reel_attribution import _AUTOMATED, _BROWSER

_EMAIL = re.compile(r"(@|%40|%2540)", re.IGNORECASE)
_IPV4 = re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")
_SMTP_CODE = re.compile(r"(?<![\d.])[245]\.\d{1,3}\.\d{1,3}(?![\d.])")
_STATUS = re.compile(r"[245]\.\d{1,3}\.\d{1,3}|\d{3}|bounce|blocked")
# Substrings downstream reports use to discount mail scanners and proxies.
_PROXY_MARKS = ("googleimageproxy", "yahoomailproxy", "bingpreview",
                "ms-office", "msoffice", "outlook", "apple mail")
_OLD_SCANNER = "mozilla/5.0 (windows nt 5.1"


def user_agent(value: object) -> str:
    """Reduce a browser string to the tokens click/open classification needs."""
    ua = str(value or "").strip()
    if not ua:
        return ""
    low = ua.lower()
    parts = []
    if _OLD_SCANNER in low:
        parts.append("Mozilla/5.0 (Windows NT 5.1)")
    elif low.startswith("mozilla/5.0"):
        parts.append("Mozilla/5.0")
    browser = _BROWSER.search(ua)
    if browser:
        parts.append(browser.group(0))
    automated = _AUTOMATED.search(ua)
    if automated:
        parts.append(automated.group(0).strip(" ();+"))
    parts += [m for m in _PROXY_MARKS if m in low and m not in " ".join(parts).lower()]
    return " ".join(parts) or "other"


def identifier(value: object) -> str:
    text = str(value or "")
    return "redacted" if _EMAIL.search(text) or _IPV4.search(text) else text


def reason(value: object, event: object) -> str:
    """Keep only the event name and SMTP status codes from provider text."""
    text = str(value or "")
    if not text:
        return ""
    codes = list(dict.fromkeys(_SMTP_CODE.findall(text)))[:2]
    return " ".join([identifier(event) or "event", *codes])


def status(value: object) -> str:
    text = str(value or "").strip()
    return text if _STATUS.fullmatch(text.lower()) else ""


def url(value: object) -> str:
    """Scheme, host and path only: no query, fragment or credentials."""
    try:
        parts = urlsplit(str(value or ""))
        if parts.scheme not in ("http", "https") or not parts.hostname:
            return ""
        base = f"{parts.scheme}://{parts.hostname}"
    except ValueError:
        return ""
    full = base + parts.path
    return base if _EMAIL.search(full) or _IPV4.search(parts.path) else full


def tracking_row(row: dict) -> dict:
    out = dict(row)
    for key in ("tracking_id", "contractor_id", "send_type", "county", "trade"):
        out[key] = identifier(out.get(key))
    out["ip"] = ""
    out["user_agent"] = user_agent(out.get("user_agent"))
    return out


def sendgrid_row(row: dict) -> dict:
    out = dict(row)
    for key in ("tracking_id", "send_type", "county", "trade"):
        out[key] = identifier(out.get(key))
    for key in ("reason", "response"):
        out[key] = reason(out.get(key), out.get("event"))
    out["status"] = status(out.get("status"))
    out["url"] = url(out.get("url"))
    out["ip"] = ""
    out["user_agent"] = user_agent(out.get("user_agent"))
    return out
