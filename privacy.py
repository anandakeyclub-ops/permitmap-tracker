"""Minimize telemetry before it is stored. Allowlist-based: free text is never kept."""
from __future__ import annotations

import re
from urllib.parse import urlsplit

from reel_attribution import _AUTOMATED, _BROWSER

_EMAIL = re.compile(r"(@|%40|%2540)", re.IGNORECASE)
_LABEL = re.compile(r"[A-Za-z0-9_\- &/]{0,160}")
_PROVIDER_ID = re.compile(r"[A-Za-z0-9_\-.=]{0,200}")
_EVENTS = {"processed", "delivered", "deferred", "bounce", "dropped", "spamreport",
           "unsubscribe", "group_unsubscribe", "group_resubscribe", "open", "click"}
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
    """Campaign labels only; anything else could be personal and is replaced."""
    text = str(value or "")
    return text if _LABEL.fullmatch(text) and not _IPV4.search(text) else "redacted"


def provider_id(value: object) -> str:
    """Provider message/event IDs, needed for de-duplication."""
    text = str(value or "")
    return text if _PROVIDER_ID.fullmatch(text) and not _IPV4.search(text) else "redacted"


def event_name(value: object) -> str:
    text = str(value or "")
    return text if text in _EVENTS else "other"


def reason(value: object, event: object) -> str:
    """Keep only the event name and SMTP status codes from provider text."""
    text = str(value or "")
    if not text:
        return ""
    codes = list(dict.fromkeys(_SMTP_CODE.findall(text)))[:2]
    return " ".join([event_name(event), *codes])


def status(value: object) -> str:
    text = str(value or "").strip()
    return text if _STATUS.fullmatch(text.lower()) else ""


def url(value: object) -> str:
    """Scheme and host only."""
    try:
        parts = urlsplit(str(value or ""))
        host = parts.hostname
    except ValueError:
        return ""
    if parts.scheme not in ("http", "https") or not host or _IPV4.search(host):
        return ""
    return f"{parts.scheme}://{identifier_host(host)}"


def identifier_host(host: str) -> str:
    return host if _PROVIDER_ID.fullmatch(host) else "redacted"


def tracking_row(row: dict) -> dict:
    out = dict(row)
    for key in ("tracking_id", "contractor_id", "send_type", "county", "trade"):
        out[key] = identifier(out.get(key))
    out["event"] = event_name(out.get("event"))
    out["ip"] = ""
    out["user_agent"] = user_agent(out.get("user_agent"))
    return out


def sendgrid_row(row: dict) -> dict:
    out = dict(row)
    for key in ("tracking_id", "send_type", "county", "trade"):
        out[key] = identifier(out.get(key))
    for key in ("sg_event_id", "sg_message_id"):
        if key in out:
            out[key] = provider_id(out.get(key))
    out["event"] = event_name(out.get("event"))
    for key in ("reason", "response"):
        out[key] = reason(out.get(key), out.get("event"))
    out["status"] = status(out.get("status"))
    out["url"] = url(out.get("url"))
    out["ip"] = ""
    out["user_agent"] = user_agent(out.get("user_agent"))
    return out
