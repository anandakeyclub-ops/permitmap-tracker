"""Reel-only click attribution. Raw events are retained; no click is a conversion."""
from __future__ import annotations

import re
from collections import defaultdict

_REEL_PREFIX = "reel_v1_"
# PermitMap's current record-derived and earlier hashed creative tracking IDs.
_REEL_ID = re.compile(r"reel_v1_[a-z0-9]{1,64}_(?:record_)?[0-9a-f]{16}\Z")
# Conservative, case-insensitive automation indicators. Meta's real in-app
# browser (FBAN/FBAV) is deliberately not itself a preview indicator.
_AUTOMATED = re.compile(
    r"facebookexternalhit|facebot|meta-externalagent|meta-externalfetcher|"
    r"facebookcatalog|crawler|spider|linkpreview|linkexpander|"
    r"headless|phantomjs|slurp|(?:^|[^a-z])bot(?:[^a-z]|$)|"
    r"googlebot|bingbot|slackbot|twitterbot|discordbot|telegrambot|linkedinbot|curl/|wget/|python-requests|python-httpx|"
    r"okhttp/|go-http-client|postmanruntime|axios/|node-fetch",
    re.IGNORECASE,
)
_BROWSER = re.compile(r"(?:chrome|crios|safari|firefox|fxios|edg|opr)/[0-9]", re.IGNORECASE)


def is_reel_tracking_id(value: object) -> bool:
    """Exclude the entire reel namespace from legacy EMAIL stage/count totals."""
    return isinstance(value, str) and value.startswith(_REEL_PREFIX)


def classify_click(user_agent: object) -> str:
    """Return a mutually exclusive bucket; browser-like is NOT verified human."""
    if not isinstance(user_agent, str) or not user_agent.strip():
        return "unknown_agent_click_events"
    if _AUTOMATED.search(user_agent):
        return "automated_click_events"
    if user_agent.lower().startswith("mozilla/5.0") and _BROWSER.search(user_agent):
        return "candidate_browser_click_events"
    return "unknown_agent_click_events"


def _counts() -> dict[str, int]:
    return {
        "raw_click_events": 0,
        "automated_click_events": 0,
        "candidate_browser_click_events": 0,
        "unknown_agent_click_events": 0,
    }


def build_reel_attribution(rows: list[dict]) -> dict:
    """Aggregate exact public tracking IDs, not IPs, PII, unique people or leads."""
    totals = _counts()
    by_id = defaultdict(_counts)
    unattributed = _counts()
    for row in rows:
        tracking_id = row.get("tracking_id")
        if row.get("event") != "click" or not is_reel_tracking_id(tracking_id):
            continue
        bucket = classify_click(row.get("user_agent"))
        target = by_id[tracking_id] if _REEL_ID.fullmatch(tracking_id) else unattributed
        for counts in (totals, target):
            counts["raw_click_events"] += 1
            counts[bucket] += 1
    return {
        "schema_version": 1,
        "status": "available",
        **totals,
        "by_tracking_id": dict(sorted(by_id.items())),
        "unrecognized_tracking_id": unattributed,
        "attributable_candidate_browser_click_events": sum(
            counts["candidate_browser_click_events"] for counts in by_id.values()
        ),
        "qualification": "Browser-like requests are candidates only; qualified leads and conversions require independent evidence.",
    }
