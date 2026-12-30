from __future__ import annotations
import csv
import hashlib
import io
import os
import json
import re
from datetime import datetime, timezone

import privacy

SUPPRESSION_PATH = "sendgrid_suppressions.csv"
SUPPRESSION_HEADERS = ["email_hash", "reason", "event", "sg_event_id", "updated_at"]
HARD_EVENTS = {"bounce", "dropped", "spamreport", "unsubscribe", "group_unsubscribe"}
HARD_BOUNCE_TYPES = {"bounce", "blocked"}


def email_hash(email: str) -> str:
    return hashlib.sha256(str(email or "").strip().lower().encode("utf-8")).hexdigest()


def valid_email(value) -> bool:
    return bool(re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", str(value or "").strip()))


def hard_event(event: dict) -> bool:
    kind = str(event.get("event") or "")
    if kind not in HARD_EVENTS:
        return False
    if kind == "bounce":
        status = str(event.get("status") or "")
        bounce_type = str(event.get("type") or "").strip().lower()
        return status.startswith("5") or bounce_type in HARD_BOUNCE_TYPES
    return True


def stable_event_id(event: dict) -> str:
    original = str(event.get("sg_event_id") or "")
    if original and privacy.provider_id(original) == original and not privacy._IPV4.search(original):
        return original
    # Signed provider payload; stable across retries, no raw identity stored.
    digest = hashlib.sha256(json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()
    return "derived-" + digest


def build_suppression_rows(events: list[dict], existing_csv: str = "") -> str:
    existing = list(csv.DictReader(io.StringIO(existing_csv))) if existing_csv.strip() else []
    by_hash = {r.get("email_hash", ""): r for r in existing if r.get("email_hash")}
    for e in events:
        event = str(e.get("event") or "")
        email = str(e.get("email") or "").strip().lower()
        if not hard_event(e):
            continue
        if not valid_email(email):
            raise ValueError("invalid hard suppression identity")
        h = email_hash(email)
        # A suppression never expires due to replays or newer telemetry.
        if h in by_hash:
            continue
        reason = privacy.reason(e.get("reason") or event, event)
        by_hash[h] = {
            "email_hash": h,
            "reason": reason,
            "event": event,
            "sg_event_id": stable_event_id(e),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
    if existing_csv and len(by_hash) == len(existing):
        return existing_csv
    out = io.StringIO()
    w = csv.DictWriter(out, fieldnames=SUPPRESSION_HEADERS)
    w.writeheader()
    for row in sorted(by_hash.values(), key=lambda x: x["email_hash"]):
        w.writerow(row)
    return out.getvalue()
