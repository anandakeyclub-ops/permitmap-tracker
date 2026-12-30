import csv
import io

import app
import privacy
from reel_attribution import classify_click
from sendgrid_suppression import build_suppression_rows, email_hash

TEXT = "550 5.1.1 <person@example.com> rejected by 203.0.113.9 see https://x.test/?e=person%40example.com"
LEAKS = ("person", "example.com", "203.0.113", "%40")


def clean(value):
    return not any(leak in str(value) for leak in LEAKS)


def test_free_text_url_and_network_fields_are_dropped():
    row = privacy.sendgrid_row({
        "event": "bounce", "reason": TEXT, "response": TEXT, "status": TEXT,
        "url": "https://person@permitmap.org/u/person%40example.com?e=person@example.com#f",
        "tracking_id": "person@example.com", "ip": "203.0.113.9",
        "user_agent": "Mozilla/5.0 (X11) Chrome/126.0 person@example.com",
    })
    assert all(clean(v) for v in row.values())
    assert row["reason"] == "bounce 5.1.1"
    assert row["url"] == "https://permitmap.org"
    assert row["ip"] == ""


def test_classification_is_unchanged_and_idempotent():
    for ua in ("facebookexternalhit/1.1", "Mozilla/5.0 (compatible; Googlebot/2.1)",
               "Mozilla/5.0 (iPhone) Safari/604.1 [FBAN/FBIOS]", "curl/8.0",
               "Mozilla/5.0 (Windows NT 5.1) Chrome/49", "Mozilla/5.0 via GoogleImageProxy", "x", ""):
        small = privacy.user_agent(ua)
        assert classify_click(small) == classify_click(ua), ua
        assert privacy.user_agent(small) == small, ua


def test_suppression_identity_is_preserved_without_provider_text():
    event = {"event": "bounce", "status": "5.1.1", "email": "Person@Example.com", "reason": TEXT, "sg_event_id": "e1"}
    rows = list(csv.DictReader(io.StringIO(build_suppression_rows([event]))))
    assert rows[0]["email_hash"] == email_hash("person@example.com")
    assert rows[0]["reason"] == "bounce 5.1.1"


def test_pixel_stores_no_address_or_agent_detail(monkeypatch):
    monkeypatch.setattr(app, "_maybe_flush", lambda *a, **k: None)
    app._buffer.clear()
    app.app.test_client().get("/pixel/42_followup_bay_roofing", headers={
        "X-Forwarded-For": "203.0.113.9", "User-Agent": "Mozilla/5.0 person@example.com Chrome/126"})
    row = app._buffer.pop()
    assert all(clean(v) for v in row.values()) and row["contractor_id"] == "42"


def test_rejected_push_keeps_pending_rows(monkeypatch):
    app._buffer.clear()
    app._buffer.append({"event": "open"})
    monkeypatch.setattr(app, "_get_remote_csv", lambda *a: ("", "sha"))
    monkeypatch.setattr(app, "_push_csv", lambda *a: False)
    app._flush_buffer()
    assert app._buffer == [{"event": "open"}]
    app._buffer.clear()
