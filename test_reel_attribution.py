from __future__ import annotations
import csv
import io
import pytest
import app as A
from reel_attribution import build_reel_attribution, classify_click

REEL = "reel_v1_permitbreakdownreel_record_0ee627cfb5933d90"
OTHER = "reel_v1_maprevealreel_3f8ff2c9621ae5de"
BROWSER = "Mozilla/5.0 (iPhone) AppleWebKit/605.1.15 Version/17.0 Safari/604.1 [FBAN/FBIOS;FBAV/1]"
def row(tid=REEL, ua="", event="click"):
    return dict(timestamp="2026-12-30 04:08:23",event=event,tracking_id=tid,
                contractor_id="reel",send_type="v1",county="permitbreakdownreel",trade="record",
                ip="192.0.2.1", user_agent=ua)

@pytest.mark.parametrize("ua", [
    "facebookexternalhit/1.1", "FACEBOOKEXTERNALHIT/1.1", "Facebot",
    "Mozilla/5.0 Meta-ExternalAgent/1.1", "meta-externalfetcher/1.1",
    "Mozilla/5.0 Chrome/125.0 HeadlessChrome/125.0", "Googlebot/2.1",
    "curl/8.0", "python-requests/2.31", "Slackbot-LinkExpanding 1.0",
])
def test_known_automation_excluded(ua):
    assert classify_click(ua) == "automated_click_events"

@pytest.mark.parametrize("ua", [None, "", "unknown", "Mozilla/5.0", "FBAN"])
def test_unknown_not_human(ua):
    assert classify_click(ua) == "unknown_agent_click_events"

def test_browser_is_candidate_not_qualified():
    assert classify_click(BROWSER) == "candidate_browser_click_events"

def test_provider_preview_clicks_never_count_as_business_clicks():
    rows = [row(ua="facebookexternalhit/1.1") for _ in range(3)]
    stats = A._build_stats(rows)
    reel = stats["reel_attribution"]
    assert stats["total_clicks"] == 0
    assert stats["today_clicks"] == 0
    assert stats["by_send_type"] == {}
    assert stats["by_county"] == {} and stats["by_trade"] == {}
    assert stats["total_events"] == 3  # raw audit evidence retained
    assert reel["raw_click_events"] == reel["automated_click_events"] == 3
    assert reel["candidate_browser_click_events"] == 0
    assert reel["unknown_agent_click_events"] == 0
    assert reel["by_tracking_id"][REEL]["automated_click_events"] == 3

def test_per_creative_and_email_separation():
    rows = [row(ua=BROWSER), row(ua=""), row(OTHER, "facebookexternalhit/1.1"),
            row("reel_v1_bad_identifier", BROWSER), row("42_trial_palm_beach_roofing", BROWSER),
            row(REEL, BROWSER, event="open")]
    rows[4].update(send_type="trial", county="palm_beach", trade="roofing", contractor_id="42")
    stats = A._build_stats(rows)
    assert stats["total_clicks"] == 1
    assert stats["total_opens"] == 0
    assert stats["by_send_type"] == {"trial": {"opens": 0, "clicks": 1}}
    a = stats["reel_attribution"]
    assert a["raw_click_events"] == 4
    assert a["candidate_browser_click_events"] == 2
    assert a["attributable_candidate_browser_click_events"] == 1
    assert a["automated_click_events"] == a["unknown_agent_click_events"] == 1
    assert a["by_tracking_id"][REEL]["candidate_browser_click_events"] == 1
    assert a["unrecognized_tracking_id"]["candidate_browser_click_events"] == 1
    assert set(a["by_tracking_id"]) == {REEL, OTHER}
    assert "192.0.2.1" not in str(a) and BROWSER not in str(a)
    assert "qualified_leads" not in a and "conversions" not in a

def test_missing_ledger_is_unavailable_not_zero(monkeypatch):
    monkeypatch.setattr(A, "_flush_buffer", lambda: None)
    monkeypatch.setattr(A, "_get_remote_csv", lambda: (",".join(A.CSV_HEADERS)+"\n", ""))
    res = A.app.test_client().get("/stats_json")
    assert res.status_code == 503
    assert res.json["reel_attribution"] == {"status": "unavailable"}

def test_malformed_ledger_is_unavailable(monkeypatch):
    monkeypatch.setattr(A, "_flush_buffer", lambda: None)
    monkeypatch.setattr(A, "_get_remote_csv", lambda: ("timestamp,event,tracking_id\n2026,click,x\n", "sha"))
    res = A.app.test_client().get("/stats_json")
    assert res.status_code == 503

def test_persisted_ledger_empty_is_measured_zero(monkeypatch):
    monkeypatch.setattr(A, "_flush_buffer", lambda: None)
    monkeypatch.setattr(A, "_get_remote_csv", lambda: (",".join(A.CSV_HEADERS)+"\n", "sha"))
    res = A.app.test_client().get("/stats_json")
    assert res.status_code == 200
    assert res.json["reel_attribution"]["status"] == "available"
    assert res.json["reel_attribution"]["raw_click_events"] == 0

def test_real_route_shape_is_read_only_and_sanitized(monkeypatch):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=A.CSV_HEADERS)
    writer.writeheader()
    writer.writerow(row(ua="facebookexternalhit/1.1"))
    monkeypatch.setattr(A, "_flush_buffer", lambda: None)
    monkeypatch.setattr(A, "_get_remote_csv", lambda: (out.getvalue(), "sha"))
    monkeypatch.setattr(A, "_push_csv", lambda *args, **kwargs: pytest.fail("unexpected write"))
    res = A.app.test_client().get("/stats_json")
    assert res.status_code == 200
    assert res.json["reel_attribution"]["by_tracking_id"][REEL]["automated_click_events"] == 1
    assert res.json["total_clicks"] == 0
    assert "facebookexternalhit" not in res.get_data(as_text=True)
