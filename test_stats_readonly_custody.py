"""Actual imported Flask routes; no production requests or mutation."""
import pytest
import app as A
import custody


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.setattr(A, "CUSTODY_MODE", "legacy")
    monkeypatch.setattr(A, "GITHUB_TOKEN", "synthetic")
    monkeypatch.setattr(A, "_buffer", [])
    monkeypatch.setattr(A, "_dual_batch", None)
    monkeypatch.setattr(A._custody, "pending_tracking", None)
    monkeypatch.setattr(A, "_flush_buffer", lambda: pytest.fail("GET attempted a flush"))
    monkeypatch.setattr(A, "_custody_write", lambda *args: pytest.fail("GET attempted a write"))
    monkeypatch.setattr(A, "_push_csv", lambda *args: pytest.fail("GET attempted a push"))
    monkeypatch.setattr(A.requests, "get", lambda *args, **kwargs: pytest.fail("network"))
    monkeypatch.setattr(A.requests, "put", lambda *args, **kwargs: pytest.fail("network"))


def tracking(n=0):
    row = {"timestamp": "2026-12-30 12:00:00", "event": "click",
           "tracking_id": "synthetic_trial_county_trade", "contractor_id": "synthetic",
           "send_type": "trial", "county": "county", "trade": "trade",
           "ip": "", "user_agent": "Mozilla/5.0 Chrome/1"}
    return custody.serialize(custody.TRACK, [row] * n)


@pytest.mark.parametrize("endpoint", ["/stats", "/stats_json"])
def test_nonempty_prior_then_failure_never_zero(monkeypatch, endpoint):
    monkeypatch.setattr(A, "_get_remote_csv", lambda: (tracking(3), "sha"))
    client = A.app.test_client()
    success = client.get(endpoint)
    assert success.status_code == 200
    if endpoint.endswith("json"):
        assert success.json["total_clicks"] == 3
        assert success.json["source_status"]["status"] == "verified_persisted_snapshot"
    def failed():
        raise A.RemoteFetchError("unavailable")
    monkeypatch.setattr(A, "_get_remote_csv", failed)
    failure = client.get(endpoint)
    assert failure.status_code == 503 and failure.headers["Cache-Control"] == "no-store"
    if endpoint.endswith("json"):
        assert "total_clicks" not in failure.json and failure.json["source_status"]["status"] == "unavailable"
    else:
        assert b"Tracking data unavailable" in failure.data and b"Total Clicks" not in failure.data


@pytest.mark.parametrize("endpoint", ["/stats", "/stats_json"])
def test_valid_empty_not_unavailable(monkeypatch, endpoint):
    monkeypatch.setattr(A, "_get_remote_csv", lambda: (tracking(), "sha"))
    r = A.app.test_client().get(endpoint)
    assert r.status_code == 200
    if endpoint.endswith("json"):
        assert r.json["total_events"] == 0


@pytest.mark.parametrize("endpoint", ["/stats", "/stats_json"])
def test_pending_buffer_refuses_stale_stats(monkeypatch, endpoint):
    monkeypatch.setattr(A, "_buffer", [{"event": "click"}])
    monkeypatch.setattr(A, "_get_remote_csv", lambda: pytest.fail("pending before read"))
    assert A.app.test_client().get(endpoint).status_code == 503


def test_dual_get_no_reconcile_no_write(monkeypatch):
    monkeypatch.setattr(A, "CUSTODY_MODE", "dual")
    monkeypatch.setattr(A._custody, "reconcile", lambda *args: pytest.fail("GET reconciled"))
    csv = tracking(2)
    monkeypatch.setattr(A, "_custody_read", lambda repo, path: (csv, "synthetic"))
    client = A.app.test_client()
    assert client.get("/stats_json").json["total_events"] == 2
    assert client.get("/stats").status_code == 200
    monkeypatch.setattr(A, "_custody_read", lambda repo, path: (tracking(3 if repo == custody.PRIVATE else 2), "synthetic"))
    assert client.get("/stats_json").status_code == 503
    assert client.get("/stats").status_code == 503


def test_dual_pending_after_snapshot_is_not_fresh(monkeypatch):
    monkeypatch.setattr(A, "CUSTODY_MODE", "dual")
    def read(repo, path):
        A._buffer.append({"event": "click"})
        return tracking(2), "synthetic"
    monkeypatch.setattr(A, "_custody_read", read)
    assert A.app.test_client().get("/stats_json").status_code == 503


def test_dependency_readiness_vs_liveness(monkeypatch):
    client = A.app.test_client()
    monkeypatch.setattr(A, "GITHUB_TOKEN", "")
    assert client.get("/healthz").status_code == 200
    assert client.get("/readinessz").status_code == 503
    assert client.get("/").location.endswith("/healthz")
    monkeypatch.setattr(A, "CUSTODY_MODE", "dual")
    monkeypatch.setattr(A, "GITHUB_TOKEN", "synthetic")
    ledgers = {
        custody.TRACK: tracking(),
        custody.EVENT: custody.serialize(custody.EVENT, []),
        custody.SUPPRESSION: custody.serialize(custody.SUPPRESSION, [{
            "email_hash": "a"*64, "event": "unsubscribe", "reason": "unsubscribe",
            "sg_event_id": "synthetic", "updated_at": "2026-12-30T00:00:00Z",
        }]),
    }
    monkeypatch.setattr(A, "_custody_read", lambda repo, path: (ledgers[path], "synthetic"))
    assert client.get("/readinessz").status_code == 200
    ledgers[custody.SUPPRESSION] = custody.serialize(custody.SUPPRESSION, [])
    assert client.get("/readinessz").status_code == 503


def test_flush_does_not_acknowledge_pending_batch(monkeypatch):
    monkeypatch.setattr(A, "_flush_buffer", lambda: None)
    monkeypatch.setattr(A, "_buffer", [{"event": "click"}])
    r = A.app.test_client().get("/flush")
    assert r.status_code == 503 and r.json["status"] == "pending"
