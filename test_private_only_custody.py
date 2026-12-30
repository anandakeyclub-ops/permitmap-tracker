"""Synthetic private-only admission; no live calls, provider traffic or writes."""
import hashlib
import os
import subprocess
import sys
import pytest
import app as A
import custody as C


class Store:
    def __init__(self):
        self.data = {
            C.TRACK: C.serialize(C.TRACK, []),
            C.EVENT: C.serialize(C.EVENT, []),
            C.SUPPRESSION: C.serialize(C.SUPPRESSION, [{
                "email_hash": "a"*64, "event": "unsubscribe", "reason": "unsubscribe",
                "sg_event_id": "synthetic-prior", "updated_at": "2026-12-30T00:00:00Z",
            }]),
        }
        self.writes = []
        self.fail = False

    def read(self, repo, path):
        assert repo == C.PRIVATE
        if path not in self.data:
            raise C.CustodyError("missing")
        body = self.data[path]
        return body, hashlib.sha256(body.encode()).hexdigest()

    def write(self, repo, path, body, expected):
        assert repo == C.PRIVATE
        assert self.read(repo, path)[1] == expected
        self.writes.append(path)
        if self.fail:
            raise C.CustodyError("unconfirmed")
        self.data[path] = body
        return self.read(repo, path)[1]


@pytest.fixture
def private(monkeypatch):
    store = Store()
    monkeypatch.setattr(A, "CUSTODY_MODE", "private")
    monkeypatch.setattr(A, "GITHUB_REPO", C.PRIVATE)
    monkeypatch.setattr(A, "GITHUB_TOKEN", "synthetic")
    monkeypatch.setattr(A, "_custody", C.PrivateLedger(store.read, store.write))
    monkeypatch.setattr(A, "_custody_read", store.read)
    monkeypatch.setattr(A, "_buffer", [])
    monkeypatch.setattr(A, "_dual_batch", None)
    monkeypatch.setattr(A.requests, "get", lambda *a, **kw: pytest.fail("network"))
    monkeypatch.setattr(A.requests, "put", lambda *a, **kw: pytest.fail("network"))
    monkeypatch.setattr(A, "_verify_sendgrid_signature", lambda payload: True)
    return store


def test_private_stats_and_readiness_no_public_io(private):
    client = A.app.test_client()
    assert client.get("/readinessz").status_code == 200
    assert client.get("/stats_json").json["total_events"] == 0
    assert private.writes == []
    del private.data[C.TRACK]
    assert client.get("/stats").status_code == 503
    assert client.get("/readinessz").status_code == 503


def test_private_real_route_suppression_before_events_replay(private):
    client = A.app.test_client()
    events = [{"event": "unsubscribe", "email": "synthetic@example.invalid",
               "sg_event_id": "synthetic-new", "timestamp": 1792999999}]
    assert client.post("/api/webhooks/sendgrid/events", json=events).status_code == 200
    assert private.writes == [C.SUPPRESSION, C.EVENT]
    assert len(C.rows(C.SUPPRESSION, private.data[C.SUPPRESSION])) == 2
    assert len(C.rows(C.EVENT, private.data[C.EVENT])) == 1
    assert client.post("/api/webhooks/sendgrid/events", json=events).status_code == 200
    assert private.writes == [C.SUPPRESSION, C.EVENT]


def test_private_tracking_failure_preserves_batch_until_retry(private):
    A._buffer.append({"timestamp": "2026-12-30 13:00:00", "event": "click",
                      "tracking_id": "synthetic"})
    private.fail = True
    A._flush_buffer()
    assert A._dual_batch is not None
    assert A.app.test_client().get("/stats_json").status_code == 503
    private.fail = False
    A._flush_buffer()
    assert A._dual_batch is None
    assert len(C.rows(C.TRACK, private.data[C.TRACK])) == 1
    assert A.app.test_client().get("/stats_json").json["total_events"] == 1


def test_private_cas_refuses_suppression_removal(private):
    prior, sha = private.read(C.PRIVATE, C.SUPPRESSION)
    with pytest.raises(C.CustodyError):
        A._custody.persist(C.SUPPRESSION, C.serialize(C.SUPPRESSION, []), sha)
    assert private.writes == []
    assert private.data[C.SUPPRESSION] == prior


def test_http_adapters_refuse_public_before_io(monkeypatch):
    monkeypatch.setattr(A, "CUSTODY_MODE", "private")
    monkeypatch.setattr(A.requests, "get", lambda *a, **kw: pytest.fail("public read"))
    monkeypatch.setattr(A.requests, "put", lambda *a, **kw: pytest.fail("public write"))
    with pytest.raises(C.CustodyError):
        A._custody_read(C.PUBLIC, C.TRACK)
    with pytest.raises(C.CustodyError):
        A._custody_write(C.PUBLIC, C.TRACK, "payload", "sha")


@pytest.mark.parametrize("repo,attested", [(C.PUBLIC, "1"), (C.PRIVATE, "0")])
def test_import_refuses_unadmitted_private_mode(repo, attested):
    env = dict(os.environ, TRACKER_CUSTODY_MODE="private", GITHUB_REPO=repo,
               GITHUB_BRANCH="main", GITHUB_TOKEN="synthetic",
               TRACKER_PRIVATE_ONLY_ATTESTED=attested, CUSTODY_PROBE_REPO="")
    result = subprocess.run([sys.executable, "-c", "import app"], env=env,
                            capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert "private custody requires explicit attestation" in result.stderr


def test_private_webhook_failed_suppression_never_acknowledges_or_writes_event(private):
    client = A.app.test_client()
    events = [{"event": "unsubscribe", "email": "synthetic-retry@example.invalid",
               "sg_event_id": "synthetic-suppression-retry", "timestamp": 1792999999}]
    original = dict(private.data)
    private.fail = True
    assert client.post("/api/webhooks/sendgrid/events", json=events).status_code == 500
    assert private.writes == [C.SUPPRESSION]
    assert private.data == original
    private.fail = False
    assert client.post("/api/webhooks/sendgrid/events", json=events).status_code == 200
    assert private.writes == [C.SUPPRESSION, C.SUPPRESSION, C.EVENT]
    assert len(C.rows(C.SUPPRESSION, private.data[C.SUPPRESSION])) == 2
    assert len(C.rows(C.EVENT, private.data[C.EVENT])) == 1


def test_private_webhook_invalid_signature_is_zero_io(private, monkeypatch):
    monkeypatch.setattr(A, "_verify_sendgrid_signature", lambda payload: False)
    monkeypatch.setattr(A._custody, "read", lambda *a, **kw: pytest.fail("unauthenticated read"))
    response = A.app.test_client().post("/api/webhooks/sendgrid/events", json=[
        {"event": "unsubscribe", "email": "synthetic@example.invalid"}])
    assert response.status_code == 401
    assert private.writes == []
