"""Actual imported alias app, synthetic requests only; no I/O or background writers."""
import os
import subprocess
import sys
import pytest


def _run(code, **override):
    env = dict(os.environ)
    for k in ("GITHUB_TOKEN", "GITHUB_REPO", "GITHUB_BRANCH", "CUSTODY_PROBE_REPO",
              "TRACKER_CUSTODY_MODE", "TRACKER_PRIVATE_ONLY_ATTESTED",
              "TRACKER_ROLE", "SENDGRID_EVENT_WEBHOOK_PUBLIC_KEY"):
        env.pop(k, None)
    env.update(TRACKER_ROLE="compatibility_alias", **override)
    return subprocess.run([sys.executable, "-c", code], env=env, capture_output=True,
                          text=True, timeout=15)


def test_alias_routes_are_fixed_and_no_io():
    r = _run(r"""
import threading, requests
def forbidden(*args, **kwargs):
    raise AssertionError("alias attempted I/O or background thread")
threading.Thread.start = forbidden
requests.sessions.Session.request = forbidden
import app
c = app.app.test_client()
base = "https://permitmap-tracking.onrender.com"
for path in ("/", "/healthz", "/readinessz"):
    a = c.get(path)
    assert a.status_code == 200 and a.json["status"] == "alias_ready"
    assert a.json["custody_ready"] is False
    assert a.headers["Cache-Control"] == "no-store"
for path in ("/stats", "/stats_json"):
    a = c.get(path + "?ignored=1")
    assert a.status_code == 307 and a.headers["Location"] == base + path
    assert c.head(path).status_code == 307
url = "/click/synthetic?to=https%3A%2F%2Fpermitmap.org%2Ffree-trial%3Futm_content%3Dabc"
a = c.get(url, headers={"Host": "untrusted.invalid"})
assert a.status_code == 307 and a.headers["Location"] == base + url
assert a.headers["Cache-Control"] == "no-store"
a = c.get("/pixel/synthetic?cache=1")
assert a.status_code == 307 and a.headers["Location"] == base + "/pixel/synthetic?cache=1"
a = c.get("/click/https://untrusted.invalid/token?to=https%3A%2F%2Funtrusted.invalid")
assert a.status_code == 400 and "Location" not in a.headers # ambiguous nested URL is now rejected
for bad in ("/click/../flush", "/pixel/%2e%2e/flush", "/click/a/../../flush",
            "/click/a/%2E%2E/%2e%2e/flush", "/click/%252e%252e/flush",
            "/click/a%5c..%5cflush", "/pixel/a//b"):
    blocked = c.get(bad)
    assert blocked.status_code in {400, 404, 405} and "Location" not in blocked.headers, bad
assert c.head("/pixel/synthetic").status_code == 405
assert c.post("/click/synthetic").status_code != 200
assert c.get("/flush").status_code == 405
assert c.post("/api/webhooks/sendgrid/events", json=[{"event":"unsubscribe"}]).status_code == 503
assert c.get("/not-an-admitted-route").status_code == 404
assert app._buffer == [] and app._dual_batch is None
""")
    assert r.returncode == 0, r.stderr


@pytest.mark.parametrize("override", [
    {"GITHUB_TOKEN": "synthetic"},
    {"TRACKER_CUSTODY_MODE": "dual"},
    {"TRACKER_CUSTODY_MODE": "private"},
    {"CUSTODY_PROBE_REPO": "synthetic"},
])
def test_alias_refuses_writer_admission(override):
    r = _run("import app", **override)
    assert r.returncode != 0
    assert "compatibility alias must not have writer admission" in r.stderr
