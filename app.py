"""
permitmap-tracker app.py
------------------------
Flask app for email open/click tracking.
Deploy to Render at permitmap-tracking.onrender.com

Persists tracking.csv to GitHub so data survives Render redeploys.

Required env vars on Render:
  GITHUB_TOKEN     — personal access token with repo write access
  GITHUB_REPO      — e.g. anandakeyclub-ops/permitmap-tracker
  GITHUB_BRANCH    — e.g. main
  STRIPE_URL       — default Stripe checkout URL for clicks

Endpoints:
  GET /pixel/<tracking_id>   — 1x1 GIF, logs open
  GET /click/<tracking_id>   — redirect to Stripe, logs click
  GET /stats                 — HTML dashboard
  GET /stats_json            — JSON stats for daily summary script
  GET /healthz               — health check
"""
from __future__ import annotations

import base64
import csv
import io
import json
import os
import threading
import hashlib
import time
from collections import defaultdict
from html import escape
from datetime import date, datetime
from pathlib import Path

from urllib.parse import urlparse

import requests
from flask import Flask, Response, jsonify, redirect, request
import privacy
import readiness
import custody
from reel_attribution import build_reel_attribution, is_reel_tracking_id

app = Flask(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
STRIPE_URL    = os.environ.get("STRIPE_URL", "https://buy.stripe.com/14AeVddOnbPx1g23VIdUY04")

# ── Destination allowlist (open-redirect protection) ───────────────────────────
# /click may carry a validated ?to=<url> so a tracked link lands the contractor at
# the SAME place the email intended (site visit vs. signup vs. checkout) instead of a
# single hardcoded Stripe URL. Only these exact hosts are permitted; anything else
# (arbitrary domains, javascript:/data:, protocol-relative //evil, userinfo/host
# tricks, malformed URLs) falls back to SAFE_DEFAULT. Exact host match — never suffix.
ALLOWED_HOSTS = {
    "permitmap.org", "www.permitmap.org", "app.permitmap.org",
    "buy.stripe.com", "checkout.stripe.com",
}
STRIPE_HOSTS = {"buy.stripe.com", "checkout.stripe.com"}
SAFE_DEFAULT = "https://permitmap.org"


def _validate_destination(raw: str) -> str | None:
    """Return the destination unchanged iff it is an https URL on ALLOWED_HOSTS.

    Rejects (returns None): non-https schemes (javascript:, data:, http, the empty
    scheme of protocol-relative //host), hosts not exactly on the allowlist, and any
    value carrying whitespace/control chars (header-injection / parser tricks).
    """
    if not raw:
        return None
    if any(c in raw for c in "\r\n\t \x00"):
        return None
    try:
        p = urlparse(raw)
    except (ValueError, TypeError):
        return None
    if p.scheme != "https":                 # blocks http, javascript:, data:, //protocol-relative
        return None
    host = (p.hostname or "").lower()        # .hostname strips userinfo@ and :port → real host only
    if host not in ALLOWED_HOSTS:            # exact match: "permitmap.org.evil.com" / "@evil.com" rejected
        return None
    return raw
GITHUB_TOKEN  = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPO   = os.environ.get("GITHUB_REPO", "anandakeyclub-ops/permitmap-tracker")
GITHUB_BRANCH = os.environ.get("GITHUB_BRANCH", "main")
GITHUB_PATH   = "tracking.csv"
CUSTODY_MODE = os.environ.get("TRACKER_CUSTODY_MODE", "legacy")
TRACKER_ROLE = os.environ.get("TRACKER_ROLE", "writer")
if TRACKER_ROLE not in {"writer", "compatibility_alias"}:
    raise RuntimeError("invalid tracker service role")
if TRACKER_ROLE == "compatibility_alias":
    # A legacy public hostname may route safe GETs, but must never become a
    # second credential-bearing writer or claim custody readiness.
    if GITHUB_TOKEN or CUSTODY_MODE != "legacy" or os.environ.get("CUSTODY_PROBE_REPO"):
        raise RuntimeError("compatibility alias must not have writer admission")
    from compatibility_alias import handle_alias_request
    app.before_request(handle_alias_request)
if CUSTODY_MODE not in {"legacy", "dual", "private"}:
    raise RuntimeError("invalid tracker custody mode")
if CUSTODY_MODE == "dual" and (GITHUB_REPO != custody.PUBLIC or GITHUB_BRANCH != "main" or not GITHUB_TOKEN):
    raise RuntimeError("dual custody requires admitted repositories, main, and credential")
if CUSTODY_MODE == "private" and (
    GITHUB_REPO != custody.PRIVATE or GITHUB_BRANCH != "main" or not GITHUB_TOKEN
    or os.environ.get("TRACKER_PRIVATE_ONLY_ATTESTED") != "1"
):
    raise RuntimeError("private custody requires explicit attestation, private repository, main, and credential")

CSV_HEADERS = ["timestamp", "event", "tracking_id", "contractor_id",
               "send_type", "county", "trade", "ip", "user_agent"]

PIXEL_GIF = (
    b"GIF89a\x01\x00\x01\x00\x80\x00\x00\xff\xff\xff\x00\x00\x00"
    b"!\xf9\x04\x00\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01"
    b"\x00\x00\x02\x02D\x01\x00;"
)

# In-memory buffer — flushed to GitHub every N writes or every M seconds
_buffer: list[dict] = []
_buffer_lock = threading.Lock()
_last_flush  = time.time()
FLUSH_EVERY_N = 5    # flush after this many events
FLUSH_EVERY_S = 120  # flush every 2 minutes regardless


# ── GitHub persistence ────────────────────────────────────────────────────────

def _github_headers() -> dict:
    return {
        "Authorization": f"token {GITHUB_TOKEN}",
        "Accept": "application/vnd.github.v3+json",
    }


class RemoteFetchError(RuntimeError):
    """Raised when the stored CSV cannot be read completely.

    Writers must never treat this as "file is empty": doing so replaced the whole
    SendGrid event ledger with a header plus a few rows once the file passed the
    1 MiB limit of the GitHub contents API (which returns empty content for larger
    files while still returning a valid sha).
    """


def _get_remote_csv(path: str | None = None) -> tuple[str, str]:
    """Fetch current CSV from GitHub. Returns (content_str, sha).

    A missing ledger (404) is refused: a token without access also returns 404,
    and writing a fresh file would erase history. Any other failure, or any
    response whose body does not match the size GitHub reports, raises
    RemoteFetchError so callers abort instead of overwriting history.
    """
    if CUSTODY_MODE in {"dual", "private"}:
        return _custody.reconcile(path or GITHUB_PATH)
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{path or GITHUB_PATH}"
    try:
        r = requests.get(url, headers=_github_headers(),
                         params={"ref": GITHUB_BRANCH}, timeout=10)
    except Exception as e:
        raise RemoteFetchError(f"GitHub fetch error: {e}") from e
    if r.status_code == 404:
        raise RemoteFetchError("ledger missing or not accessible")
    if r.status_code != 200:
        raise RemoteFetchError(f"GitHub fetch status {r.status_code}")
    data = r.json()
    sha = data.get("sha", "")
    size = int(data.get("size") or 0)
    raw = base64.b64decode(data.get("content") or "")
    if size and len(raw) != size:
        # Contents API omits the body for files over 1 MiB; fetch the raw bytes.
        try:
            r2 = requests.get(url, headers={**_github_headers(),
                              "Accept": "application/vnd.github.raw+json"},
                              params={"ref": GITHUB_BRANCH}, timeout=30)
        except Exception as e:
            raise RemoteFetchError(f"GitHub raw fetch error: {e}") from e
        if r2.status_code != 200:
            raise RemoteFetchError(f"GitHub raw fetch status {r2.status_code}")
        raw = r2.content
        if len(raw) != size:
            raise RemoteFetchError(
                f"GitHub body {len(raw)} bytes != reported size {size}")
    return raw.decode("utf-8"), sha


def _push_csv(content: str, sha: str, path: str | None = None) -> bool:
    """Push updated tracking.csv to GitHub."""
    if CUSTODY_MODE in {"dual", "private"}:
        _custody.persist(path or GITHUB_PATH, content, sha)
        return True
    if not GITHUB_TOKEN:
        print("[tracker] No GITHUB_TOKEN — skipping push")
        return False
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{path or GITHUB_PATH}"
    payload = {
        "message": f"tracking update {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}",
        "content": base64.b64encode(content.encode("utf-8")).decode("utf-8"),
        "branch":  GITHUB_BRANCH,
    }
    if sha:
        payload["sha"] = sha
    try:
        r = requests.put(url, headers=_github_headers(),
                         json=payload, timeout=15)
        if r.status_code in (200, 201):
            return True
        print(f"[tracker] GitHub push failed: {r.status_code} {r.text[:200]}")
    except Exception as e:
        print(f"[tracker] GitHub push error: {e}")
    return False



def _custody_read(repo, path):
    if CUSTODY_MODE == "private" and repo != custody.PRIVATE:
        raise custody.CustodyError("private custody disallows public read")
    if repo not in {custody.PRIVATE, custody.PUBLIC} or path not in custody.FIELDS:
        raise custody.CustodyError("unadmitted custody location")
    url = f"https://api.github.com/repos/{repo}/contents/{path}"
    r = requests.get(url, headers=_github_headers(), params={"ref": "main"},
                     timeout=15, allow_redirects=False)
    if r.status_code != 200:
        raise custody.CustodyError("custody metadata unavailable")
    meta = r.json()
    size, sha = meta.get("size"), meta.get("sha")
    if meta.get("type") != "file" or meta.get("path") != path or type(size) is not int or not 0 < size <= 32*1024*1024:
        raise custody.CustodyError("custody metadata invalid")
    raw = base64.b64decode(meta.get("content") or "")
    if len(raw) != size:
        r = requests.get(url, headers={**_github_headers(), "Accept": "application/vnd.github.raw+json"},
                         params={"ref": "main"}, timeout=30, allow_redirects=False)
        if r.status_code != 200:
            raise custody.CustodyError("custody raw read unavailable")
        raw = r.content
    digest = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
    if len(raw) != size or digest != sha:
        raise custody.CustodyError("custody identity mismatch")
    return raw.decode("utf-8"), sha


def _custody_write(repo, path, content, expected):
    if CUSTODY_MODE == "private" and repo != custody.PRIVATE:
        raise custody.CustodyError("private custody disallows public write")
    if repo not in {custody.PRIVATE, custody.PUBLIC} or path not in custody.FIELDS or not expected:
        raise custody.CustodyError("unadmitted custody update")
    url = f"https://api.github.com/repos/{repo}/contents/{path}"
    payload = {"message": "Update minimized custody ledger", "branch": "main", "sha": expected,
               "content": base64.b64encode(content.encode("utf-8")).decode()}
    # Even a timeout may have committed. Only exact readback admits success.
    try:
        requests.put(url, headers=_github_headers(), json=payload, timeout=30, allow_redirects=False)
    except requests.RequestException:
        pass
    stored, sha = _custody_read(repo, path)
    if stored != content:
        raise custody.CustodyError("custody write unconfirmed")
    return sha


_custody = (custody.PrivateLedger if CUSTODY_MODE == "private" else custody.DualLedger)(_custody_read, _custody_write)
_dual_flush_lock = threading.Lock()
_legacy_flush_lock = threading.Lock()
_dual_batch = None


def _dual_flush():
    global _dual_batch, _last_flush
    if not _dual_flush_lock.acquire(blocking=False):
        return
    try:
        if _dual_batch is None:
            with _buffer_lock:
                if _buffer:
                    _dual_batch = list(_buffer)
                    _buffer.clear()
        if _dual_batch is not None:
            _custody.append_tracking(_dual_batch)
            _dual_batch = None
        else:
            _custody.reconcile(custody.TRACK)
    except Exception as exc:
        print(f"[custody] reconciliation deferred: {type(exc).__name__}", flush=True)
    finally:
        _last_flush = time.time()
        _dual_flush_lock.release()


def _flush_buffer():
    """Serialize legacy flushes; dual mode already has a transaction lock."""
    if CUSTODY_MODE in {"dual", "private"}:
        return _dual_flush()
    if not _legacy_flush_lock.acquire(blocking=False):
        return
    try:
        return _legacy_flush_buffer()
    finally:
        _legacy_flush_lock.release()


def _legacy_flush_buffer():
    """Append buffered rows to GitHub CSV."""
    global _last_flush
    with _buffer_lock:
        if not _buffer:
            _last_flush = time.time()
            return
        rows_to_write = list(_buffer)
        _buffer.clear()

    try:
        remote_csv, sha = _get_remote_csv()
        out = io.StringIO()
        # Preserve existing content, strip trailing newline
        existing = remote_csv.rstrip("\n")
        # If file only has headers or is empty, start fresh
        if not existing or existing == ",".join(CSV_HEADERS):
            out.write(",".join(CSV_HEADERS) + "\n")
        else:
            out.write(existing + "\n")
        writer = csv.DictWriter(out, fieldnames=CSV_HEADERS, extrasaction="ignore")
        for row in rows_to_write:
            writer.writerow(row)
        if not _push_csv(out.getvalue(), sha):
            raise RuntimeError("tracking persistence failed")
    except Exception as e:
        print(f"[tracker] Flush error: {e}")
        # Put rows back in buffer so they're not lost
        with _buffer_lock:
            _buffer.extend(rows_to_write)

    _last_flush = time.time()


def _maybe_flush(force: bool = False):
    with _buffer_lock:
        n = len(_buffer)
    elapsed = time.time() - _last_flush
    if force or n >= FLUSH_EVERY_N or elapsed >= FLUSH_EVERY_S:
        t = threading.Thread(target=_flush_buffer, daemon=True)
        t.start()


# ── Logging ───────────────────────────────────────────────────────────────────

def _parse_tracking_id(tracking_id: str) -> dict:
    """
    tracking_id format: {contractor_id}_{send_type}_{county}_{trade}
    e.g. 42_followup_1_palm_beach_roofing
    """
    parts = tracking_id.split("_", 3)
    return {
        "contractor_id": parts[0] if len(parts) > 0 else "",
        "send_type":     parts[1] if len(parts) > 1 else "",
        "county":        parts[2] if len(parts) > 2 else "",
        "trade":         parts[3] if len(parts) > 3 else "",
    }


def _log_event(tracking_id: str, event: str):
    parsed = _parse_tracking_id(tracking_id)
    row = {
        "timestamp":     datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "event":         event,
        "tracking_id":   tracking_id,
        "contractor_id": parsed["contractor_id"],
        "send_type":     parsed["send_type"],
        "county":        parsed["county"],
        "trade":         parsed["trade"],
        "ip":            request.headers.get("X-Forwarded-For", request.remote_addr or ""),
        "user_agent":    request.headers.get("User-Agent", ""),
    }
    row = privacy.tracking_row(row)
    with _buffer_lock:
        _buffer.append(row)
    _maybe_flush()


# ── Stats ─────────────────────────────────────────────────────────────────────

def _read_snapshot(path):
    """Read a validated ledger without reconciling, flushing or writing."""
    if CUSTODY_MODE == "private":
        private, ps = _custody_read(custody.PRIVATE, path)
        if not ps:
            raise RemoteFetchError("private ledger identity unavailable")
        custody.rows(path, private)
        return private, ps
    if CUSTODY_MODE == "dual":
        private, ps = _custody_read(custody.PRIVATE, path)
        public, qs = _custody_read(custody.PUBLIC, path)
        pnew, qnew = custody.targets(path, private, public)
        if not ps or not qs or pnew != private or qnew != public:
            raise RemoteFetchError("custody reconciliation pending")
        return private, ps
    if path == GITHUB_PATH:
        return _get_remote_csv()
    return _get_remote_csv(path)


def _pending_tracking():
    with _buffer_lock:
        return bool(_buffer or _dual_batch is not None or _custody.pending_tracking is not None)


def _load_all_rows(*, strict: bool = True) -> list[dict]:
    """Read a persisted snapshot only; never return zeros on failure or pending writes."""
    lock = _dual_flush_lock if CUSTODY_MODE in {"dual", "private"} else _legacy_flush_lock
    if not lock.acquire(blocking=False):
        raise RemoteFetchError("tracking flush in progress")
    try:
        if _pending_tracking():
            raise RemoteFetchError("tracking persistence pending")
        content, sha = _read_snapshot(GITHUB_PATH)
        reader = csv.DictReader(io.StringIO(content), strict=True)
        if not sha or reader.fieldnames != CSV_HEADERS:
            raise RemoteFetchError("tracking ledger missing or schema mismatch")
        rows = list(reader)
        if any(None in row or any(value is None for value in row.values()) for row in rows):
            raise RemoteFetchError("tracking ledger contains malformed rows")
        if _pending_tracking():
            raise RemoteFetchError("tracking persistence pending")
        return rows
    except (RemoteFetchError, custody.CustodyError, requests.RequestException, csv.Error, UnicodeError, ValueError) as exc:
        print(f"[tracker] stats fetch unavailable: {type(exc).__name__}", flush=True)
        raise RemoteFetchError("tracking ledger unavailable") from exc
    finally:
        lock.release()


def _stats_unavailable():
    return {"Cache-Control": "no-store", "Retry-After": "60"}


def _snapshot_stats(rows):
    result = _build_stats(rows)
    result["source_status"] = {
        "status": "verified_persisted_snapshot",
        "custody_mode": CUSTODY_MODE,
        "read_at": datetime.utcnow().isoformat() + "Z",
    }
    return result


def _build_stats(rows: list[dict]) -> dict:
    today_str = date.today().isoformat()
    by_send_type = defaultdict(lambda: {"opens": 0, "clicks": 0})
    by_county    = defaultdict(lambda: {"opens": 0, "clicks": 0})
    by_trade     = defaultdict(lambda: {"opens": 0, "clicks": 0})
    opens_today = clicks_today = total_opens = total_clicks = 0

    for row in rows:
        # Reels have an independent attribution schema. Mixing them into email
        # stage/county/trade stats produces false stages and crawler-driven clicks.
        if is_reel_tracking_id(row.get("tracking_id")):
            continue
        evt  = row.get("event", "")
        st   = row.get("send_type", "unknown") or "unknown"
        co   = row.get("county", "") or ""
        tr   = row.get("trade", "") or ""
        ts   = row.get("timestamp", "")
        is_today = ts.startswith(today_str)

        if evt == "open":
            total_opens += 1
            by_send_type[st]["opens"] += 1
            by_county[co]["opens"]    += 1
            by_trade[tr]["opens"]     += 1
            if is_today:
                opens_today += 1
        elif evt == "click":
            total_clicks += 1
            by_send_type[st]["clicks"] += 1
            by_county[co]["clicks"]    += 1
            by_trade[tr]["clicks"]     += 1
            if is_today:
                clicks_today += 1

    return {
        "today_opens":   opens_today,
        "today_clicks":  clicks_today,
        "total_opens":   total_opens,
        "total_clicks":  total_clicks,
        "total_events":  len(rows),
        "by_send_type":  dict(by_send_type),
        "by_county":     dict(by_county),
        "by_trade":      dict(by_trade),
        "reel_attribution": build_reel_attribution(rows),
    }


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/pixel/<path:tracking_id>")
def pixel(tracking_id: str):
    _log_event(tracking_id, "open")
    return Response(
        PIXEL_GIF,
        mimetype="image/gif",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate", "Pragma": "no-cache"},
    )


@app.route("/click/<path:tracking_id>")
def click(tracking_id: str):
    _log_event(tracking_id, "click")
    # Force flush so click is persisted immediately
    _flush_buffer()

    # Destination-aware redirect: if the email supplied ?to=<url>, land the contractor
    # at that (allowlisted) destination so tracked links preserve the intended endpoint.
    to = request.args.get("to", "")
    if to:
        dest = _validate_destination(to)
        if dest is None:
            # Invalid/blocked destination — never an open redirect; controlled safe fallback.
            return redirect(SAFE_DEFAULT)
        host = (urlparse(dest).hostname or "").lower()
        if host in STRIPE_HOSTS:
            # Preserve Stripe attribution exactly as the no-`to` path does.
            sep = "&" if "?" in dest else "?"
            return redirect(f"{dest}{sep}client_reference_id={tracking_id}")
        # permitmap.org / app.permitmap.org: redirect as-is — existing query params
        # (county/source/plan/UTM) preserved verbatim; app-side stamps its own attribution.
        return redirect(dest)

    # No `to` (legacy tracked link): preserve prior behavior — Stripe default + attribution.
    sep = "&" if "?" in STRIPE_URL else "?"
    return redirect(f"{STRIPE_URL}{sep}client_reference_id={tracking_id}")


@app.route("/stats_json")
def stats_json():
    try:
        rows = _load_all_rows(strict=True)
    except RemoteFetchError:
        return jsonify({"source_status": {"status": "unavailable"}, "reel_attribution": {"status": "unavailable"}, "error": "tracking ledger unavailable"}), 503, _stats_unavailable()
    return jsonify(_snapshot_stats(rows)), 200, {"Cache-Control": "no-store"}


@app.route("/stats")
def stats():
    try:
        rows = _load_all_rows(strict=True)
    except RemoteFetchError:
        return Response("<!doctype html><title>PermitMap Tracker unavailable</title><h1>Tracking data unavailable</h1><p>The verified ledger cannot be read or persistence is pending. Retry later; no counts are available.</p>", status=503, mimetype="text/html", headers=_stats_unavailable())
    data = _snapshot_stats(rows)
    today = date.today().strftime("%B %d, %Y")

    stage_rows = ""
    for stage, counts in sorted(data["by_send_type"].items()):
        total = counts["opens"] + counts["clicks"]
        if total:
            stage_rows += (
                f"<tr><td>{escape(stage)}</td>"
                f"<td style='text-align:right'>{counts['opens']}</td>"
                f"<td style='text-align:right'>{counts['clicks']}</td></tr>"
            )

    county_rows = ""
    for county, counts in sorted(data["by_county"].items(), key=lambda x: -x[1]["opens"]):
        if counts["opens"] or counts["clicks"]:
            county_rows += (
                f"<tr><td>{escape(county.replace('_',' ').title())}</td>"
                f"<td style='text-align:right'>{counts['opens']}</td>"
                f"<td style='text-align:right'>{counts['clicks']}</td></tr>"
            )

    html = f"""<!DOCTYPE html>
<html><head><title>PermitMap Tracker</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
  body{{font-family:Arial,sans-serif;max-width:720px;margin:32px auto;padding:0 20px;background:#f3f4f6;}}
  h1{{color:#1e3a5f;margin-bottom:4px;}}
  .sub{{color:#6b7280;font-size:13px;margin-bottom:24px;}}
  .cards{{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:24px;}}
  .card{{background:#fff;border-radius:8px;padding:16px;border-left:4px solid #2563eb;box-shadow:0 1px 3px rgba(0,0,0,.07);}}
  .card.green{{border-color:#059669;}}
  .card.purple{{border-color:#7c3aed;}}
  .card.amber{{border-color:#d97706;}}
  .num{{font-size:28px;font-weight:700;color:#111;}}
  .lbl{{font-size:11px;color:#6b7280;text-transform:uppercase;letter-spacing:.05em;margin-top:4px;}}
  table{{width:100%;border-collapse:collapse;background:#fff;border-radius:8px;overflow:hidden;
         box-shadow:0 1px 3px rgba(0,0,0,.07);margin-bottom:20px;}}
  th{{background:#f9fafb;padding:8px 12px;text-align:left;font-size:11px;color:#6b7280;
      border-bottom:1px solid #e5e7eb;font-weight:600;text-transform:uppercase;letter-spacing:.05em;}}
  td{{padding:8px 12px;border-bottom:1px solid #f3f4f6;font-size:13px;}}
  h2{{font-size:13px;font-weight:700;text-transform:uppercase;letter-spacing:.05em;
      color:#374151;margin:20px 0 8px;}}
  a{{color:#2563eb;font-size:12px;}}
</style></head>
<body>
<h1>PermitMap Tracker</h1>
<div class="sub">Verified persisted snapshot — {today} &nbsp;·&nbsp; <a href="/stats_json">JSON API</a></div>

<div class="cards">
  <div class="card"><div class="num">{data['today_opens']}</div><div class="lbl">Opens Today</div></div>
  <div class="card green"><div class="num">{data['today_clicks']}</div><div class="lbl">Clicks Today</div></div>
  <div class="card purple"><div class="num">{data['total_opens']}</div><div class="lbl">Total Opens</div></div>
  <div class="card amber"><div class="num">{data['total_clicks']}</div><div class="lbl">Total Clicks</div></div>
</div>

<h2>By Stage</h2>
<table>
  <tr><th>Stage</th><th style="text-align:right">Opens</th><th style="text-align:right">Clicks</th></tr>
  {stage_rows or "<tr><td colspan='3' style='color:#9ca3af'>No data yet</td></tr>"}
</table>

<h2>By County</h2>
<table>
  <tr><th>County</th><th style="text-align:right">Opens</th><th style="text-align:right">Clicks</th></tr>
  {county_rows or "<tr><td colspan='3' style='color:#9ca3af'>No data yet</td></tr>"}
</table>

<p style="color:#9ca3af;font-size:11px;margin-top:24px;">
  Buffer: {len(_buffer)} unsaved events &nbsp;·&nbsp;
  Repo: {GITHUB_REPO}
</p>
</body></html>"""
    return Response(html, mimetype="text/html", headers={"Cache-Control": "no-store"})


@app.route("/flush")
def flush():
    """Manual flush endpoint — call to force persist buffer to GitHub."""
    _flush_buffer()
    lock = _dual_flush_lock if CUSTODY_MODE in {"dual", "private"} else _legacy_flush_lock
    if not lock.acquire(blocking=False):
        return jsonify({"status": "pending"}), 503, _stats_unavailable()
    try:
        if _pending_tracking():
            return jsonify({"status": "pending"}), 503, _stats_unavailable()
        # A failed dual reconciliation can leave no pending local rows. Verify
        # read-only parity before acknowledging the flush.
        if CUSTODY_MODE in {"dual", "private"}:
            _read_snapshot(GITHUB_PATH)
        return jsonify({"status": "flushed", "timestamp": datetime.utcnow().isoformat()})
    except (RemoteFetchError, custody.CustodyError, requests.RequestException, csv.Error, UnicodeError, ValueError):
        return jsonify({"status": "unavailable"}), 503, _stats_unavailable()
    finally:
        lock.release()



# ── SendGrid Event Webhook ───────────────────────────────────────────────────
SENDGRID_EVENT_HEADERS = [
    "timestamp", "event", "email_hash", "sg_event_id", "sg_message_id",
    "reason", "response", "status", "url", "tracking_id", "send_type", "county", "trade", "ip", "user_agent",
]
SENDGRID_EVENT_PATH = "sendgrid_events.csv"
_sendgrid_seen: set[str] = set()
_sendgrid_lock = threading.Lock()


def _sendgrid_remote_csv() -> tuple[str, str]:
    return _get_remote_csv(SENDGRID_EVENT_PATH)


def _sendgrid_push_csv(content: str, sha: str) -> bool:
    return _push_csv(content, sha, SENDGRID_EVENT_PATH)


def _persist_sendgrid_events(events: list[dict]) -> None:
    if not events:
        return
    remote, sha = _sendgrid_remote_csv()
    existing_rows = list(csv.DictReader(io.StringIO(remote))) if remote.strip() else []
    known = {row.get("sg_event_id", "") for row in existing_rows if row.get("sg_event_id")}
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=SENDGRID_EVENT_HEADERS, extrasaction="ignore")
    writer.writeheader()
    for row in existing_rows:
        writer.writerow(row)
    from sendgrid_suppression import stable_event_id
    added = 0
    for event in events:
        event_id = stable_event_id(event)
        if event_id and event_id in known:
            continue
        email = str(event.get("email") or "").strip().lower()
        writer.writerow(privacy.sendgrid_row({
            "timestamp": str(event.get("timestamp", "")) if str(event.get("timestamp", "")).isdigit() else "",
            "event": event.get("event", ""),
            "email_hash": hashlib.sha256(email.encode("utf-8")).hexdigest() if email else "",
            "sg_event_id": event_id,
            "sg_message_id": event.get("sg_message_id", ""),
            "reason": event.get("reason", ""),
            "response": event.get("response", ""),
            "status": event.get("status", ""),
            "url": event.get("url", ""),
            "tracking_id": event.get("tracking_id", ""),
            "send_type": event.get("send_type", ""),
            "county": event.get("county", ""),
            "trade": event.get("trade", ""),
            "ip": request.headers.get("X-Forwarded-For", request.remote_addr or ""),
            "user_agent": request.headers.get("User-Agent", ""),
        }))
        if event_id:
            known.add(event_id)
        added += 1
    if not added:
        return
    if sha and len(out.getvalue()) < len(remote):
        raise RuntimeError("SendGrid event ledger would shrink; refusing to write")
    if not _sendgrid_push_csv(out.getvalue(), sha):
        raise RuntimeError("SendGrid event persistence failed")


def _verify_sendgrid_signature(payload: bytes) -> bool:
    public_key = os.environ.get("SENDGRID_EVENT_WEBHOOK_PUBLIC_KEY", "").strip()
    if not public_key:
        print("[sendgrid] verify reject: public_key_missing", flush=True)
        return False
    signature = request.headers.get("X-Twilio-Email-Event-Webhook-Signature", "")
    timestamp = request.headers.get("X-Twilio-Email-Event-Webhook-Timestamp", "")
    if not signature or not timestamp:
        print(f"[sendgrid] verify reject: headers signature={bool(signature)} timestamp={bool(timestamp)}", flush=True)
        return False
    try:
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import ec
        sig = base64.b64decode(signature, validate=True)
        key_der = base64.b64decode(public_key, validate=True)
        vk = serialization.load_der_public_key(key_der)
        if not isinstance(vk, ec.EllipticCurvePublicKey) or not isinstance(vk.curve, ec.SECP256R1):
            raise ValueError("unexpected SendGrid public key algorithm/curve")
        vk.verify(sig, timestamp.encode("utf-8") + payload, ec.ECDSA(hashes.SHA256()))
        return True
    except Exception as exc:
        print(f"[sendgrid] signature verification failed: {type(exc).__name__}: {exc}", flush=True)
        return False

@app.route("/api/webhooks/sendgrid/events", methods=["POST"])
def sendgrid_events():
    payload = request.get_data(cache=True)
    if not _verify_sendgrid_signature(payload):
        return jsonify({"error": "invalid signature"}), 401
    try:
        events = json.loads(payload.decode("utf-8"))
        if not isinstance(events, list):
            raise ValueError("payload must be an array")
        allowed = {"processed", "delivered", "deferred", "bounce", "dropped",
                   "spamreport", "unsubscribe", "group_unsubscribe",
                   "group_resubscribe", "open", "click"}
        filtered = [e for e in events if isinstance(e, dict) and e.get("event") in allowed]
        with _sendgrid_lock:
            from sendgrid_suppression import build_suppression_rows, SUPPRESSION_PATH, hard_event, valid_email
            invalid_hard = [e for e in filtered if hard_event(e) and not valid_email(e.get("email"))]
            valid = [e for e in filtered if not (hard_event(e) and not valid_email(e.get("email")))]
            current, sha = _get_remote_csv(SUPPRESSION_PATH)
            updated = build_suppression_rows(valid, current)
            if updated != current and not _push_csv(updated, sha, SUPPRESSION_PATH):
                raise RuntimeError("SendGrid suppression persistence failed")
            # Opt-outs are durable first; telemetry follows and may be retried.
            _persist_sendgrid_events(valid)
            if invalid_hard:
                raise ValueError("invalid hard suppression identity")
        return jsonify({"accepted": len(valid)}), 200
    except Exception as exc:
        print(f"[sendgrid] webhook processing failed: {type(exc).__name__}")
        return jsonify({"error": "processing failed"}), 500

@app.route("/healthz")
def healthz():
    return jsonify({"status": "ok", "buffer": len(_buffer) + len(_dual_batch or []), "repo": GITHUB_REPO, "custody_mode": CUSTODY_MODE, "custody_ready": _custody_ready})


@app.route("/readinessz")
def readinessz():
    """Dependency readiness, distinct from process liveness; no mutations."""
    if not GITHUB_TOKEN:
        return jsonify({"status": "unavailable", "custody_mode": CUSTODY_MODE}), 503, _stats_unavailable()
    lock = _dual_flush_lock if CUSTODY_MODE in {"dual", "private"} else _legacy_flush_lock
    if not lock.acquire(blocking=False):
        return jsonify({"status": "unavailable", "custody_mode": CUSTODY_MODE}), 503, _stats_unavailable()
    try:
        if _pending_tracking():
            raise RemoteFetchError("tracking persistence pending")
        for path in (custody.SUPPRESSION, custody.EVENT, custody.TRACK):
            content, sha = _read_snapshot(path)
            if not sha:
                raise RemoteFetchError("missing snapshot identity")
            custody.rows(path, content)
        if _pending_tracking():
            raise RemoteFetchError("tracking persistence pending")
        return jsonify({"status": "ready", "custody_mode": CUSTODY_MODE}), 200, {"Cache-Control": "no-store"}
    except (RemoteFetchError, custody.CustodyError, requests.RequestException, csv.Error, UnicodeError, ValueError):
        return jsonify({"status": "unavailable", "custody_mode": CUSTODY_MODE}), 503, _stats_unavailable()
    finally:
        lock.release()


@app.route("/")
def index():
    return redirect("/healthz")


# ── Background flush thread ───────────────────────────────────────────────────
def _background_flusher():
    while True:
        time.sleep(60)
        _maybe_flush()

if TRACKER_ROLE == "writer":
    threading.Thread(target=_background_flusher, daemon=True).start()

_PROBE_REPO = os.environ.get("CUSTODY_PROBE_REPO", "")
_custody_ready = False


def _start_custody():
    global _custody_ready
    try:
        for path in (custody.SUPPRESSION, custody.EVENT, custody.TRACK):
            _custody.reconcile(path)
        _custody_ready = True
        print("[custody] startup all three ledgers reconciled", flush=True)
    except Exception as exc:
        print(f"[custody] startup not ready: {type(exc).__name__}", flush=True)


if TRACKER_ROLE == "writer" and CUSTODY_MODE in {"dual", "private"}:
    threading.Thread(target=_start_custody, daemon=True).start()
if TRACKER_ROLE == "writer" and _PROBE_REPO and GITHUB_TOKEN and CUSTODY_MODE != "private":
    threading.Thread(target=lambda: print(readiness.probe(_PROBE_REPO, _github_headers()), flush=True),
                     daemon=True).start()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
