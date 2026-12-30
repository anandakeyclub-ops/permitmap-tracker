"""Private-authoritative custody bridge; public legacy projection stays minimized.

No public fallback, no ledger creation, no provider calls. A public-ahead prefix
can be reconciled (e.g. an old instance finishing during deploy). Divergent
append histories refuse all writes rather than guessing. All writes are SHA-CAS
and read back by the injected storage adapter.
"""
from __future__ import annotations
import csv
import io
import re
import threading

import privacy

PRIVATE = "anandakeyclub-ops/permitmap-tracker-custody"
PUBLIC = "anandakeyclub-ops/permitmap-tracker"
TRACK = "tracking.csv"
EVENT = "sendgrid_events.csv"
SUPPRESSION = "sendgrid_suppressions.csv"
FIELDS = {
    TRACK: "timestamp,event,tracking_id,contractor_id,send_type,county,trade,ip,user_agent".split(","),
    EVENT: "timestamp,event,email_hash,sg_event_id,sg_message_id,reason,response,status,url,tracking_id,send_type,county,trade,ip,user_agent".split(","),
    SUPPRESSION: "email_hash,reason,event,sg_event_id,updated_at".split(","),
}
IDENTITY = {
    TRACK: FIELDS[TRACK][:7],
    EVENT: "timestamp,event,email_hash,sg_event_id,sg_message_id,tracking_id,send_type,county,trade".split(","),
}
HASH = re.compile(r"[0-9a-f]{64}\Z")
UNSAFE = re.compile(r"@|%40|%2540|(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])", re.I)


class CustodyError(RuntimeError):
    pass


def rows(path, content):
    if path not in FIELDS or not content:
        raise CustodyError("missing ledger")
    reader = csv.DictReader(io.StringIO(content, newline=""), strict=True)
    if reader.fieldnames != FIELDS[path]:
        raise CustodyError("ledger schema mismatch")
    result = list(reader)
    if any(None in row or any(v is None for v in row.values()) for row in result):
        raise CustodyError("malformed ledger")
    if path == SUPPRESSION:
        hashes = [row["email_hash"] for row in result]
        if not result or len(set(hashes)) != len(hashes) or any(not HASH.fullmatch(h) for h in hashes):
            raise CustodyError("invalid suppression identities")
        if any(not all(row[k] for k in FIELDS[path]) for row in result):
            raise CustodyError("incomplete suppression row")
    return result


def serialize(path, data):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=FIELDS[path], extrasaction="ignore")
    writer.writeheader()
    writer.writerows(data)
    return out.getvalue()


def project(path, row):
    if path == TRACK:
        return privacy.tracking_row(row)
    if path == EVENT:
        return privacy.sendgrid_row(row)
    out = dict(row)
    out["reason"] = privacy.reason(out["reason"], out["event"])
    out["sg_event_id"] = privacy.provider_id(out["sg_event_id"])
    return out


def public_safe(path, data):
    # Fail closed instead of re-publishing on unexpected raw data. Values are
    # never included in error strings or logs.
    if any(row.get("ip", "") or any(UNSAFE.search(str(v)) for v in row.values()) for row in data):
        raise CustodyError("unsafe public projection")


def targets(path, private, public):
    """Compute reconciled private and minimized public texts without I/O."""
    p, q = rows(path, private), rows(path, public)
    public_safe(path, q)
    if path != SUPPRESSION:
        def keys(data):
            return [tuple(row[k] for k in IDENTITY[path]) for row in data]
        pk, qk = keys(p), keys(q)
        n = min(len(pk), len(qk))
        if pk[:n] != qk[:n]:
            raise CustodyError("divergent append ledger")
        if len(q) > len(p):
            # Only accept already-minimized public suffixes during transition.
            p = p + q[len(p):]
            private = serialize(path, p)
        if len(p) > len(q):
            q = q + [project(path, row) for row in p[len(q):]]
            public_safe(path, q)
            if keys(p) != keys(q):
                raise CustodyError("projection identity changed")
            public = serialize(path, q)
        return private, public

    # Suppression identities are monotonic; union across an interrupted legacy
    # or private write. Keep original evidence on already-known identities.
    pp = {r["email_hash"]: r for r in p}
    qq = {r["email_hash"]: r for r in q}
    missing_private = [r for h, r in qq.items() if h not in pp]
    if missing_private:
        p = p + missing_private
        private = serialize(path, p)
    missing_public = [project(path, r) for r in p if r["email_hash"] not in qq]
    if missing_public:
        q = q + missing_public
        public_safe(path, q)
        public = serialize(path, q)
    return private, public


class DualLedger:
    def __init__(self, read, write):
        self.read = read
        self.write = write
        self.lock = threading.RLock()
        self.pending_tracking = None

    def reconcile(self, path):
        """Private import first, then public projection. No blind overwrite."""
        with self.lock:
            private, ps = self.read(PRIVATE, path)
            public, qs = self.read(PUBLIC, path)
            pnew, qnew = targets(path, private, public)
            if pnew != private:
                ps = self.write(PRIVATE, path, pnew, ps)
            if qnew != public:
                self.write(PUBLIC, path, qnew, qs)
            return pnew, ps

    def persist(self, path, content, expected_sha):
        with self.lock:
            proposed = rows(path, content)
            current, actual_sha = self.read(PRIVATE, path)
            if actual_sha != expected_sha:
                raise CustodyError("private ledger changed")
            prior = rows(path, current)
            if path == SUPPRESSION:
                if not {r["email_hash"] for r in prior} <= {r["email_hash"] for r in proposed}:
                    raise CustodyError("suppression identity removal")
            elif proposed[:len(prior)] != prior:
                raise CustodyError("append content changed")
            if current != content:
                self.write(PRIVATE, path, content, expected_sha)
            # An interrupted public projection is repaired on retry. Success
            # for provider webhooks is only returned once both copies agree.
            self.reconcile(path)

    def append_tracking(self, batch):
        """Retry the identical in-flight batch, never append after ambiguous PUT."""
        with self.lock:
            if self.pending_tracking is None:
                current, sha = self.reconcile(TRACK)
                data = rows(TRACK, current)
                desired = serialize(TRACK, data + [
                    {k: row.get(k, "") for k in FIELDS[TRACK]} for row in batch
                ])
                self.pending_tracking = (sha, desired)
            expected, desired = self.pending_tracking
            current, sha = self.read(PRIVATE, TRACK)
            if current != desired:
                if sha != expected:
                    raise CustodyError("tracking transaction conflict")
                self.write(PRIVATE, TRACK, desired, expected)
            # Private durable before return. If public unavailable, keep exact
            # transaction pending; on retry the already committed bytes match.
            self.reconcile(TRACK)
            self.pending_tracking = None


class PrivateLedger(DualLedger):
    """Explicit private-only mode: reuse CAS, monotonic suppression, replay guards.

    No public fetch, fallback, reconciliation, or projection is attempted.
    Activation requires deployment-specific consumer and credential proof.
    """
    def reconcile(self, path):
        with self.lock:
            content, sha = self.read(PRIVATE, path)
            if not sha:
                raise CustodyError("private ledger identity unavailable")
            rows(path, content)
            return content, sha
