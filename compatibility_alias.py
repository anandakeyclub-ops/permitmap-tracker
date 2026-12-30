"""Credential-free legacy hostname compatibility, not a custody receiver.

All successful data routes are redirects to the one admitted receiver.
No network client, secret, ledger import, buffering, or provider acknowledgement.
"""
from urllib.parse import quote
from flask import jsonify, redirect, request

CANONICAL_ORIGIN = "https://permitmap-tracking.onrender.com"


def handle_alias_request():
    path = request.path
    method = request.method
    headers = {"Cache-Control": "no-store", "X-PermitMap-Role": "compatibility_alias"}
    if method in {"GET", "HEAD"} and path in {"/", "/healthz", "/readinessz"}:
        # Alias readiness is explicitly not writer/custody readiness.
        return jsonify(status="alias_ready", role="compatibility_alias",
                       custody_ready=False, canonical_origin=CANONICAL_ORIGIN), 200, headers
    if path == "/api/webhooks/sendgrid/events":
        # An unexpected callback must not be acknowledged, redirected, or lost.
        # The provider must retry against the configured canonical receiver.
        return jsonify(status="not_custody_receiver"), 503, {
            **headers, "Retry-After": "60"
        }
    if path == "/flush":
        return jsonify(status="not_custody_receiver"), 405, headers
    event_route = request.endpoint in {"click", "pixel"}
    stats_route = request.endpoint in {"stats", "stats_json"}
    if (event_route and method == "GET") or (stats_route and method in {"GET", "HEAD"}):
        # Fixed origin; encode path as a path, never as an arbitrary URL.
        # Browsers normalize literal and percent-decoded traversal segments.
        # Reject ambiguous path syntax before constructing any Location so a
        # click/pixel URL cannot normalize into canonical /flush or a webhook.
        if (any(part in {"", ".", ".."} for part in path.split("/")[1:])
                or "%" in path or "\\" in path
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in path)):
            return jsonify(status="invalid_path"), 400, headers
        target = CANONICAL_ORIGIN + quote(path, safe="/")
        if event_route and request.query_string:
            try:
                query = request.query_string.decode("ascii")
            except UnicodeDecodeError:
                return jsonify(status="invalid_query"), 400, headers
            if any(ord(ch) < 32 or ord(ch) == 127 for ch in query):
                return jsonify(status="invalid_query"), 400, headers
            target += "?" + query
        response = redirect(target, code=307)
        response.headers.update(headers)
        return response
    if event_route or stats_route:
        return jsonify(status="method_not_allowed"), 405, headers
    return jsonify(status="not_found"), 404, headers
