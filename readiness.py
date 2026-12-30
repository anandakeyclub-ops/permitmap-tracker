"""One-time startup check that the runtime credential can use a second repository.

Runs only when CUSTODY_PROBE_REPO is set. Logs booleans and status codes, never values.
"""
import base64

import requests

LEDGERS = ("tracking.csv", "sendgrid_events.csv", "sendgrid_suppressions.csv")
CANARY = "runtime_canary.txt"


def probe(repo: str, headers: dict) -> str:
    base = f"https://api.github.com/repos/{repo}/contents/"

    def code(path):
        return requests.get(base + path, headers=headers, params={"ref": "main"}, timeout=20).status_code

    try:
        reads = [code(p) for p in LEDGERS]
        missing = code("does_not_exist.csv")
        canary = code(CANARY)
        write = "already-present" if canary == 200 else None
        if canary == 404:
            body = {"message": "runtime readiness canary", "branch": "main",
                    "content": base64.b64encode(b"ok\n").decode()}
            put = requests.put(base + CANARY, headers=headers, json=body, timeout=20).status_code
            write = f"{put}/{code(CANARY)}"
        return f"[readiness] ledgers={reads} missing={missing} write={write or canary}"
    except requests.RequestException as exc:
        return f"[readiness] failed: {type(exc).__name__}"
