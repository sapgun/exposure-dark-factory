#!/usr/bin/env python3
"""Rerunnable smoke checks for the Stage-3 exposure service.

Usage:
    python stage-3/tests/smoke.py
    python stage-3/tests/smoke.py --base-url http://127.0.0.1:18080

Default mode starts ``server.py`` on a free port with a temporary ``DATA_DIR``,
runs every check below, and stops the server. ``--base-url`` runs the checks
that do not need a restart against an already-running service.

Checks:
    D1  /health answers 200 with ``{"status": "ok"}``
    D2  a valid fixture resets to 204 and shows up in /_test/export; every
        malformed variant is refused with 422 validation_failed and leaves the
        exported state unchanged
    D3  state survives a hard kill (no clean shutdown) and reloads on restart;
        a reset is durable the moment it answers 204
    D4  routing: unknown path 404 not_found, wrong method 405 method_not_allowed,
        JSON content type and exact Content-Length

Exit status is 0 when every check passes.
"""

from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

STAGE_DIR = Path(__file__).resolve().parent.parent
SERVER = STAGE_DIR / "server.py"
START_DEADLINE = 60.0
REQUEST_TIMEOUT = 10.0
ASSERTIONS = 0

FIXTURE_A = {
    "teams": [
        {"team_id": "team-alpha", "token": "token-team-alpha"},
        {"team_id": "team-beta", "token": "token-team-beta"},
    ],
    "deployments": [
        {"deployment_id": "dep-alpha-1", "team_id": "team-alpha",
         "criticality": 3, "windows": [1, 3]},
        {"deployment_id": "dep-beta-1", "team_id": "team-beta",
         "criticality": 5, "windows": [0, 2, 4, 6]},
    ],
    "feed_token": "token-feed",
    "scanner_token": "token-scanner",
    "ops_token": "token-ops",
}

FIXTURE_B = {
    "teams": [
        {"team_id": "team-gamma", "token": "token-team-gamma"},
    ],
    "deployments": [
        {"deployment_id": "dep-gamma-1", "team_id": "team-gamma",
         "criticality": 1, "windows": [0]},
    ],
    "feed_token": "token-feed-2",
    "scanner_token": "token-scanner-2",
    "ops_token": "token-ops-2",
}


class SmokeFailure(AssertionError):
    """A check that did not hold."""


def expect(condition, message: str) -> None:
    global ASSERTIONS
    ASSERTIONS += 1
    if not condition:
        raise SmokeFailure(message)


def http(method: str, url: str, body=None, headers=None):
    """Send one request; return (status, headers, body bytes)."""
    data = body if isinstance(body, bytes) else None if body is None else json.dumps(body).encode("utf-8")
    request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def json_body(raw: bytes):
    try:
        return json.loads(raw)
    except ValueError:
        raise SmokeFailure(f"response is not JSON: {raw[:200]!r}") from None


def export_payload(base: str) -> dict:
    status, headers, raw = http("GET", base + "/_test/export")
    expect(status == 200, f"GET /_test/export -> {status}")
    expect(headers.get("Content-Type", "").startswith("application/json"),
           f"export Content-Type {headers.get('Content-Type')!r}")
    return json_body(raw)


def export_state(base: str) -> dict:
    return export_payload(base)["state"]


def check_health(base: str) -> None:
    status, headers, raw = http("GET", base + "/health")
    expect(status == 200, f"/health -> {status}")
    expect(json_body(raw) == {"status": "ok"}, f"/health body {raw[:100]!r}")
    expect(int(headers.get("Content-Length", -1)) == len(raw),
           "Content-Length does not match the body")


def wait_health(base: str, proc: subprocess.Popen | None = None) -> None:
    deadline = time.monotonic() + START_DEADLINE
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            output = proc.stdout.read() if proc.stdout else ""
            raise SmokeFailure(f"server exited during startup:\n{output}")
        try:
            status, _, _ = http("GET", base + "/health")
        except OSError:
            time.sleep(0.1)
            continue
        if status == 200:
            return
        time.sleep(0.1)
    raise SmokeFailure(f"/health did not answer 200 within {START_DEADLINE:.0f} s")


def check_empty_state(base: str) -> None:
    payload = export_payload(base)
    expect(payload.get("format") == "exposure-stage1-export",
           f"export format {payload.get('format')!r}")
    expect(payload.get("version") == 1, f"export version {payload.get('version')!r}")
    state = payload["state"]
    expect(state["teams"] == [], "fresh state has teams")
    expect(state["deployments"] == [], "fresh state has deployments")
    expect(state["highest_day"] == 0, "fresh state has a highest day")


def check_reset(base: str, fixture: dict) -> None:
    status, headers, raw = http("POST", base + "/_test/reset", fixture)
    expect(status == 204, f"valid reset -> {status} {raw[:200]!r}")
    expect(raw == b"", f"204 carries a body: {raw[:100]!r}")
    expect(headers.get("Content-Type", "").startswith("application/json"),
           f"204 Content-Type {headers.get('Content-Type')!r}")

    state = export_state(base)
    expect({team["team_id"] for team in state["teams"]}
           == {team["team_id"] for team in fixture["teams"]},
           f"teams after reset: {state['teams']!r}")
    expect(state["tokens"] == {
        "feed": fixture["feed_token"],
        "scanner": fixture["scanner_token"],
        "ops": fixture["ops_token"],
    }, f"tokens after reset: {state['tokens']!r}")
    expect(state["highest_day"] == 0, "reset must start at day 0")

    exported = {item["deployment_id"]: item for item in state["deployments"]}
    for deployment in fixture["deployments"]:
        got = exported.get(deployment["deployment_id"])
        expect(got is not None, f"deployment {deployment['deployment_id']} missing")
        expect(got["team_id"] == deployment["team_id"], "deployment team_id mismatch")
        expect(got["criticality"] == deployment["criticality"], "criticality mismatch")
        expect(got["windows"] == sorted(deployment["windows"]), "windows mismatch")


def bad_variants(fixture: dict):
    """Each malformed reset body, named for the report."""
    def variant(name: str, mutate) -> tuple:
        body = copy.deepcopy(fixture)
        mutate(body)
        return name, body

    return [
        variant("missing ops_token", lambda body: body.pop("ops_token")),
        variant("unknown top-level field", lambda body: body.update({"x": 1})),
        variant("unknown nested field", lambda body: body["teams"][0].update({"extra": True})),
        variant("deployment with unlisted team",
                lambda body: body["deployments"][0].update({"team_id": "team-missing"})),
        variant("criticality 6", lambda body: body["deployments"][0].update({"criticality": 6})),
        variant("criticality true",
                lambda body: body["deployments"][0].update({"criticality": True})),
        variant("empty windows", lambda body: body["deployments"][0].update({"windows": []})),
        variant("duplicate windows",
                lambda body: body["deployments"][0].update({"windows": [0, 0]})),
        variant("window 7", lambda body: body["deployments"][0].update({"windows": [7]})),
        variant("duplicate team id",
                lambda body: body["teams"][1].update({"team_id": body["teams"][0]["team_id"]})),
        variant("duplicate team token",
                lambda body: body["teams"][1].update({"token": body["teams"][0]["token"]})),
    ]


def check_rejections(base: str, fixture: dict) -> None:
    good = export_state(base)
    for name, bad in bad_variants(fixture):
        status, _, raw = http("POST", base + "/_test/reset", bad)
        expect(status == 422, f"{name}: expected 422, got {status} {raw[:200]!r}")
        body = json_body(raw)
        expect(isinstance(body.get("error"), dict), f"{name}: no error envelope")
        expect(body["error"].get("code") == "validation_failed",
               f"{name}: error.code {body['error'].get('code')!r}")
        expect(export_state(base) == good, f"{name}: state changed after a refused reset")


def check_routing(base: str) -> None:
    status, _, raw = http("GET", base + "/does-not-exist")
    expect(status == 404, f"unknown path -> {status}")
    expect(json_body(raw)["error"]["code"] == "not_found", "unknown path code")

    status, _, raw = http("GET", base + "/_test/reset")
    expect(status == 405, f"wrong method -> {status}")
    expect(json_body(raw)["error"]["code"] == "method_not_allowed", "wrong method code")

    check_health(base)


def check_durability(service: "LocalService") -> None:
    before = http("GET", service.base + "/_test/export")[2]
    service.kill()                     # no clean shutdown
    service.start()
    expect(http("GET", service.base + "/_test/export")[2] == before,
           "export changed across a hard kill and restart")

    status, _, raw = http("POST", service.base + "/_test/reset", FIXTURE_B)
    expect(status == 204, f"reset to the second fixture -> {status} {raw[:200]!r}")
    service.kill()                     # killed immediately after the 204
    service.start()
    state = export_state(service.base)
    expect({team["team_id"] for team in state["teams"]} == {"team-gamma"},
           f"second fixture not durable: {state['teams']!r}")
    expect(state["tokens"]["feed"] == FIXTURE_B["feed_token"],
           "tokens from the second fixture are not durable")


def call(base, method, path, body=None, token="token-ops", key=None,
         status=501, code="not_implemented"):
    headers = {} if token is None else {"Authorization": "Bearer " + token}
    if key is not None:
        headers["Idempotency-Key"] = key
    got, response_headers, raw = http(method, base + path, body, headers)
    expect(got == status, f"{method} {path}: expected {status}, got {got} {raw!r}")
    expect(int(response_headers.get("Content-Length", -1)) == len(raw), "response length")
    if code is not None:
        expect(json_body(raw).get("error", {}).get("code") == code, f"{path}: {raw!r}")
    return got, raw


RELEASE = {"package": "libz", "version": "1.0.0", "day": 0}
ADVISORY = {"advisory_id": "A1", "package": "libz", "day": 0,
            "ranges": [{"introduced": None, "fixed": "1.2.0"}],
            "severity": 75, "likelihood": 100}
ROUTE_CASES = [
    ("POST", "/releases", RELEASE, {"feed"}, 201),
    ("POST", "/advisories", ADVISORY, {"feed"}, 201),
    ("POST", "/advisories/A1/exploited", {"day": 0}, {"feed"}, 200),
    ("GET", "/advisories/A1", None, {"ops"}, 200),
    ("POST", "/deployments/dep-alpha-1/scans", {"day": 0, "packages": []}, {"scanner"}, 200),
    ("POST", "/deployments/dep-alpha-1/changes", {"day": 0, "criticality": 5}, {"ops"}, 200),
    ("GET", "/deployments/dep-alpha-1", None, {"ops", "team-alpha"}, 200),
    ("GET", "/exposures", None, {"ops", "team-alpha"}, 200),
    ("POST", "/plans", {"day": 0, "slots": 1}, {"ops"}, 201),
    ("GET", "/summary", None, {"ops"}, 200),
    ("POST", "/tokens", {"role": "feed", "token": "feed-next", "day": 0}, {"ops"}, 200),
]


def check_auth(base):
    check_reset(base, FIXTURE_A)
    for method, path, body, _, _ in ROUTE_CASES:
        for auth in (None, "Basic token-ops", "Bearer", "Bearer ", "Bearer unknown"):
            headers = {} if auth is None else {"Authorization": auth}
            status, _, raw = http(method, base + path, body, headers)
            expect(status == 401 and json_body(raw)["error"]["code"] == "unauthenticated",
                   f"auth {path} {auth!r}: {status} {raw!r}")
    for method, path, body, allowed, accepted in ROUTE_CASES:
        for role in ("feed", "scanner", "ops", "team-alpha"):
            permitted = role in allowed
            expected = accepted if permitted else 403
            code = {501: "not_implemented", 404: "not_found", 403: "forbidden", 200: None, 201: None}[expected]
            idem = "matrix-" + path + "-" + role
            call(base, method, path, body, "token-" + role, idem, status=expected, code=code)
        method_wrong = "DELETE"
        call(base, method_wrong, path, status=405, code="method_not_allowed")


def check_ownership_order(base):
    check_reset(base, FIXTURE_A)
    for path in ("/deployments/dep-beta-1", "/deployments/missing",
                 "/exposures?deployment_id=dep-beta-1", "/exposures?deployment_id=missing"):
        call(base, "GET", path, token="token-team-alpha", status=404, code="not_found")
    _, raw = call(base, "GET", "/deployments/dep-%61lpha-1", token="token-team-alpha", status=200, code=None)
    expect(json_body(raw)["deployment"]["deployment_id"] == "dep-alpha-1", "deployment read")
    call(base, "GET", "/deployments/dep-%2561lpha-1", token="token-team-alpha",
         status=404, code="not_found")
    for path in ("/deployments/missing/scans", "/deployments/bad%20id/scans"):
        for token, status, code in ((None, 401, "unauthenticated"),
                                    ("token-feed", 403, "forbidden"),
                                    ("token-scanner", 404, "not_found")):
            call(base, "POST", path, b"{bad", token, status=status, code=code)
    # Team IDs may equal role names: they must never gain that role's permissions.
    fixture = copy.deepcopy(FIXTURE_A)
    fixture["teams"][0]["team_id"] = "ops"
    fixture["deployments"][0]["team_id"] = "ops"
    check_reset(base, fixture)
    call(base, "GET", "/summary", token="token-team-alpha", status=403, code="forbidden")
    call(base, "GET", "/deployments/dep-beta-1", token="token-team-alpha", status=404, code="not_found")
    _, raw = call(base, "GET", "/deployments/dep-alpha-1", token="token-team-alpha", status=200, code=None)
    expect(json_body(raw)["deployment"]["team_id"] == "ops", "team-id role collision")


def check_token_validation(base):
    check_reset(base, FIXTURE_A)
    good = {"role": "feed", "token": "fresh", "day": 0}
    invalid = [None, [], b"{", b"\xff", {**good, "team_id": "team-alpha"},
               {**good, "role": "ops"}, {**good, "extra": 1}]
    for field in good:
        invalid.append({k: v for k, v in good.items() if k != field})
    for day in (True, False, -1, 1.5, "0", None, [], {}):
        invalid.append({**good, "day": day})
    for token in ("", None, 1, True, [], {}):
        invalid.append({**good, "token": token})
    for role in (None, 1, True, [], {}, "team"):
        invalid.append({**good, "role": role})
    for team in ("", "a b", "x" * 65, None, [], {}):
        invalid.append({"team_id": team, "token": "fresh", "day": 0})
    before = export_state(base)
    for body in invalid:
        call(base, "POST", "/tokens", body, key="invalid", status=422, code="validation_failed")
        expect(export_state(base) == before, "invalid token body changed state or recorded key")
    for key in (None, "", "x" * 201):
        call(base, "POST", "/tokens", good, key=key, status=422, code="validation_failed")
        expect(export_state(base) == before, "invalid key changed state")
    call(base, "POST", "/tokens", good, key="invalid", status=200, code=None)
    call(base, "POST", "/tokens", {**good, "token": "fresh-two"}, key="x" * 200, status=200, code=None)


def check_rotation(base):
    check_reset(base, FIXTURE_A)
    cases = [
        ({"role": "feed"}, "token-feed", "feed-new", "POST", "/releases", RELEASE, 201, None),
        ({"role": "scanner"}, "token-scanner", "scanner-new", "POST",
         "/deployments/dep-alpha-1/scans", {"day": 0, "packages": []}, 200, None),
        ({"team_id": "team-alpha"}, "token-team-alpha", "team-new", "GET",
         "/deployments/dep-alpha-1", None, 200, None),
    ]
    for selector, old, new, method, path, body, ok_status, ok_code in cases:
        _, raw = call(base, "POST", "/tokens", {**selector, "token": new, "day": 0},
                      key=new, status=200, code=None)
        expect(json_body(raw) == {"token": {**selector, "day": 0}}, "rotation response leaks token or wrong selector")
        call(base, method, path, body, old, "rotation", status=401, code="unauthenticated")
        call(base, method, path, body, new, "rotation", status=ok_status, code=ok_code)
    call(base, "POST", "/tokens", {"role": "feed", "token": "feed-newer", "day": 0},
         key="again", status=200, code=None)
    for i, token in enumerate(("feed-newer", "feed-new", "token-feed", "token-scanner", "token-ops",
                               "token-team-alpha", "token-team-beta", "scanner-new", "team-new")):
        call(base, "POST", "/tokens", {"role": "feed", "token": token, "day": 100},
             key=f"taken-{i}", status=409, code="token_taken")
    call(base, "POST", "/tokens", {"team_id": "absent", "token": "token-ops", "day": 100},
         key="missing", status=404, code="not_found")
    expect(export_state(base)["highest_day"] == 0, "refusals advanced highest_day")


def check_retries(base):
    check_reset(base, FIXTURE_A)
    first = call(base, "POST", "/releases", RELEASE, "token-feed", "shared", status=201, code=None)
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 0, "packages": []},
         "token-scanner", "shared", status=200, code=None)
    rotation = {"role": "feed", "token": "feed-new", "day": 10}
    success = call(base, "POST", "/tokens", rotation, key="shared", status=200, code=None)
    before = http("GET", base + "/_test/export")[2]
    replay = call(base, "POST", "/releases", b'{ "day":0, "version":"1.0.0", "package":"libz" }',
                  "feed-new", "shared", status=201, code=None)
    expect(replay == first, "feed identity/replay lost across rotation or stale check ran first")
    expect(call(base, "POST", "/tokens", rotation, key="shared", status=200, code=None) == success,
           "success replay differs")
    expect(http("GET", base + "/_test/export")[2] == before, "replay changed state")
    call(base, "POST", "/releases", {**RELEASE, "version": "2.0.0"}, "feed-new", "shared",
         status=409, code="idempotency_key_reuse")
    call(base, "POST", "/advisories", ADVISORY, "feed-new", "shared",
         status=409, code="idempotency_key_reuse")
    call(base, "POST", "/releases", {**RELEASE, "day": True}, "feed-new", "shared",
         status=422, code="validation_failed")
    expect(http("GET", base + "/_test/export")[2] == before, "reuse or validation mutated stored response")
    call(base, "POST", "/tokens", {"role": "scanner", "token": "s2", "day": 20},
         key="advance", status=200, code=None)
    expect(call(base, "POST", "/tokens", rotation, key="shared", status=200, code=None) == success,
           "accepted day-10 replay failed at day 20")
    expect(export_state(base)["tokens"]["scanner"] == "s2", "replay reverted later state")


def check_stale_refusals(base):
    check_reset(base, FIXTURE_A)
    call(base, "POST", "/tokens", {"role": "feed", "token": "feed-new", "day": 10},
         key="advance", status=200, code=None)
    body = {"team_id": "missing", "token": "token-ops", "day": 9}
    first = call(base, "POST", "/tokens", body, key="stale", status=409, code="stale_time")
    before = http("GET", base + "/_test/export")[2]
    expect(call(base, "POST", "/tokens", body, key="stale", status=409, code="stale_time") == first,
           "refusal replay differs")
    expect(http("GET", base + "/_test/export")[2] == before, "refusal replay changes state")
    for method, path, body, allowed, _ in ROUTE_CASES:
        if method != "POST" or "A1/exploited" in path or path == "/tokens":
            continue
        token = "feed-new" if "feed" in allowed else "token-" + next(iter(allowed))
        call(base, method, path, {**body, "day": 9}, token, "stale-" + path,
             status=409, code="stale_time")
    expect(export_state(base)["highest_day"] == 10, "stale refusals advanced day")
    call(base, "POST", "/releases", RELEASE, "feed-new", status=422, code="validation_failed")
    _, raw = call(base, "POST", "/releases", {}, "feed-new", status=422, code="validation_failed")
    expect("Idempotency" not in json_body(raw)["error"]["message"], "key checked before body")


def check_stub_validation(base):
    check_reset(base, FIXTURE_A)
    for method, path, body, allowed, _ in ROUTE_CASES:
        if method != "POST" or path == "/tokens" or "A1/exploited" in path:
            continue
        token = "token-" + next(iter(allowed))
        before = export_state(base)
        for bad in ({}, [], {**body, "extra": 1}, {**body, "day": True}, {**body, "day": -1}):
            call(base, method, path, bad, token, "bad", status=422, code="validation_failed")
            expect(export_state(base) == before, "invalid stub body recorded a retry")
        for key in (None, "", "x" * 201):
            call(base, method, path, body, token, key, status=422, code="validation_failed")
    cases = [
        ("/releases", "feed", {**RELEASE, "version": "01.0.0"}),
        ("/advisories", "feed", {**ADVISORY, "ranges": [{"introduced": None, "fixed": None, "extra": 1}]}),
        ("/advisories", "feed", {**ADVISORY, "severity": True}),
        ("/deployments/dep-alpha-1/scans", "scanner", {"day": 0, "packages": [RELEASE]}),
        ("/deployments/dep-alpha-1/scans", "scanner", {"day": 0, "packages": [{"package": "libz", "version": "1.0.0"}] * 2}),
        ("/deployments/dep-alpha-1/changes", "ops", {"day": 0, "windows": [True]}),
        ("/deployments/dep-alpha-1/changes", "ops", {"day": 0, "windows": [1, 1]}),
        ("/plans", "ops", {"day": 0, "slots": 1001}),
    ]
    for path, role, body in cases:
        call(base, "POST", path, body, "token-" + role, "bad", status=422, code="validation_failed")


def check_shared_validators():
    spec = importlib.util.spec_from_file_location("exposure_server", SERVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for func, good, bad in (
        (module.is_id, ["a", "A_.:-9", "a" * 64], ["", "a" * 65, "a/b", "x\n", [], None]),
        (module.is_package, ["a", "0-a", "a" * 64], ["A", "-a", "a_b", "a" * 65, None]),
        (module.is_version, ["0.0.0", "999999999.1.0"], ["01.0.0", "1.0", "1.0.0x", "1000000000.0.0", True]),
        (module.is_int, [0, -1, 10], [True, False, 1.0, "1"]),
        (module.is_day, [0, 10], [-1, True, 0.0, "0"]),
    ):
        for value in good:
            expect(func(value), f"validator rejected {value!r}")
        for value in bad:
            expect(not func(value), f"validator accepted {value!r}")
    expect(module.version_compare("1.10.0", "1.9.0") == 1, "numeric version comparison")
    expect(module.version_compare("1.0.0", "1.0.0") == 0, "equal versions")
    interval = {"introduced": "1.0.0", "fixed": "2.0.0"}
    module.check_range(interval)
    for version, member in (("0.9.9", False), ("1.0.0", True), ("1.9.9", True), ("2.0.0", False)):
        expect(module.version_in_range(version, interval) == member, "range boundary")
    for interval in ({"introduced": None, "fixed": None}, {"introduced": None, "fixed": "2.0.0"},
                     {"introduced": "1.0.0", "fixed": None}):
        module.check_range(interval)
        expect(module.version_in_range("1.0.0", interval), "open range bound")
    for bad in ([], {}, {"introduced": "1.0.0", "fixed": "1.0.0"},
                {"introduced": "2.0.0", "fixed": "1.0.0"}, {"introduced": True, "fixed": None}):
        try:
            module.check_range(bad)
        except module.ValidationError:
            pass
        else:
            raise SmokeFailure(f"bad range accepted: {bad!r}")
    for bad in ({}, {"day": 0, "extra": 1}, []):
        try:
            module.require_fields(bad, {"day"})
        except module.ValidationError:
            pass
        else:
            raise SmokeFailure("strict object checker accepted missing/unknown fields")
    # Exploited route has no existing advisory until WI-3; verify its body validator directly.
    module.validate_mutation_body("advisory_exploited", {"day": 0})
    for body in ({}, {"day": True}, {"day": -1}, {"day": 0, "extra": 1}):
        try:
            module.validate_mutation_body("advisory_exploited", body)
        except module.ValidationError:
            pass
        else:
            raise SmokeFailure("invalid exploited body accepted")


def check_concurrent_retries(base):
    check_reset(base, FIXTURE_A)
    body = {"role": "feed", "token": "feed-concurrent", "day": 5}
    def request(_):
        return call(base, "POST", "/tokens", body, key="concurrent", status=200, code=None)
    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(request, range(50)))
    expect(all(result == results[0] for result in results), "concurrent retries differ")
    state = export_state(base)
    expect(len(state["new_tokens"]) == 1 and len(state["idempotency"]["ops"]) == 1,
           "concurrent retries produced duplicate effects")


def check_wi3_feed_advisories(base):
    check_reset(base, FIXTURE_A)
    ok, _ = call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": 1}, "token-feed", "r1", status=201, code=None)
    replay, raw = call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": 1}, "token-feed", "r1", status=201, code=None)
    body = json_body(raw)
    expect(body["release"]["package"] == "libz" and body["release"].get("ecosystem", "plain") == "plain", "release replay body")
    call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": 1}, "token-feed", "r1b", status=409, code="already_released")
    call(base, "POST", "/releases", {"package": "Bad", "version": "1.0.0", "day": 1}, "token-feed", "r2", status=422, code="validation_failed")
    call(base, "POST", "/releases", {"package": "libz", "version": "01.0.0", "day": 1}, "token-feed", "r3", status=422, code="validation_failed")
    call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": True}, "token-feed", "r4", status=422, code="validation_failed")

    adv = {"advisory_id": "A1", "package": "libz", "ranges": [{"introduced": "0.9.0", "fixed": "1.0.1"}], "severity": 80, "likelihood": 500, "day": 2}
    _, raw = call(base, "POST", "/advisories", adv, "token-feed", "a1", status=201, code=None)
    body = json_body(raw)
    expect(body["advisory"]["published_day"] == 2 and body["advisory"]["exploited_day"] is None, "advisory shape")
    _, raw2 = call(base, "POST", "/advisories", adv, "token-feed", "a1", status=201, code=None)
    expect(raw == raw2, "advisory replay differs")
    call(base, "POST", "/advisories", {**adv, "severity": 10}, "token-feed", "a1", status=409, code="idempotency_key_reuse")
    call(base, "POST", "/advisories", {**adv, "severity": 10}, "token-feed", "a1b", status=409, code="already_exists")
    call(base, "POST", "/advisories", {**adv, "advisory_id": "A2", "ranges": []}, "token-feed", "a2", status=422, code="validation_failed")
    call(base, "POST", "/advisories", {**adv, "advisory_id": "A2", "severity": 101}, "token-feed", "a3", status=422, code="validation_failed")
    call(base, "POST", "/advisories", {**adv, "advisory_id": "A2", "likelihood": -1}, "token-feed", "a4", status=422, code="validation_failed")

    call(base, "GET", "/advisories/A1", token="token-ops", status=200, code=None)
    call(base, "GET", "/advisories/A1", token="token-team-alpha", status=403, code="forbidden")
    call(base, "GET", "/advisories/missing", token="token-ops", status=404, code="not_found")

    _, raw = call(base, "POST", "/advisories/A1/exploited", {"day": 3}, "token-feed", "e1", status=200, code=None)
    expect(json_body(raw)["advisory"]["exploited_day"] == 3, "exploited day")
    _, raw2 = call(base, "POST", "/advisories/A1/exploited", {"day": 3}, "token-feed", "e1", status=200, code=None)
    expect(raw == raw2, "exploited replay differs")
    call(base, "POST", "/advisories/A1/exploited", {"day": 4}, "token-feed", "e1", status=409, code="idempotency_key_reuse")
    call(base, "POST", "/advisories/A1/exploited", {"day": 4}, "token-feed", "e2", status=409, code="already_exploited")
    call(base, "POST", "/advisories/missing/exploited", {"day": 3}, "token-feed", "e3", status=404, code="not_found")

    call(base, "POST", "/advisories", {**adv, "advisory_id": "A-stale", "day": 2}, "token-feed", "stale-a", status=409, code="stale_time")
    call(base, "POST", "/advisories/A1/exploited", {"day": 2}, "token-feed", "stale-e", status=409, code="stale_time")
    state = export_state(base)
    expect(state["highest_day"] == 3, "wi3 stale advanced day")
    expect(any(a["advisory_id"] == "A1" and a["exploited_day"] == 3 for a in state["advisories"]), "advisory not persisted")


def check_wi4_deployments_scans_changes(base):
    check_reset(base, FIXTURE_A)
    for version in ("1.0.0", "1.2.0"):
        call(base, "POST", "/releases", {"package": "libz", "version": version, "day": 0}, "token-feed", "rel-" + version, status=201, code=None)

    _, raw = call(base, "GET", "/deployments/dep-alpha-1", token="token-team-alpha", status=200, code=None)
    dep = json_body(raw)["deployment"]
    expect(dep["last_scan_day"] is None and dep["packages"] == [], "initial deployment shape")
    call(base, "GET", "/deployments/dep-alpha-1", token="token-team-beta", status=404, code="not_found")
    call(base, "GET", "/deployments/nope", token="token-ops", status=404, code="not_found")

    bad_scans = [
        ({"day": 0, "packages": [{"package": "libz"}]}, 422),
        ({"day": 0, "packages": [{"package": "libz", "version": "1.0.0", "x": 1}]}, 422),
        ({"day": 0, "packages": [{"package": "libz", "version": "1.0.0"}, {"package": "libz", "version": "1.2.0"}]}, 422),
        ({"day": True, "packages": []}, 422),
        ({"packages": []}, 422),
    ]
    for body, status in bad_scans:
        call(base, "POST", "/deployments/dep-alpha-1/scans", body, "token-scanner", "bad-scan", status=status, code="validation_failed")
    call(base, "POST", "/deployments/missing/scans", {"day": 0, "packages": []}, "token-scanner", "missing-scan", status=404, code="not_found")
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 0, "packages": [{"package": "libz", "version": "9.9.9"}]}, "token-scanner", "unknown-rel", status=409, code="unknown_release")

    scan_body = {"day": 1, "packages": [{"package": "libz", "version": "1.0.0"}]}
    _, raw = call(base, "POST", "/deployments/dep-alpha-1/scans", scan_body, "token-scanner", "scan-1", status=200, code=None)
    dep = json_body(raw)["deployment"]
    expect(dep["last_scan_day"] == 1 and dep["packages"] == [{"ecosystem": "plain", "package": "libz", "version": "1.0.0"}], "scan applied")
    _, raw2 = call(base, "POST", "/deployments/dep-alpha-1/scans", scan_body, "token-scanner", "scan-1", status=200, code=None)
    expect(raw == raw2, "scan replay differs")
    call(base, "POST", "/deployments/dep-alpha-1/scans", {**scan_body, "packages": []}, "token-scanner", "scan-1", status=409, code="idempotency_key_reuse")

    _, raw = call(base, "POST", "/deployments/dep-alpha-1/changes", {"day": 2, "criticality": 5, "windows": [1, 2]}, "token-ops", "chg-1", status=200, code=None)
    dep = json_body(raw)["deployment"]
    expect(dep["criticality"] == 5 and dep["windows"] == [1, 2], "change applied")
    _, raw2 = call(base, "POST", "/deployments/dep-alpha-1/changes", {"day": 2, "criticality": 5, "windows": [1, 2]}, "token-ops", "chg-1", status=200, code=None)
    expect(raw == raw2, "change replay differs")
    call(base, "POST", "/deployments/dep-alpha-1/changes", {"day": 2, "criticality": 4}, "token-ops", "chg-1", status=409, code="idempotency_key_reuse")
    for bad in ({"day": 2}, {"day": 2, "criticality": 0}, {"day": 2, "windows": []}, {"day": 2, "windows": [7]}, {"day": True, "criticality": 1}):
        call(base, "POST", "/deployments/dep-alpha-1/changes", bad, "token-ops", "chg-bad", status=422, code="validation_failed")
    call(base, "POST", "/deployments/missing/changes", {"day": 2, "criticality": 1}, "token-ops", "chg-missing", status=404, code="not_found")

    call(base, "POST", "/advisories", {"advisory_id": "A9", "package": "libz", "ranges": [{"introduced": "1.0.0", "fixed": "1.2.0"}], "severity": 75, "likelihood": 100, "day": 3}, "token-feed", "adv-9", status=201, code=None)
    state = export_state(base)
    exposures = [e for e in state["exposures"] if e["deployment_id"] == "dep-alpha-1" and e["advisory_id"] == "A9"]
    expect(len(exposures) == 1 and exposures[0]["opened_day"] == 3 and exposures[0]["fix_by"] == 33, "publication-time exposure opened")
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 4, "packages": [{"package": "libz", "version": "1.2.0"}]}, "token-scanner", "scan-2", status=200, code=None)
    state = export_state(base)
    expect(not any(e["deployment_id"] == "dep-alpha-1" and e["advisory_id"] == "A9" for e in state["exposures"]), "exposure closed after fixed scan")
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 5, "packages": [{"package": "libz", "version": "1.0.0"}]}, "token-scanner", "scan-3", status=200, code=None)
    state = export_state(base)
    reopened = [e for e in state["exposures"] if e["deployment_id"] == "dep-alpha-1" and e["advisory_id"] == "A9"]
    expect(len(reopened) == 1 and reopened[0]["opened_day"] == 5 and reopened[0]["fix_by"] == 35, "exposure reopened as new record")

    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 0, "packages": []}, "token-scanner", "scan-stale", status=409, code="stale_time")


def check_wi6_plans(base):
    check_reset(base, FIXTURE_A)

    def tok(role):
        return FIXTURE_A[role + "_token"]

    status, raw = call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": 0}, token=tok("feed"), key="w6-rel-1", status=201, code=None)
    expect(status == 201, f"release 1.0.0 failed: {status} {raw!r}")
    status, raw = call(base, "POST", "/releases", {"package": "libz", "version": "1.2.0", "day": 0}, token=tok("feed"), key="w6-rel-2", status=201, code=None)
    expect(status == 201, f"release 1.2.0 failed: {status} {raw!r}")
    status, raw = call(base, "POST", "/advisories",
                       {"advisory_id": "A1", "package": "libz", "ranges": [{"introduced": "1.0.0", "fixed": "1.2.0"}],
                        "severity": 75, "likelihood": 120, "day": 3},
                       token=tok("feed"), key="w6-adv-1", status=201, code=None)
    expect(status == 201, f"advisory failed: {status} {raw!r}")

    status, raw = call(base, "POST", "/deployments/dep-alpha-1/scans",
                       {"day": 4, "packages": [{"package": "libz", "version": "1.0.0"}]},
                       token=tok("scanner"), key="w6-scan-1", status=200, code=None)
    expect(status == 200, f"scan failed: {status} {raw!r}")

    call(base, "POST", "/plans", {"day": 8, "slots": 1}, token=tok("feed"), key="w6-bad-role", status=403, code="forbidden")
    call(base, "POST", "/plans", {"day": 8, "slots": -1}, token=tok("ops"), key="w6-bad-slots", status=422, code="validation_failed")
    call(base, "POST", "/plans", {"day": 8, "slots": 1001}, token=tok("ops"), key="w6-bad-slots2", status=422, code="validation_failed")
    call(base, "POST", "/plans", {"day": 8, "slots": 1, "x": 1}, token=tok("ops"), key="w6-bad-extra", status=422, code="validation_failed")

    _, raw = call(base, "GET", "/deployments/dep-alpha-1", token="token-team-alpha", status=200, code=None)
    before_dep = json_body(raw)
    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-team-alpha", status=200, code=None)
    before_exp = json_body(raw)
    expect(len(before_exp["exposures"]) == 1, f"pre-plan exposure missing: {before_exp}")

    plan_req = {"day": 8, "slots": 1}
    status, raw = call(base, "POST", "/plans", plan_req, token=tok("ops"), key="w6-plan-1", status=201, code=None)
    body = json_body(raw)
    expect(status == 201, f"plan create failed: {status} {body}")
    expect(body["plan"]["day"] == 8 and body["plan"]["slots"] == 1, f"plan echo wrong: {body}")
    expect(body["plan"]["upgrades"] == [{"deployment_id": "dep-alpha-1", "ecosystem": "plain", "package": "libz", "version": "1.2.0"}], f"plan upgrades wrong: {body}")

    status2, raw2 = call(base, "POST", "/plans", plan_req, token=tok("ops"), key="w6-plan-1", status=201, code=None)
    body2 = json_body(raw2)
    expect(status2 == 201 and body2 == body, f"plan replay mismatch: {status2} {body2}")
    call(base, "POST", "/plans", {"day": 8, "slots": 2}, token=tok("ops"), key="w6-plan-1", status=409, code="idempotency_key_reuse")
    call(base, "POST", "/plans", {"day": 8, "slots": 2}, token=tok("ops"), key="w6-plan-dup", status=409, code="already_planned")

    _, raw = call(base, "GET", "/deployments/dep-alpha-1", token="token-team-alpha", status=200, code=None)
    dep = json_body(raw)
    expect(dep["deployment"]["packages"] == before_dep["deployment"]["packages"], f"plan changed deployment packages: {dep}")
    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-team-alpha", status=200, code=None)
    exposures = json_body(raw)
    expect(exposures == before_exp, f"plan changed exposures: {exposures}")

    status, raw = call(base, "POST", "/plans", {"day": 9, "slots": 1}, token=tok("ops"), key="w6-plan-window", status=201, code=None)
    body = json_body(raw)
    expect(body["plan"]["upgrades"] == [], f"window-ineligible plan wrong: {body}")
    status, raw = call(base, "POST", "/plans", {"day": 10, "slots": 0}, token=tok("ops"), key="w6-plan-zero", status=201, code=None)
    body = json_body(raw)
    expect(body["plan"]["upgrades"] == [], f"slots=0 plan wrong: {body}")

    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported = json_body(raw)
    plans = exported["state"]["plans"]
    expect(any(p["day"] == 8 and p["slots"] == 1 and p["upgrades"] == [{"deployment_id":"dep-alpha-1","ecosystem":"plain","package":"libz","version":"1.2.0"}] for p in plans), f"export missing plan: {plans}")
    ops_keys = exported["state"]["idempotency"].get("ops", {})
    expect("w6-plan-1" in ops_keys and ops_keys["w6-plan-1"]["status"] == 201, f"export missing plan idempotency: {ops_keys.keys()}")

    status, _, raw = http("POST", base + "/_test/import", exported, {})
    expect(status == 204, f"import failed: {status} {raw[:120]!r}")
    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported2 = json_body(raw)
    expect(exported2["state"]["plans"] == exported["state"]["plans"], f"plans not preserved by import: {exported2['state']['plans']}")
    status2, raw2 = call(base, "POST", "/plans", plan_req, token=tok("ops"), key="w6-plan-1", status=201, code=None)
    body2 = json_body(raw2)
    expect(status2 == 201 and body2["plan"]["day"] == 8, f"plan replay after import failed: {status2} {body2}")
    call(base, "POST", "/plans", {"day": 8, "slots": 2}, token=tok("ops"), key="w6-plan-1", status=409, code="idempotency_key_reuse")


def check_s2_ecosystems(base):
    check_reset(base, FIXTURE_A)
    feed = "token-feed"
    ops = "token-ops"
    scanner = "token-scanner"
    alpha = "token-team-alpha"

    # default ecosystem is plain; explicit ecosystem accepted; bad ecosystem rejected
    call(base, "POST", "/releases", {"package": "libz", "version": "1.0.0", "day": 1}, feed, "s2-rel-plain", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem": "wren", "package": "libz", "version": "1.0.0", "day": 1}, feed, "s2-rel-wren", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem": "heron", "package": "libz", "version": "1.0", "day": 1}, feed, "s2-rel-heron", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem": "crane", "package": "libz", "version": "1.0-1", "day": 1}, feed, "s2-rel-crane", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem": "nope", "package": "libz", "version": "1.0.0", "day": 1}, feed, "s2-rel-bad", status=422, code="validation_failed")

    # same name different ecosystems are distinct; same version in same ecosystem conflicts
    call(base, "POST", "/releases", {"ecosystem": "crane", "package": "libz", "version": "1.0-1", "day": 1}, feed, "s2-rel-crane-dup", status=409, code="already_released")
    # same-version written differently (heron 2.0 == 2.0.0) conflicts
    call(base, "POST", "/releases", {"ecosystem": "heron", "package": "libz", "version": "2.0", "day": 1}, feed, "s2-rel-heron-20", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem": "heron", "package": "libz", "version": "2.0.0", "day": 1}, feed, "s2-rel-heron-200", status=409, code="already_released")

    # version validation per ecosystem + >64 chars
    call(base, "POST", "/releases", {"ecosystem": "wren", "package": "badver", "version": "01.0.0", "day": 1}, feed, "s2-wren-bad", status=422, code="validation_failed")
    call(base, "POST", "/releases", {"ecosystem": "heron", "package": "badver", "version": "1.2.3.4.5.6", "day": 1}, feed, "s2-heron-bad", status=422, code="validation_failed")
    call(base, "POST", "/releases", {"ecosystem": "crane", "package": "badver", "version": "1.2.3", "day": 1}, feed, "s2-crane-badshape-ok", status=201, code=None)
    longv = "1." + "1"*63
    call(base, "POST", "/releases", {"ecosystem": "plain", "package": "longv", "version": longv, "day": 1}, feed, "s2-longv", status=422, code="validation_failed")

    # advisories: ecosystem defaults/explicit/bad; range bounds in advisory ecosystem
    adv_wren = {"advisory_id": "S2A-wren", "ecosystem": "wren", "package": "libz", "ranges": [{"introduced": "1.0.0", "fixed": "1.1.0"}], "severity": 80, "likelihood": 100, "day": 2}
    adv_plain = {"advisory_id": "S2A-plain", "package": "libz", "ranges": [{"introduced": "1.0.0", "fixed": "1.0.1"}], "severity": 50, "likelihood": 100, "day": 2}
    _, raw = call(base, "POST", "/advisories", adv_wren, feed, "s2-adv-wren", status=201, code=None)
    body = json_body(raw)
    expect(body["advisory"]["ecosystem"] == "wren" and body["advisory"]["ranges"][0]["introduced"] == "1.0.0", "wren advisory echo")
    _, raw = call(base, "POST", "/advisories", adv_plain, feed, "s2-adv-plain", status=201, code=None)
    expect(json_body(raw)["advisory"].get("ecosystem", "plain") == "plain", "plain advisory default")
    bad_adv = {**adv_plain, "advisory_id": "S2A-bad", "ecosystem": "nope"}
    call(base, "POST", "/advisories", bad_adv, feed, "s2-adv-bad-eco", status=422, code="validation_failed")
    bad_range = {**adv_plain, "advisory_id": "S2A-badr", "ecosystem": "heron", "ranges": [{"introduced": "1.0.0-rc.1", "fixed": "2.0"}]}
    call(base, "POST", "/advisories", bad_range, feed, "s2-adv-bad-range", status=422, code="validation_failed")

    # scan accepts ecosystem-tagged packages, keeps version as written, orders by (ecosystem,package)
    call(base, "POST", "/deployments/dep-alpha-1/scans", {
        "day": 2,
        "packages": [
            {"ecosystem": "wren", "package": "libz", "version": "1.0.0"},
            {"package": "libz", "version": "1.0.0"},
            {"ecosystem": "heron", "package": "libz", "version": "2.0.0"},
        ],
    }, scanner, "s2-scan-1", status=200, code=None)
    _, raw = call(base, "GET", "/deployments/dep-alpha-1", token=alpha, status=200, code=None)
    dep = json_body(raw)["deployment"]
    expect(dep["packages"] == [
        {"ecosystem": "heron", "package": "libz", "version": "2.0.0"},
        {"ecosystem": "plain", "package": "libz", "version": "1.0.0"},
        {"ecosystem": "wren", "package": "libz", "version": "1.0.0"},
    ], f"deployment package order/echo wrong: {dep['packages']}")

    # exposures: distinct by ecosystem, heron same-version written differently matches (2.0.0 scan vs 2.0 release/advisory context), ecosystem filter
    call(base, "POST", "/advisories", {"advisory_id": "S2A-heron", "ecosystem": "heron", "package": "libz", "ranges": [{"introduced": "1.0", "fixed": "2.1"}], "severity": 70, "likelihood": 100, "day": 2}, feed, "s2-adv-heron", status=201, code=None)
    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token=alpha, status=200, code=None)
    exps = json_body(raw)["exposures"]
    keys = [(e["ecosystem"], e["package"], e["advisory_id"], e["version"]) for e in exps]
    expect(("plain","libz","S2A-plain","1.0.0") in keys, f"plain exposure missing: {keys}")
    expect(("wren","libz","S2A-wren","1.0.0") in keys, f"wren exposure missing: {keys}")
    expect(("heron","libz","S2A-heron","2.0.0") in keys, f"heron exposure missing (same-version match): {keys}")
    # ecosystem filter
    _, raw = call(base, "GET", "/exposures?ecosystem=wren", token=ops, status=200, code=None)
    wren_only = json_body(raw)["exposures"]
    expect(all(e["ecosystem"] == "wren" for e in wren_only) and any(e["advisory_id"] == "S2A-wren" for e in wren_only), f"ecosystem filter wrong: {wren_only}")
    call(base, "GET", "/exposures?ecosystem=nope", token=ops, status=422, code="validation_failed")

    # duplicate scan package in same ecosystem rejected; same package different ecosystem accepted
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 3, "packages": [{"ecosystem":"wren","package":"libz","version":"1.0.0"},{"ecosystem":"wren","package":"libz","version":"1.0.0"}]}, scanner, "s2-scan-dup", status=422, code="validation_failed")

    # plan carries ecosystem
    call(base, "POST", "/releases", {"ecosystem": "wren", "package": "libz", "version": "1.1.0", "day": 3}, feed, "s2-rel-wren-fix", status=201, code=None)
    _, raw = call(base, "POST", "/plans", {"day": 8, "slots": 5}, ops, "s2-plan-1", status=201, code=None) # day 8 in window (8%7==1)
    plan = json_body(raw)["plan"]
    ups = plan["upgrades"]
    expect(any(u["ecosystem"] == "wren" and u["package"] == "libz" and u["version"] == "1.1.0" for u in ups), f"plan missing wren upgrade: {ups}")
    expect(all("ecosystem" in u for u in ups), f"plan upgrade missing ecosystem: {ups}")

    # import preserves ecosystem fields (round trip via export/import)
    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported = json_body(raw)
    rels = exported["state"]["releases"]
    expect(any(r.get("ecosystem") == "wren" and r["package"] == "libz" and r["version"] == "1.0.0" for r in rels), "export missing wren release")
    status, _, raw2 = http("POST", base + "/_test/import", exported, {})
    expect(status == 204, f"import failed: {status} {raw2[:120]!r}")
    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported2 = json_body(raw)
    expect(exported2["state"]["releases"] == exported["state"]["releases"], "release ecosystem not preserved by import")
    expect(exported2["state"]["advisories"] == exported["state"]["advisories"], "advisory ecosystem not preserved by import")
    expect(exported2["state"]["exposures"] == exported["state"]["exposures"], "exposure ecosystem not preserved by import")


def check_s2_yanks_freezes(base):
    check_reset(base, FIXTURE_A)
    feed = "token-feed"; ops = "token-ops"; scanner = "token-scanner"; alpha = "token-team-alpha"; beta = "token-team-beta"

    # setup releases/advisory/scan
    call(base, "POST", "/releases", {"ecosystem":"wren","package":"libz","version":"1.0.0","day":0}, feed, "s3-rel-100", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":0}, feed, "s3-rel-110", status=201, code=None)
    call(base, "POST", "/releases", {"ecosystem":"wren","package":"libz","version":"1.2.0","day":0}, feed, "s3-rel-120", status=201, code=None)
    call(base, "POST", "/advisories", {"advisory_id":"A-yank","ecosystem":"wren","package":"libz","ranges":[{"introduced":None,"fixed":"1.1.0"}],"severity":80,"likelihood":100,"day":1}, feed, "s3-adv-yank", status=201, code=None)
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day":1,"packages":[{"ecosystem":"wren","package":"libz","version":"1.0.0"}]}, scanner, "s3-scan-a", status=200, code=None)

    # yank validations/auth
    call(base, "POST", "/yanks", {"ecosystem":"nope","package":"libz","version":"1.1.0","day":2}, feed, "s3-yank-badeco", status=422, code="validation_failed")
    call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"9.9.9","day":2}, feed, "s3-yank-unknown", status=409, code="unknown_release")
    call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, ops, "s3-yank-role", status=403, code="forbidden")

    # yank success: response names release as it was released (same text)
    status, raw = call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, feed, "s3-yank-1", status=200, code=None)
    body = json_body(raw)
    expect(body["yank"] == {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, f"yank body wrong: {body}")
    # replay same key same body
    status, raw2 = call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, feed, "s3-yank-1", status=200, code=None)
    expect(raw2 == raw, "yank replay differs")
    # same key different body
    call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.2.0","day":2}, feed, "s3-yank-1", status=409, code="idempotency_key_reuse")
    # already yanked
    call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, feed, "s3-yank-1b", status=409, code="already_yanked")

    # scan may still report a yanked release
    _, raw = call(base, "POST", "/deployments/dep-alpha-1/scans", {"day":3,"packages":[{"ecosystem":"wren","package":"libz","version":"1.1.0"}]}, scanner, "s3-scan-yanked", status=200, code=None)
    dep = json_body(raw)["deployment"]
    expect(any(p["ecosystem"]=="wren" and p["version"]=="1.1.0" for p in dep["packages"]), f"scan rejected yanked release: {dep}")
    # restore vulnerable version so exposure is open for plan check
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day":3,"packages":[{"ecosystem":"wren","package":"libz","version":"1.0.0"}]}, scanner, "s3-scan-restore", status=200, code=None)

    # plan excludes yanked target (1.1.0 yanked) and picks 1.2.0
    _, raw = call(base, "POST", "/plans", {"day":8,"slots":2}, ops, "s3-plan-yank", status=201, code=None) # day8 window ok
    ups = json_body(raw)["plan"]["upgrades"]
    expect(any(u["ecosystem"]=="wren" and u["package"]=="libz" and u["version"]=="1.2.0" for u in ups), f"plan should pick non-yanked 1.2.0: {ups}")
    expect(not any(u["version"]=="1.1.0" for u in ups), f"plan chose yanked version: {ups}")

    # freeze validations (use day 8 = current highest_day)
    call(base, "POST", "/freezes", {"deployment_id":"dep-alpha-1","from":8,"until":9,"day":8}, feed, "s3-fr-role", status=403, code="forbidden")
    call(base, "POST", "/freezes", {"deployment_id":"missing","from":8,"until":9,"day":8}, ops, "s3-fr-missing", status=404, code="not_found")
    call(base, "POST", "/freezes", {"deployment_id":"dep-alpha-1","from":8,"until":9,"day":8}, beta, "s3-fr-other", status=404, code="not_found")
    call(base, "POST", "/freezes", {"deployment_id":"dep-alpha-1","from":7,"until":9,"day":8}, ops, "s3-fr-fromltday", status=422, code="validation_failed")
    call(base, "POST", "/freezes", {"deployment_id":"dep-alpha-1","from":9,"until":8,"day":8}, ops, "s3-fr-until", status=422, code="validation_failed")

    # freeze success + idempotency + replay
    freeze_body = {"deployment_id":"dep-alpha-1","from":9,"until":10,"day":8}
    status, raw = call(base, "POST", "/freezes", freeze_body, alpha, "s3-fr-1", status=201, code=None)
    expect(json_body(raw)["freeze"] == freeze_body, f"freeze body wrong: {raw!r}")
    status, raw2 = call(base, "POST", "/freezes", freeze_body, alpha, "s3-fr-1", status=201, code=None)
    expect(raw2 == raw, "freeze replay differs")
    call(base, "POST", "/freezes", {**freeze_body, "until": 11}, alpha, "s3-fr-1", status=409, code="idempotency_key_reuse")

    # frozen day excludes upgrades (day 9 is in window but frozen). day 8 not frozen (freeze from 9) but we already planned day 8 above? use day 11 not frozen/window? dep-alpha windows [1,3,5]; 9%7=2 not in window; choose window day 15? easier set new window / use ops.
    call(base, "POST", "/deployments/dep-alpha-1/changes", {"day":8,"windows":[0,1,2,3,4,5,6]}, ops, "s3-win-all", status=200, code=None)
    # reset exposure by scanning vulnerable version again
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day":8,"packages":[{"ecosystem":"wren","package":"libz","version":"1.0.0"}]}, scanner, "s3-scan-reset", status=200, code=None)
    _, raw = call(base, "POST", "/plans", {"day":9,"slots":2}, ops, "s3-plan-frozen", status=201, code=None)
    expect(json_body(raw)["plan"]["upgrades"] == [], f"frozen day should produce no upgrades: {json_body(raw)}")
    _, raw = call(base, "POST", "/plans", {"day":11,"slots":2}, ops, "s3-plan-unfrozen", status=201, code=None)
    ups = json_body(raw)["plan"]["upgrades"]
    expect(any(u["deployment_id"]=="dep-alpha-1" and u["version"]=="1.2.0" for u in ups), f"unfrozen day should plan: {ups}")

    # export/import preserves yanks and freezes
    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported = json_body(raw)
    st = exported["state"]
    expect(any(y["package"]=="libz" and y["version"]=="1.1.0" and y.get("ecosystem")=="wren" for y in st.get("yanks",[])), "export missing yank")
    expect(any(f["deployment_id"]=="dep-alpha-1" and f["from"]==9 and f["until"]==10 for f in st.get("freezes",[])), "export missing freeze")
    status, _, raw2 = http("POST", base + "/_test/import", exported, {})
    expect(status == 204, f"import failed: {status} {raw2[:200]!r}")
    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported2 = json_body(raw)
    expect(exported2["state"].get("yanks") == st.get("yanks"), "yanks not preserved")
    expect(exported2["state"].get("freezes") == st.get("freezes"), "freezes not preserved")
    # replay preserved after import (same key+body as original yank)
    status, raw3 = call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, feed, "s3-yank-1", status=200, code=None)
    expect(json_body(raw3)["yank"]["version"] == "1.1.0", "yank replay not preserved after import")
    call(base, "POST", "/yanks", {"ecosystem":"wren","package":"libz","version":"1.2.0","day":2}, feed, "s3-yank-1", status=409, code="idempotency_key_reuse")


def check_s3_requires_via(base):
    t1, t2 = "tok-team-a-" + "a" * 20, "tok-team-b-" + "b" * 20
    feed, scanner, ops = "tok-feed-" + "f" * 20, "tok-scan-" + "s" * 20, "tok-ops-" + "o" * 20
    fixture = {
        "teams": [{"team_id": "alpha", "token": t1}, {"team_id": "beta", "token": t2}],
        "deployments": [
            {"deployment_id": "dep-1", "team_id": "alpha", "criticality": 3, "windows": [1, 2, 3, 4, 5, 6]},
        ],
        "feed_token": feed, "scanner_token": scanner, "ops_token": ops,
    }
    check_reset(base, fixture)

    # release without requires => requires []
    status, raw = call(base, "POST", "/releases", {"ecosystem":"wren","package":"libz","version":"1.0.0","day":0}, token=feed, key="s3r-libz-100", status=201, code=None)
    b = json_body(raw)
    expect(b["release"]["requires"] == [], f"missing requires defaults to []: {b}")

    # requires validation: unknown fields, own package, duplicate, bad range, >10
    bads = [
        ({"ecosystem":"wren","package":"api","version":"1.0.0","day":1,"requires":[{"package":"libz","range":{},"x":1}]}, "unknown req field"),
        ({"ecosystem":"wren","package":"api","version":"1.0.0","day":1,"requires":[{"package":"api","range":{}}]}, "self req"),
        ({"ecosystem":"wren","package":"api","version":"1.0.0","day":1,"requires":[{"package":"libz","range":{}},{"package":"libz","range":{}}]}, "dup req"),
        ({"ecosystem":"wren","package":"api","version":"1.0.0","day":1,"requires":[{"package":"libz","range":{"introduced":"x"}}]}, "bad range"),
        ({"ecosystem":"wren","package":"api","version":"1.0.0","day":1,"requires":[{"package":f"p{i}","range":{}} for i in range(11)]}, "too many reqs"),
    ]
    for i, (body, label) in enumerate(bads):
        call(base, "POST", "/releases", body, token=feed, key=f"s3r-bad-{i}", status=422, code="validation_failed")

    # release with requires (package need not exist yet); range in ecosystem order
    status, raw = call(base, "POST", "/releases", {
        "ecosystem":"wren","package":"api","version":"2.0.0","day":1,
        "requires":[{"package":"libz","range":{"introduced":"1.0.0","fixed":"2.0.0"}}]
    }, token=feed, key="s3r-api-200", status=201, code=None)
    b = json_body(raw)
    expect(b["release"]["requires"] == [{"package":"libz","range":{"introduced":"1.0.0","fixed":"2.0.0"}}], f"requires echoed: {b}")

    # worker requires libz too
    call(base, "POST", "/releases", {
        "ecosystem":"wren","package":"worker","version":"2.0.0","day":1,
        "requires":[{"package":"libz","range":{"introduced":"1.0.0","fixed":"2.0.0"}}]
    }, token=feed, key="s3r-worker-200", status=201, code=None)

    call(base, "POST", "/releases", {"ecosystem":"wren","package":"libz","version":"1.1.0","day":2}, token=feed, key="s3r-libz-110", status=201, code=None)
    call(base, "POST", "/advisories", {
        "advisory_id":"ADV-VIA","ecosystem":"wren","package":"libz",
        "ranges":[{"introduced":"1.0.0","fixed":"2.0.0"}],"severity":80,"likelihood":50,"day":2
    }, token=feed, key="s3a-via", status=201, code=None)

    scan = {"day":2,"packages":[
        {"ecosystem":"wren","package":"api","version":"2.0.0"},
        {"ecosystem":"wren","package":"worker","version":"2.0.0"},
        {"ecosystem":"wren","package":"libz","version":"1.1.0"},
    ]}
    call(base, "POST", "/deployments/dep-1/scans", scan, token=scanner, key="s3-via-1", status=200, code=None)

    status, _, raw = http("GET", base + "/exposures?deployment_id=dep-1", headers={"Authorization":"Bearer " + ops})
    expect(status == 200, f"exposures: {status} {raw[:200]!r}")
    b = json_body(raw)
    exps = b["exposures"]
    expect(len(exps) == 1, f"one exposure expected: {b}")
    e = exps[0]
    expect(e["package"] == "libz" and e["ecosystem"] == "wren", f"exposure identity: {e}")
    expect(e["via"] == ["api","worker"], f"via top-level package names sorted: {e}")

    # top-level package itself: advisory on api when api has no incoming requires -> via includes api
    call(base, "POST", "/advisories", {
        "advisory_id":"ADV-API","ecosystem":"wren","package":"api",
        "ranges":[{"introduced":"2.0.0","fixed":"2.1.0"}],"severity":10,"likelihood":10,"day":2
    }, token=feed, key="s3a-api", status=201, code=None)
    status, _, raw = http("GET", base + "/exposures?deployment_id=dep-1", headers={"Authorization":"Bearer " + ops})
    expect(status == 200, f"exposures2: {status} {raw[:200]!r}")
    by_adv = {x["advisory_id"]: x for x in json_body(raw)["exposures"]}
    expect(by_adv["ADV-API"]["via"] == ["api"], f"self top-level via: {by_adv.get('ADV-API')}")
    expect(by_adv["ADV-VIA"]["via"] == ["api","worker"], f"libz via preserved: {by_adv.get('ADV-VIA')}")


def check_s3_planning_rules(base):
    feed, scanner, ops = "tok-feed-" + "f" * 20, "tok-scan-" + "s" * 20, "tok-ops-" + "o" * 20
    t1 = "tok-team-a-" + "a" * 20
    fixture = {
        "teams": [{"team_id": "alpha", "token": t1}],
        "deployments": [
            {"deployment_id": "dep-1", "team_id": "alpha", "criticality": 3, "windows": [1, 2, 3, 4, 5, 6]},
        ],
        "feed_token": feed, "scanner_token": scanner, "ops_token": ops,
    }
    check_reset(base, fixture)

    # Base releases at 1.0.0
    for pkg in ["libz", "api", "worker"]:
        call(base, "POST", "/releases", {"package": pkg, "version": "1.0.0", "day": 0}, token=feed, key=f"s3p-r-{pkg}-100", status=201, code=None)

    # api/worker 1.0.0 require libz below 1.1.0
    for pkg in ["api", "worker"]:
        call(base, "POST", "/releases", {
            "package": pkg, "version": "1.0.1", "day": 0,
            "requires":[{"package":"libz","range":{"introduced":"0.0.0","fixed":"1.1.0"}}]
        }, token=feed, key=f"s3p-r-{pkg}-101", status=201, code=None)

    # fixed-side releases
    call(base, "POST", "/releases", {
        "package": "api", "version": "2.0.0", "day": 0,
        "requires":[{"package":"libz","range":{"introduced":"1.1.0","fixed":None}}]
    }, token=feed, key="s3p-r-api-200", status=201, code=None)
    call(base, "POST", "/releases", {
        "package": "worker", "version": "2.0.0", "day": 0,
        "requires":[{"package":"libz","range":{"introduced":"1.1.0","fixed":"2.0.0"}}]
    }, token=feed, key="s3p-r-worker-200", status=201, code=None)
    call(base, "POST", "/releases", {"package":"libz","version":"1.1.0","day":0}, token=feed, key="s3p-r-libz-110", status=201, code=None)
    call(base, "POST", "/releases", {"package":"libz","version":"2.0.0","day":0}, token=feed, key="s3p-r-libz-200", status=201, code=None)

    call(base, "POST", "/advisories", {
        "advisory_id":"ADV-LIBZ","package":"libz",
        "ranges":[{"introduced":"0.0.0","fixed":"1.1.0"}],
        "severity":90,"likelihood":100,"day":1
    }, token=feed, key="s3p-adv-libz", status=201, code=None)

    scan = {"day":1,"packages":[
        {"package":"api","version":"1.0.1"},
        {"package":"worker","version":"1.0.1"},
        {"package":"libz","version":"1.0.0"},
    ]}
    call(base, "POST", "/deployments/dep-1/scans", scan, token=scanner, key="s3p-scan-1", status=200, code=None)

    # With 2 slots no valid set fits (need api+worker+libz together) => empty
    status, raw = call(base, "POST", "/plans", {"day":1,"slots":2}, token=ops, key="s3p-plan-2", status=201, code=None)
    body = json_body(raw)
    expect(body["plan"]["upgrades"] == [], f"slots=2 should be empty due to rule3/rule4: {body}")

    # With 3 slots the joint set closes exposure (libz 1.1.0, not 2.0.0 which breaks worker)
    status, raw = call(base, "POST", "/plans", {"day":2,"slots":3}, token=ops, key="s3p-plan-3", status=201, code=None)
    body = json_body(raw)
    ups = body["plan"]["upgrades"]
    expect(len(ups) == 3, f"expected 3 upgrades: {body}")
    got = {(u["ecosystem"], u["package"]): u["version"] for u in ups}
    expect(got.get(("plain","api")) == "2.0.0", f"api should upgrade to 2.0.0: {body}")
    expect(got.get(("plain","worker")) == "2.0.0", f"worker should upgrade to 2.0.0: {body}")
    expect(got.get(("plain","libz")) == "1.1.0", f"libz must be 1.1.0 (2.0.0 breaks worker): {body}")


def check_s3_stage2_import(base):
    # Build a stage-2-shaped export (no requires, no as_of_floor/deployment_initial).
    stage2_doc = {
        "format": "exposure-stage1-export",
        "version": 1,
        "state": {
            "teams": [{"team_id": "t1", "token": "team-t1"}],
            "deployments": [{"deployment_id": "dep-1", "team_id": "t1", "criticality": 3, "windows": [1, 2]}],
            "tokens": {"feed": "feed-t", "scanner": "scan-t", "ops": "ops-t"},
            "highest_day": 5,
            "releases": [{"ecosystem": "wren", "package": "lib", "version": "1.2.3", "day": 1}],
            "advisories": [],
            "scans": [{"deployment_id": "dep-1", "day": 2, "packages": [{"ecosystem": "wren", "package": "lib", "version": "1.2.3"}]}],
            "changes": [],
            "plans": [],
            "exposures": [],
            "yanks": [],
            "freezes": [],
            "token_history": ["feed-t", "ops-t", "scan-t", "team-t1"],
            "new_tokens": [],
            "idempotency": {
                "feed": {
                    "rel-1": {
                        "path": "releases",
                        "body": "{\"day\":1,\"ecosystem\":\"wren\",\"package\":\"lib\",\"version\":\"1.2.3\"}",
                        "status": 201,
                        "response": {"release": {"ecosystem": "wren", "package": "lib", "version": "1.2.3", "day": 1}}
                    }
                }
            }
        }
    }
    status, _, raw = http("POST", base + "/_test/import", stage2_doc)
    expect(status == 204, f"stage-2 import -> {status} {raw[:200]!r}")

    # as_of floor: after stage-2 import, as_of must be >= highest day recorded (5).
    for path in ["/exposures?as_of=4", "/summary?as_of=4", "/deployments/dep-1?as_of=4"]:
        status, _, raw = http("GET", base + path, headers={'Authorization': 'Bearer ops-t'})
        expect(status == 422, f"{path} floor -> {status} {raw[:200]!r}")
        body = json.loads(raw)
        expect(body["error"]["code"] == "validation_failed", f"{path} floor code {body!r}")

    # as_of == highest_day is allowed
    status, _, raw = http("GET", base + "/exposures?as_of=5", headers={'Authorization': 'Bearer ops-t'})
    expect(status == 200, f"as_of=5 exposures -> {status}")
    expect(json.loads(raw)["exposures"] == [], "as_of=5 exposures body")
    status, _, raw = http("GET", base + "/summary?as_of=5", headers={'Authorization': 'Bearer ops-t'})
    expect(status == 200, f"as_of=5 summary -> {status}")
    expect(json.loads(raw)["day"] == 5, "as_of=5 summary day")
    status, _, raw = http("GET", base + "/deployments/dep-1?as_of=5", headers={'Authorization': 'Bearer ops-t'})
    expect(status == 200, f"as_of=5 deployment -> {status}")
    dep = json.loads(raw)["deployment"]
    expect(dep["last_scan_day"] == 2, f"as_of=5 deployment last_scan_day {dep!r}")
    expect(dep["packages"] == [{"ecosystem": "wren", "package": "lib", "version": "1.2.3"}], f"as_of=5 packages {dep!r}")

    # Quarter/day continues from export: highest_day preserved; stale day rejected.
    status, _, raw = http("POST", base + "/releases",
                          {"ecosystem": "wren", "package": "lib2", "version": "1.0.0", "day": 4},
                          headers={"Authorization": "Bearer feed-t", "Idempotency-Key": "stale-1"})
    expect(status == 409, f"stale after import -> {status} {raw[:200]!r}")
    expect(json.loads(raw)["error"]["code"] == "stale_time", "stale after import code")

    # A response completed before export is repeated exactly as it was.
    status, _, raw = http("POST", base + "/releases",
                          {"ecosystem": "wren", "package": "lib", "version": "1.2.3", "day": 1},
                          headers={"Authorization": "Bearer feed-t", "Idempotency-Key": "rel-1"})
    expect(status == 201, f"replay after import -> {status} {raw[:200]!r}")
    expect(json.loads(raw) == {"release": {"ecosystem": "wren", "package": "lib", "version": "1.2.3", "day": 1}},
           f"replay after import body {raw[:200]!r}")

    # Imported stage-2 releases keep ecosystem and require nothing.
    st = export_state(base)
    rel = st["releases"][0]
    expect(rel["ecosystem"] == "wren", f"imported ecosystem {rel!r}")
    expect(rel.get("requires", []) == [], f"imported requires {rel!r}")
    expect(st["highest_day"] == 5, f"imported highest_day {st['highest_day']!r}")
    expect(st.get("as_of_floor") == 5, f"imported as_of_floor {st.get('as_of_floor')!r}")

    # Stage-1-shaped import (no yanks/freezes/as_of_floor) remains compatible: no floor imposed.
    stage1_doc = {
        "format": "exposure-stage1-export",
        "version": 1,
        "state": {
            "teams": [{"team_id": "t1", "token": "team-t1"}],
            "deployments": [{"deployment_id": "dep-1", "team_id": "t1", "criticality": 3, "windows": [1, 2]}],
            "tokens": {"feed": "feed-t", "scanner": "scan-t", "ops": "ops-t"},
            "highest_day": 3,
            "releases": [{"ecosystem": "plain", "package": "lib", "version": "1.0.0", "day": 1}],
            "advisories": [],
            "scans": [{"deployment_id": "dep-1", "day": 2, "packages": [{"package": "lib", "version": "1.0.0"}]}],
            "changes": [],
            "plans": [],
            "exposures": [],
            "token_history": ["feed-t", "ops-t", "scan-t", "team-t1"],
            "new_tokens": [],
            "idempotency": {}
        }
    }
    status, _, raw = http("POST", base + "/_test/import", stage1_doc)
    expect(status == 204, f"stage-1 import -> {status} {raw[:200]!r}")
    status, _, raw = http("GET", base + "/summary?as_of=0", headers={'Authorization': 'Bearer ops-t'})
    expect(status == 200 and json.loads(raw)["day"] == 0, f"stage-1 as_of=0 {status} {raw[:120]!r}")
    status, _, raw = http("GET", base + "/summary?as_of=3", headers={'Authorization': 'Bearer ops-t'})
    expect(status == 200 and json.loads(raw)["day"] == 3, f"stage-1 as_of=3 {status} {raw[:120]!r}")


def check_s3_as_of(base):
    feed, scanner, ops = "tok-feed-" + "f" * 20, "tok-scan-" + "s" * 20, "tok-ops-" + "o" * 20
    t1 = "tok-team-a-" + "a" * 20
    fixture = {
        "teams": [{"team_id": "alpha", "token": t1}],
        "deployments": [
            {"deployment_id": "dep-1", "team_id": "alpha", "criticality": 3, "windows": [1, 2, 3, 4, 5, 6]},
        ],
        "feed_token": feed, "scanner_token": scanner, "ops_token": ops,
    }
    check_reset(base, fixture)

    call(base, "POST", "/releases", {"package":"libz","version":"1.0.0","day":0}, token=feed, key="s4r1", status=201, code=None)
    call(base, "POST", "/releases", {"package":"libz","version":"1.1.0","day":1}, token=feed, key="s4r2", status=201, code=None)
    call(base, "POST", "/advisories", {
        "advisory_id":"A1","package":"libz","ranges":[{"introduced":"0.0.0","fixed":"1.1.0"}],
        "severity":80,"likelihood":100,"day":1
    }, token=feed, key="s4a1", status=201, code=None)
    call(base, "POST", "/deployments/dep-1/scans", {"day":1,"packages":[{"package":"libz","version":"1.0.0"}]}, token=scanner, key="s4s1", status=200, code=None)
    # fix on day 2
    call(base, "POST", "/deployments/dep-1/scans", {"day":2,"packages":[{"package":"libz","version":"1.1.0"}]}, token=scanner, key="s4s2", status=200, code=None)

    # as_of validation after limit/after
    call(base, "GET", "/exposures?limit=bad&as_of=nope", token=ops, status=422, code="validation_failed")
    call(base, "GET", "/exposures?after=bad&as_of=nope", token=ops, status=422, code="validation_failed")
    call(base, "GET", "/exposures?as_of=-1", token=ops, status=422, code="validation_failed")
    call(base, "GET", "/exposures?as_of=999", token=ops, status=422, code="validation_failed")

    status, _, raw = http("GET", base + "/exposures?as_of=1", headers={"Authorization":"Bearer " + ops})
    expect(status == 200, f"as_of exposures: {status} {raw[:200]!r}")
    b = json_body(raw)
    expect(len(b["exposures"]) == 1, f"as_of=1 should show open exposure: {b}")
    e = b["exposures"][0]
    expect(e["version"] == "1.0.0" and e["advisory_id"] == "A1", f"as_of exposure wrong: {e}")
    expect(e["exploited"] is False and e["overdue"] is False, f"as_of flags wrong: {e}")

    status, _, raw = http("GET", base + "/exposures?as_of=2", headers={"Authorization":"Bearer " + ops})
    expect(status == 200, f"as_of exposures day2: {status}")
    b = json_body(raw)
    expect(len(b["exposures"]) == 0, f"as_of=2 should be closed: {b}")

    status, _, raw = http("GET", base + "/summary?as_of=1", headers={"Authorization":"Bearer " + ops})
    expect(status == 200, f"summary as_of 1: {status}")
    s1 = json_body(raw)
    expect(s1["day"] == 1 and s1["open_exposures"] == 1, f"summary as_of=1 wrong: {s1}")
    status, _, raw = http("GET", base + "/summary?as_of=2", headers={"Authorization":"Bearer " + ops})
    s2 = json_body(raw)
    expect(s2["day"] == 2 and s2["open_exposures"] == 0, f"summary as_of=2 wrong: {s2}")

    # deployment as_of
    call(base, "POST", "/deployments/dep-1/changes", {"day":2,"criticality":5}, token=ops, key="s4chg", status=200, code=None)
    status, _, raw = http("GET", base + "/deployments/dep-1?as_of=1", headers={"Authorization":"Bearer " + ops})
    d1 = json_body(raw)["deployment"]
    expect(d1["criticality"] == 3, f"deployment as_of=1 criticality wrong: {d1}")
    expect(d1["last_scan_day"] == 1 and len(d1["packages"]) == 1 and d1["packages"][0]["version"] == "1.0.0", f"deployment as_of=1 scan wrong: {d1}")
    status, _, raw = http("GET", base + "/deployments/dep-1?as_of=2", headers={"Authorization":"Bearer " + ops})
    d2 = json_body(raw)["deployment"]
    expect(d2["criticality"] == 5, f"deployment as_of=2 criticality wrong: {d2}")
    expect(d2["last_scan_day"] == 2 and d2["packages"][0]["version"] == "1.1.0", f"deployment as_of=2 scan wrong: {d2}")


def check_s2_dashboard_and_import_compat(base):
    check_reset(base, FIXTURE_A)

    # Stage-1-shaped export document (S2/S3 compat) (no ecosystem/yanks/freezes keys in state objects)
    stage1_export = {
        "format": "exposure-stage1-export",
        "version": 1,
        "state": {
            "teams": [
                {"team_id": "team-alpha", "token": "token-team-alpha"},
                {"team_id": "team-beta", "token": "token-team-beta"},
            ],
            "deployments": [
                {"deployment_id": "dep-alpha-1", "team_id": "team-alpha", "criticality": 3, "windows": [1, 3]},
            ],
            "tokens": {"feed": "token-feed", "scanner": "token-scanner", "ops": "token-ops"},
            "highest_day": 4,
            "releases": [
                {"package": "libc", "version": "1.0.0", "day": 1},
                {"package": "libc", "version": "1.1.0", "day": 2},
            ],
            "advisories": [
                {"advisory_id": "ADV-1", "package": "libc", "ranges": [{"introduced": "1.0.0", "fixed": "1.1.0"}], "severity": 90, "likelihood": 500, "published_day": 3, "exploited_day": None},
            ],
            "scans": [
                {"deployment_id": "dep-alpha-1", "day": 2, "packages": [{"package": "libc", "version": "1.0.0"}]},
            ],
            "changes": [],
            "plans": [
                {"day": 4, "slots": 5, "upgrades": [{"deployment_id": "dep-alpha-1", "package": "libc", "version": "1.1.0"}]},
            ],
            "exposures": [
                {"deployment_id": "dep-alpha-1", "advisory_id": "ADV-1", "package": "libc", "version": "1.0.0", "opened_day": 2, "fix_by": 9, "exploited": False, "overdue": False}
            ],
            "token_history": ["token-feed", "token-scanner", "token-ops", "token-team-alpha", "token-team-beta"],
            "new_tokens": [],
            "idempotency": {
                "feed": {
                    "rel-1": {"path": "releases", "body": json.dumps({"package": "libc", "version": "1.0.0", "day": 1}, sort_keys=True, separators=(',', ':')), "status": 201, "response": {"release": {"package": "libc", "version": "1.0.0", "day": 1}}},
                }
            },
        },
    }

    status, _, _ = http("POST", base + "/_test/import", body=stage1_export)
    expect(status == 204, f"stage-1-shaped import expected 204 got {status}")

    # quarter continues / idempotency replay preserved: same caller+key+body returns stored response exactly
    status, raw = call(base, "POST", "/releases", {"package": "libc", "version": "1.0.0", "day": 1}, token="token-feed", key="rel-1", status=201, code=None)
    body = json_body(raw)
    expect(body == {"release": {"package": "libc", "version": "1.0.0", "day": 1}}, f"imported replay changed: {body}")

    # ecosystem defaults to plain in imported state
    status, raw = call(base, "GET", "/advisories/ADV-1", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["advisory"]["ecosystem"] == "plain", f"imported advisory not plain: {body}")
    status, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["exposures"][0]["ecosystem"] == "plain", f"imported exposure not plain: {body}")

    # quarter continued from export (highest_day=4) => stale day rejected
    call(base, "POST", "/releases", {"package": "libc", "version": "1.2.0", "day": 3}, token="token-feed", key="rel-stale", status=409, code="stale_time")

    # dashboard served by service, no auth
    status, headers, raw = http("GET", base + "/dashboard")
    expect(status == 200, f"dashboard status {status}")
    ctype = headers.get("Content-Type", "")
    expect(ctype.startswith("text/html"), f"dashboard content-type {ctype!r}")
    html = raw.decode("utf-8")
    for needle in [
        'data-testid="dashboard-token"',
        'data-testid="dashboard-open"',
        'data-testid="dashboard-refresh"',
        'data-testid="dashboard-error"',
        'data-testid="exposures-ecosystem"',
        '<option value="">',
        '<option value="plain">plain</option>',
        '<option value="wren">wren</option>',
        '<option value="heron">heron</option>',
        '<option value="crane">crane</option>',
    ]:
        expect(needle in html, f"dashboard missing {needle}")
    # no external resource loads
    expect('src="http' not in html and "src='http" not in html, "dashboard loads external script")
    expect('href="http' not in html and "href='http" not in html, "dashboard loads external resource")
    expect('<link ' not in html.lower(), "dashboard has external link tag")
    # initial markup must not include summary/exposure data-testid elements before open
    for forbidden in ['data-testid="summary-day"', 'data-testid="summary-open-exposures"', 'data-testid="exposures"', 'data-testid="exposure-']:
        expect(forbidden not in html, f"dashboard shows fleet data before open: {forbidden}")


def check_wi7_import_export(base):
    check_reset(base, FIXTURE_A)

    def tok(role):
        return FIXTURE_A[role + "_token"]

    call(base, "POST", "/releases", {"package": "openssl", "version": "1.0.0", "day": 1}, token=tok("feed"), key="w7-rel-1", status=201, code=None)
    call(base, "POST", "/releases", {"package": "openssl", "version": "1.0.2", "day": 1}, token=tok("feed"), key="w7-rel-2", status=201, code=None)
    call(base, "POST", "/advisories",
         {"advisory_id": "adv-7", "package": "openssl", "ranges": [{"introduced": "1.0.0", "fixed": "1.0.2"}],
          "severity": 95, "likelihood": 500, "day": 2},
         token=tok("feed"), key="w7-adv-1", status=201, code=None)
    call(base, "POST", "/deployments/dep-alpha-1/scans",
         {"day": 3, "packages": [{"package": "openssl", "version": "1.0.0"}]},
         token=tok("scanner"), key="w7-scan-1", status=200, code=None)
    call(base, "POST", "/deployments/dep-alpha-1/changes", {"day": 4, "criticality": 4}, token=tok("ops"), key="w7-chg-1", status=200, code=None)
    call(base, "POST", "/tokens", {"role": "feed", "token": "feed-w7", "day": 5}, token=tok("ops"), key="w7-rot-1", status=200, code=None)
    call(base, "POST", "/plans", {"day": 8, "slots": 1}, token=tok("ops"), key="w7-plan-1", status=201, code=None)

    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported = json_body(raw)
    expect(exported.get("format") == "exposure-stage1-export" and exported.get("version") == 1, f"export envelope wrong: {exported.keys()}")

    check_reset(base, FIXTURE_B)
    status, _, raw = http("POST", base + "/_test/import", exported, {})
    expect(status == 204, f"import failed: {status} {raw[:160]!r}")

    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    exported2 = json_body(raw)
    expect(exported2["state"] == exported["state"], "import did not restore exported state")

    _, raw = call(base, "GET", "/summary", token="token-ops", status=200, code=None)
    summary = json_body(raw)
    expect(summary["open_exposures"] == 1 and summary["day"] == 8, f"summary after import wrong: {summary}")

    # replay preserved after import (same caller+key+same body => same 201 body)
    call(base, "POST", "/plans", {"day": 8, "slots": 1}, token=tok("ops"), key="w7-plan-1", status=201, code=None)
    call(base, "POST", "/plans", {"day": 8, "slots": 2}, token=tok("ops"), key="w7-plan-1", status=409, code="idempotency_key_reuse")
    call(base, "POST", "/plans", {"day": 8, "slots": 2}, token=tok("ops"), key="w7-plan-dup", status=409, code="already_planned")

    bad_cases = [
        None,
        [],
        {},
        {"format": "wrong", "version": 1, "state": exported["state"]},
        {"format": "exposure-stage1-export", "version": 2, "state": exported["state"]},
        {"format": "exposure-stage1-export", "version": 1},
        {"format": "exposure-stage1-export", "version": 1, "state": exported["state"], "extra": 1},
    ]
    bad_state = copy.deepcopy(exported["state"])
    bad_state.pop("plans")
    bad_cases.append({"format": "exposure-stage1-export", "version": 1, "state": bad_state})
    bad_state2 = copy.deepcopy(exported["state"])
    bad_state2["plans"] = [{"day": 8, "slots": 1, "upgrades": [], "extra": True}]
    bad_cases.append({"format": "exposure-stage1-export", "version": 1, "state": bad_state2})

    _, raw = call(base, "GET", "/_test/export", status=200, code=None)
    before = json_body(raw)
    for bad in bad_cases:
        status, _, raw = http("POST", base + "/_test/import", bad, {})
        expect(status == 422, f"invalid import not rejected: {status} {raw[:160]!r}")
        body = json_body(raw)
        expect(body.get("error", {}).get("code") == "validation_failed", f"invalid import error wrong: {body}")
        _, raw = call(base, "GET", "/_test/export", status=200, code=None)
        now = json_body(raw)
        expect(now == before, "invalid import changed state")


def check_wi5_exposures_and_summary(base):
    check_reset(base, FIXTURE_A)
    for version in ("1.0.0", "1.2.0"):
        call(base, "POST", "/releases", {"package": "libz", "version": version, "day": 0}, "token-feed", "wi5-rel-" + version, status=201, code=None)
    call(base, "POST", "/deployments/dep-alpha-1/scans", {"day": 0, "packages": [{"package": "libz", "version": "1.0.0"}]}, "token-scanner", "wi5-scan-a", status=200, code=None)
    call(base, "POST", "/deployments/dep-beta-1/scans", {"day": 0, "packages": [{"package": "libz", "version": "1.0.0"}]}, "token-scanner", "wi5-scan-b", status=200, code=None)
    call(base, "POST", "/advisories", {"advisory_id": "A10", "package": "libz", "ranges": [{"introduced": "1.0.0", "fixed": "1.2.0"}], "severity": 75, "likelihood": 100, "day": 1}, "token-feed", "wi5-adv", status=201, code=None)

    _, raw = call(base, "GET", "/summary", token="token-ops", status=200, code=None)
    summary = json_body(raw)
    expect(summary == {"day": 1, "open_exposures": 2, "overdue": 0, "exploited_open": 0, "risk": 600}, f"summary baseline mismatch: {summary}")
    call(base, "GET", "/summary", token="token-team-alpha", status=403, code="forbidden")

    _, raw = call(base, "GET", "/exposures", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["has_more"] is False and len(body["exposures"]) == 2, "ops exposures count")
    expect(body["exposures"][0]["deployment_id"] == "dep-alpha-1" and body["exposures"][0]["advisory_id"] == "A10", "exposure ordering")
    expect(body["exposures"][0]["fix_by"] == 31 and body["exposures"][0]["overdue"] is False and body["exposures"][0]["exploited"] is False, "exposure fields")

    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-team-alpha", status=200, code=None)
    body = json_body(raw)
    expect(len(body["exposures"]) == 1 and body["exposures"][0]["deployment_id"] == "dep-alpha-1", "team filter")
    call(base, "GET", "/exposures?deployment_id=dep-beta-1", token="token-team-alpha", status=404, code="not_found")
    call(base, "GET", "/exposures?deployment_id=nope", token="token-ops", status=404, code="not_found")
    call(base, "GET", "/exposures?limit=0", token="token-ops", status=422, code="validation_failed")
    call(base, "GET", "/exposures?limit=501", token="token-ops", status=422, code="validation_failed")
    call(base, "GET", "/exposures?limit=abc", token="token-ops", status=422, code="validation_failed")
    call(base, "GET", "/exposures?after=bad", token="token-ops", status=422, code="validation_failed")

    _, raw = call(base, "GET", "/exposures?limit=1", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["has_more"] is True and len(body["exposures"]) == 1, "pagination page 1")
    after = body["exposures"][0]["deployment_id"] + "/" + body["exposures"][0]["advisory_id"]
    _, raw = call(base, "GET", f"/exposures?limit=1&after={after}", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["has_more"] is False and len(body["exposures"]) == 1 and body["exposures"][0]["deployment_id"] == "dep-beta-1", "pagination page 2")

    call(base, "POST", "/advisories/A10/exploited", {"day": 2}, "token-feed", "wi5-exploit", status=200, code=None)
    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["exposures"][0]["exploited"] is True and body["exposures"][0]["overdue"] is False, "exploited reflected")

    call(base, "POST", "/deployments/dep-alpha-1/changes", {"day": 3, "criticality": 4}, "token-ops", "wi5-crit", status=200, code=None)
    _, raw = call(base, "GET", "/summary", token="token-ops", status=200, code=None)
    summary = json_body(raw)
    expect(summary["day"] == 3 and summary["open_exposures"] == 2 and summary["overdue"] == 0 and summary["exploited_open"] == 2 and summary["risk"] == 6750, "summary after exploit+criticality")

    call(base, "POST", "/tokens", {"role": "ops", "token": "ops-day40", "day": 40}, "token-ops", "wi5-day40-token", status=422, code="validation_failed")
    call(base, "POST", "/tokens", {"role": "feed", "token": "feed-day40", "day": 40}, "token-ops", "wi5-day40", status=200, code=None)
    call(base, "POST", "/releases", {"package": "libz", "version": "1.2.1", "day": 40}, "feed-day40", "wi5-day40-rel", status=201, code=None)
    _, raw = call(base, "GET", "/exposures?deployment_id=dep-alpha-1", token="token-ops", status=200, code=None)
    body = json_body(raw)
    expect(body["exposures"][0]["overdue"] is True, "overdue reflected")
    _, raw = call(base, "GET", "/summary", token="token-ops", status=200, code=None)
    summary = json_body(raw)
    expect(summary["day"] == 40 and summary["overdue"] == 2 and summary["exploited_open"] == 2 and summary["risk"] == 33750, "summary overdue")

    state = export_state(base)
    expect(len(state["exposures"]) == 2, "wi5 export exposures count")


def seed_durability(base):
    """Seed HTTP-only evidence usable for either a child process or a Docker hard kill."""
    check_reset(base, FIXTURE_A)
    records = []
    requests = [
        ("/releases", RELEASE, "token-feed", "feed-retry", 201, None),
        ("/advisories", ADVISORY, "token-feed", "adv-retry", 201, None),
        ("/advisories/A1/exploited", {"day": 1}, "token-feed", "exploit-retry", 200, None),
        ("/deployments/dep-alpha-1/scans", {"day": 2, "packages": [{"package": "libz", "version": "1.0.0"}]}, "token-scanner", "scan-retry", 200, None),
        ("/deployments/dep-alpha-1/changes", {"day": 2, "criticality": 4, "windows": [1, 2]}, "token-ops", "change-retry", 200, None),
        ("/tokens", {"role": "feed", "token": "feed-durable", "day": 10}, "token-ops", "rotate-feed", 200, None),
        ("/tokens", {"role": "scanner", "token": "scanner-durable", "day": 10}, "token-ops", "rotate-scanner", 200, None),
        ("/tokens", {"team_id": "team-alpha", "token": "team-durable", "day": 10}, "token-ops", "rotate-team", 200, None),
        ("/tokens", {"role": "feed", "token": "never-minted", "day": 9}, "token-ops", "stale", 409, "stale_time"),
        ("/tokens", {"team_id": "absent", "token": "never-minted", "day": 100}, "token-ops", "missing", 404, "not_found"),
        ("/tokens", {"role": "feed", "token": "token-feed", "day": 100}, "token-ops", "taken", 409, "token_taken"),
    ]
    for path, body, token, key, status, code in requests:
        reply = call(base, "POST", path, body, token, key, status=status, code=code)
        replay_token = token
        if token == "token-feed":
            replay_token = "feed-durable"
        elif token == "token-scanner":
            replay_token = "scanner-durable"
        records.append({"path": path, "body": body, "token": replay_token,
                        "key": key, "status": status, "code": code, "raw": reply[1].hex()})
    state = export_state(base)
    expect(state["highest_day"] == 10, "seed refusals advanced highest day")
    expect(len(state["new_tokens"]) == 3, "seed rotation count")
    expect(len(state["token_history"]) == 8, "seed token history count")
    expect(any(r["package"] == "libz" and r["version"] == "1.0.0" for r in state["releases"]), "seed release missing")
    expect(any(a["advisory_id"] == "A1" and a["exploited_day"] == 1 for a in state["advisories"]), "seed advisory missing")
    expect(any(s["deployment_id"] == "dep-alpha-1" and s["day"] == 2 for s in state["scans"]), "seed scan missing")
    expect(any(c["deployment_id"] == "dep-alpha-1" and c.get("criticality") == 4 for c in state["changes"]), "seed change missing")
    expect(any(e["deployment_id"] == "dep-alpha-1" and e["advisory_id"] == "A1" for e in state["exposures"]), "seed exposure missing")
    return {"export_hex": http("GET", base + "/_test/export")[2].hex(), "requests": records}


def verify_durability(base, evidence):
    expect(http("GET", base + "/_test/export")[2].hex() == evidence["export_hex"],
           "raw export bytes changed across hard kill")
    for record in evidence["requests"]:
        reply = call(base, "POST", record["path"], record["body"], record["token"], record["key"],
                     status=record["status"], code=record["code"])
        expect(reply[1].hex() == record["raw"], "persisted reply changed")
    for old in ("token-feed", "token-scanner", "token-team-alpha"):
        call(base, "GET", "/summary", token=old, status=401, code="unauthenticated")
    for new in ("feed-durable", "scanner-durable", "team-durable"):
        call(base, "GET", "/summary", token=new, status=403, code="forbidden")
    expect(http("GET", base + "/_test/export")[2].hex() == evidence["export_hex"],
           "replays/auth checks added effects")


def check_retry_durability(service):
    evidence = seed_durability(service.base)
    service.kill()
    service.start()
    verify_durability(service.base, evidence)
    check_reset(service.base, FIXTURE_A)
    state = export_state(service.base)
    expect(state["idempotency"] == {} and state["new_tokens"] == [], "reset did not clear retry/token records")
    expect("feed-durable" not in state["token_history"], "reset kept old history")
    # A previously used key and token are available after reset.
    call(service.base, "POST", "/tokens", {"role": "feed", "token": "feed-durable", "day": 0},
         key="rotate-feed", status=200, code=None)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class LocalService:
    """A server.py child process on a free port with a chosen DATA_DIR."""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.proc: subprocess.Popen | None = None
        self.base = ""

    def start(self) -> None:
        port = free_port()
        env = dict(os.environ)
        env["PORT"] = str(port)
        env["DATA_DIR"] = self.data_dir
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER)],
            cwd=str(STAGE_DIR),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.base = f"http://127.0.0.1:{port}"
        wait_health(self.base, self.proc)

    def kill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)
        self.proc = None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Stage-3 exposure smoke checks")
    parser.add_argument("--base-url", help="test an already-running service instead of spawning one")
    parser.add_argument("--keep-data", action="store_true", help="keep the temporary DATA_DIR")
    args = parser.parse_args(argv)

    passed = []

    def run(name: str, func, *call_args) -> None:
        func(*call_args)
        passed.append(name)
        print(f"PASS {name}")

    try:
        if args.base_url:
            base = args.base_url.rstrip("/")
            run("D1 health", check_health, base)
            run("D2 reset round-trip", check_reset, base, FIXTURE_A)
            run("D2 reset refusals", check_rejections, base, FIXTURE_A)
            run("D4 routing", check_routing, base)
            run("WI2 auth + role matrix + methods", check_auth, base)
            run("WI2 ownership/order checks", check_ownership_order, base)
            run("WI2 token validation", check_token_validation, base)
            run("WI2 rotation + caller identity", check_rotation, base)
            run("WI2 retries/replay/reuse", check_retries, base)
            run("WI2 stale_time refusals", check_stale_refusals, base)
            run("WI2 stub body/key validation", check_stub_validation, base)
            run("WI2 shared validators", check_shared_validators)
            run("WI2 concurrent retries", check_concurrent_retries, base)
            run("WI3 feed/advisories/exploited", check_wi3_feed_advisories, base)
            run("WI4 deployments/scans/changes/exposure reconciliation", check_wi4_deployments_scans_changes, base)
            run("WI5 exposures/summary", check_wi5_exposures_and_summary, base)
            run("WI6 plans", check_wi6_plans, base)
            run("S2 ecosystems/versioning", check_s2_ecosystems, base)
            run("S2 yanks+freezes", check_s2_yanks_freezes, base)
            run("S2 dashboard+stage1-import-compat", check_s2_dashboard_and_import_compat, base)
            run("S3 requires+via read paths", check_s3_requires_via, base)
            run("S3 planning rules", check_s3_planning_rules, base)
            run("S3 as_of read paths", check_s3_as_of, base)
            run("S3 stage-2 import/as_of floor", check_s3_stage2_import, base)
            run("WI7 import/export", check_wi7_import_export, base)
        else:
            data_dir = tempfile.mkdtemp(prefix="exposure-smoke-")
            service = LocalService(data_dir)
            try:
                service.start()
                run("D1 health", check_health, service.base)
                run("D4 fresh state", check_empty_state, service.base)
                run("D2 reset round-trip", check_reset, service.base, FIXTURE_A)
                run("D2 reset refusals", check_rejections, service.base, FIXTURE_A)
                run("D4 routing", check_routing, service.base)
                run("D3 durability across hard kill", check_durability, service)
                run("WI2 auth + role matrix + methods", check_auth, service.base)
                run("WI2 ownership/order checks", check_ownership_order, service.base)
                run("WI2 token validation", check_token_validation, service.base)
                run("WI2 rotation + caller identity", check_rotation, service.base)
                run("WI2 retries/replay/reuse", check_retries, service.base)
                run("WI2 stale_time refusals", check_stale_refusals, service.base)
                run("WI2 stub body/key validation", check_stub_validation, service.base)
                run("WI2 shared validators", check_shared_validators)
                run("WI2 concurrent retries", check_concurrent_retries, service.base)
                run("WI2 retry durability across hard kill", check_retry_durability, service)
                run("WI3 feed/advisories/exploited", check_wi3_feed_advisories, service.base)
                run("WI4 deployments/scans/changes/exposure reconciliation", check_wi4_deployments_scans_changes, service.base)
                run("WI5 exposures/summary", check_wi5_exposures_and_summary, service.base)
                run("WI6 plans", check_wi6_plans, service.base)
                run("S2 ecosystems/versioning", check_s2_ecosystems, service.base)
                run("S2 yanks+freezes", check_s2_yanks_freezes, service.base)
                run("S2 dashboard+stage1-import-compat", check_s2_dashboard_and_import_compat, service.base)
                run("S3 requires+via read paths", check_s3_requires_via, service.base)
                run("S3 planning rules", check_s3_planning_rules, service.base)
                run("S3 as_of read paths", check_s3_as_of, service.base)
                run("S3 stage-2 import/as_of floor", check_s3_stage2_import, service.base)
                run("WI7 import/export", check_wi7_import_export, service.base)
            finally:
                service.kill()
                if not args.keep_data:
                    shutil.rmtree(data_dir, ignore_errors=True)
    except SmokeFailure as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 1

    print(f"{len(passed)} checks passed, {ASSERTIONS} assertions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
