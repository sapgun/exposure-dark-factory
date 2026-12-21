#!/usr/bin/env python3
"""Exposure service, Stage 1 (Python standard library only).

The harness-facing floor of the service:

    GET  /health        liveness, no auth
    POST /_test/reset   replace all state from a fixture, no auth
    GET /_test/export  dump the persisted state, no auth

Every state change is committed durably to ``DATA_DIR`` (temp file + fsync +
atomic replace) before the response is written, so a hard kill between
requests never loses an acknowledged response. On startup the last committed
snapshot is loaded; a fresh directory starts empty.

Configuration (environment):

    PORT      TCP port to bind on 0.0.0.0 (default 8080)
    DATA_DIR  directory holding the durable state file (default /app/data)

Stage 1 contract plumbing:

* Routing matches method + path patterns. An unknown path is 404
  not_found; a documented path with an undocumented method is 405
  method_not_allowed. Path segments are percent-decoded once; an id segment
  must match the id regex.
* Every endpoint except /health and /_test/* requires
  ``Authorization: Bearer <token>``. A missing, malformed or unknown token is
  401 unauthenticated; a known caller that may not do the call is 403
  forbidden.
* ``POST /tokens`` (ops) mints a new token for a role or a team, refusing
  duplicate tokens (409 token_taken), unknown teams (404 not_found) and
  stale days (409 stale_time). Rotation is immediate.
* The seven state-changing endpoints (``POST /releases``,
  ``POST /advisories``, ``POST /advisories/{id}/exploited``,
  ``POST /deployments/{id}/scans``, ``POST /deployments/{id}/changes``,
  ``POST /tokens``, ``POST /plans``) require an ``Idempotency-Key`` of 1 to
  200 characters. Keys are scoped to the caller identity and survive token
  rotation; a repeat with the same key, path and body replays the first
  response (status and body) and changes nothing; the same key with a
  different path or body is 409 idempotency_key_reuse.
* The highest accepted day rises only on a 200/201 response; a lower day is
  refused with 409 stale_time (and the refusal is recorded under its key).
* Shared validators (id, package, version, range, int-not-bool, day >= 0,
  strict object fields) live in this file for WI-3..WI-7.
* ``GET /_test/export`` also carries token history, new token records
  (``new_tokens``) and the idempotency records.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
PACKAGE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
VERSION_PATTERN = re.compile(r"^(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}$")

DATA_DIR = os.environ.get("DATA_DIR") or "/app/data"
STATE_FILE = os.path.join(DATA_DIR, "state.json")

LOCK = threading.RLock()
STATE: dict = {}
DIRTY = False


# ---------------------------------------------------------------------------
# shared validators
# ---------------------------------------------------------------------------

class ValidationError(Exception):
    """A body that does not match the expected contract."""


def is_id(value) -> bool:
    return isinstance(value, str) and ID_PATTERN.fullmatch(value) is not None


def is_package(value) -> bool:
    return isinstance(value, str) and PACKAGE_PATTERN.fullmatch(value) is not None


def is_version(value) -> bool:
    return isinstance(value, str) and VERSION_PATTERN.fullmatch(value) is not None


def is_int(value) -> bool:
    return type(value) is int        # JSON true/false are bools, not integers


def is_day(value) -> bool:
    return is_int(value) and value >= 0


def version_parts(version: str) -> tuple[int, int, int]:
    parts = version.split(".")
    return (int(parts[0]), int(parts[1]), int(parts[2]))


def version_compare(left: str, right: str) -> int:
    a, b = version_parts(left), version_parts(right)
    if a < b:
        return -1
    if a > b:
        return 1
    return 0


def check_range(range_value) -> None:
    """Validate a range object; raise ValidationError when it is not one."""
    if not isinstance(range_value, dict):
        raise ValidationError("range must be an object")
    if set(range_value) != {"introduced", "fixed"}:
        raise ValidationError("range must have exactly introduced and fixed")
    for key in ("introduced", "fixed"):
        value = range_value[key]
        if value is not None and not is_version(value):
            raise ValidationError(f"range {key} must be a version or null")
    if range_value["introduced"] is not None and range_value["fixed"] is not None:
        if version_compare(range_value["introduced"], range_value["fixed"]) >= 0:
            raise ValidationError("introduced must be older than fixed")


def version_in_range(version: str, range_value: dict) -> bool:
    introduced = range_value["introduced"]
    fixed = range_value["fixed"]
    if introduced is not None and version_compare(version, introduced) < 0:
        return False
    if fixed is not None and version_compare(version, fixed) >= 0:
        return False
    return True


def require_fields(obj, expected: set) -> None:
    """Strict object check: exactly ``expected``, no missing, no unknown."""
    if not isinstance(obj, dict):
        raise ValidationError("expected an object")
    missing = expected - set(obj)
    if missing:
        raise ValidationError(f"missing fields {sorted(missing)}")
    unknown = set(obj) - expected
    if unknown:
        raise ValidationError(f"unknown fields {sorted(unknown)}")


def canonical_json(value) -> str:
    """The canonical form used for idempotency body comparison."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


# ---------------------------------------------------------------------------
# state
# ---------------------------------------------------------------------------

def empty_state() -> dict:
    """The state after a reset: no teams, deployments or events."""
    return {
        "teams": {},          # team_id -> token
        "deployments": {},    # deployment_id -> {"team_id", "criticality", "windows"}
        "tokens": {"feed": "", "scanner": "", "ops": ""},
        "highest_day": 0,
        "releases": [],
        "advisories": [],
        "scans": [],
        "changes": [],
        "plans": [],
        "exposures": [],
        "token_history": [],  # every token ever held, for 409 token_taken
        "new_tokens": [],     # records of tokens minted by POST /tokens
        "idempotency": {},    # caller identity -> key -> recorded response
    }


def persist(state: dict) -> None:
    """Commit ``state`` durably: temp file, fsync, atomic replace, dir fsync."""
    os.makedirs(DATA_DIR, exist_ok=True)
    payload = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")
    handle_fd, tmp_path = tempfile.mkstemp(prefix=".state-", suffix=".tmp", dir=DATA_DIR)
    try:
        with os.fdopen(handle_fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, STATE_FILE)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    try:
        dir_fd = os.open(DATA_DIR, os.O_RDONLY)
    except OSError:
        return                      # Windows cannot open a directory for fsync
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


def load_state() -> dict:
    """The last committed state, or an empty state when nothing is persisted."""
    try:
        with open(STATE_FILE, "rb") as handle:
            raw = handle.read()
    except FileNotFoundError:
        return empty_state()
    except OSError as exc:
        print(f"warning: cannot read {STATE_FILE}: {exc}", file=sys.stderr)
        return empty_state()
    try:
        loaded = json.loads(raw)
    except ValueError as exc:
        print(f"warning: ignoring corrupt {STATE_FILE}: {exc}", file=sys.stderr)
        return empty_state()
    if not isinstance(loaded, dict):
        print(f"warning: ignoring corrupt {STATE_FILE}: not a JSON object", file=sys.stderr)
        return empty_state()
    state = empty_state()
    state.update(loaded)
    return state


# ---------------------------------------------------------------------------
# reset fixture validation
# ---------------------------------------------------------------------------

TOP_LEVEL_FIELDS = {"teams", "deployments", "feed_token", "scanner_token", "ops_token"}
TEAM_FIELDS = {"team_id", "token"}
DEPLOYMENT_FIELDS = {"deployment_id", "team_id", "criticality", "windows"}


def validate_fixture(body) -> dict:
    """Validate a ``/_test/reset`` body completely; raise ValidationError."""
    if not isinstance(body, dict):
        raise ValidationError("body must be an object")
    require_fields(body, TOP_LEVEL_FIELDS)

    teams = body["teams"]
    if not isinstance(teams, list):
        raise ValidationError("teams must be a list")
    team_ids: set = set()
    team_tokens: set = set()
    for index, team in enumerate(teams):
        where = f"teams[{index}]"
        require_fields(team, TEAM_FIELDS)
        if not is_id(team["team_id"]):
            raise ValidationError(f"{where}.team_id is not a valid id")
        if not isinstance(team["token"], str) or team["token"] == "":
            raise ValidationError(f"{where}.token must be a non-empty string")
        if team["team_id"] in team_ids:
            raise ValidationError(f"duplicate team_id {team['team_id']!r}")
        if team["token"] in team_tokens:
            raise ValidationError(f"duplicate team token at {where}")
        team_ids.add(team["team_id"])
        team_tokens.add(team["token"])

    deployments = body["deployments"]
    if not isinstance(deployments, list):
        raise ValidationError("deployments must be a list")
    deployment_ids: set = set()
    for index, deployment in enumerate(deployments):
        where = f"deployments[{index}]"
        require_fields(deployment, DEPLOYMENT_FIELDS)
        if not is_id(deployment["deployment_id"]):
            raise ValidationError(f"{where}.deployment_id is not a valid id")
        if deployment["deployment_id"] in deployment_ids:
            raise ValidationError(f"duplicate deployment_id {deployment['deployment_id']!r}")
        if deployment["team_id"] not in team_ids:
            raise ValidationError(f"{where}.team_id is not a listed team")
        criticality = deployment["criticality"]
        if not is_int(criticality) or not 1 <= criticality <= 5:
            raise ValidationError(f"{where}.criticality must be an integer 1..5")
        windows = deployment["windows"]
        if not isinstance(windows, list) or not windows:
            raise ValidationError(f"{where}.windows must be a non-empty list")
        seen: set = set()
        for window in windows:
            if not is_int(window) or not 0 <= window <= 6:
                raise ValidationError(f"{where}.windows must hold integers 0..6")
            if window in seen:
                raise ValidationError(f"{where}.windows has a duplicate")
            seen.add(window)
        deployment_ids.add(deployment["deployment_id"])

    role_tokens = []
    for field in ("feed_token", "scanner_token", "ops_token"):
        if not isinstance(body[field], str) or body[field] == "":
            raise ValidationError(f"{field} must be a non-empty string")
        role_tokens.append(body[field])
    if len(set(role_tokens)) != 3:
        raise ValidationError("feed, scanner and ops tokens must differ")
    if set(role_tokens) & team_tokens:
        raise ValidationError("role tokens must not be reused as team tokens")
    return body


def state_from_fixture(body: dict) -> dict:
    """The fresh state a valid reset body installs (highest accepted day = 0)."""
    state = empty_state()
    state["teams"] = {team["team_id"]: team["token"] for team in body["teams"]}
    state["deployments"] = {
        deployment["deployment_id"]: {
            "team_id": deployment["team_id"],
            "criticality": deployment["criticality"],
            "windows": sorted(deployment["windows"]),
        }
        for deployment in body["deployments"]
    }
    state["tokens"] = {
        "feed": body["feed_token"],
        "scanner": body["scanner_token"],
        "ops": body["ops_token"],
    }
    state["token_history"] = sorted(
        set(state["teams"].values()) | set(state["tokens"].values()))
    return state


# ---------------------------------------------------------------------------
# lookups and idempotency store
# ---------------------------------------------------------------------------

def find_advisory(state: dict, advisory_id: str):
    for advisory in state["advisories"]:
        if advisory["advisory_id"] == advisory_id:
            return advisory
    return None


def find_deployment(state: dict, deployment_id: str):
    return state["deployments"].get(deployment_id)


def idem_get(identity: str, key: str):
    return STATE["idempotency"].get(identity, {}).get(key)


def idem_store(identity: str, key: str, path: str, body_canonical: str) -> dict:
    identity_map = STATE["idempotency"].setdefault(identity, {})
    entry = {"path": path, "body": body_canonical, "status": None, "response": None}
    identity_map[key] = entry
    touch()  # Refusals and stub replies must be durable too.
    return entry


def touch() -> None:
    """Mark state as modified; the caller persists before the response."""
    global DIRTY
    DIRTY = True


def export_payload(state: dict) -> dict:
    """The ``/_test/export`` document: the persisted state, deterministically ordered."""
    return {
        "format": "exposure-stage1-export",
        "version": 1,
        "state": {
            "teams": [
                {"team_id": team_id, "token": token}
                for team_id, token in sorted(state["teams"].items())
            ],
            "deployments": [
                {
                    "deployment_id": deployment_id,
                    "team_id": deployment["team_id"],
                    "criticality": deployment["criticality"],
                    "windows": list(deployment["windows"]),
                }
                for deployment_id, deployment in sorted(state["deployments"].items())
            ],
            "tokens": dict(state["tokens"]),
            "highest_day": state["highest_day"],
            "releases": list(state["releases"]),
            "advisories": list(state["advisories"]),
            "scans": list(state["scans"]),
            "changes": list(state["changes"]),
            "plans": list(state["plans"]),
            "exposures": list(state["exposures"]),
            "token_history": list(state["token_history"]),
            "new_tokens": list(state["new_tokens"]),
            "idempotency": state["idempotency"],
        },
    }


# ---------------------------------------------------------------------------
# routing
# ---------------------------------------------------------------------------

ROUTES = [
    ("health", ("health",), {"GET"}),
    ("reset", ("_test", "reset"), {"POST"}),
    ("export", ("_test", "export"), {"GET"}),
    ("import", ("_test", "import"), {"POST"}),
    ("releases", ("releases",), {"POST"}),
    ("advisories", ("advisories",), {"POST"}),
    ("advisory", ("advisories", "{id}"), {"GET"}),
    ("advisory_exploited", ("advisories", "{id}", "exploited"), {"POST"}),
    ("deployment", ("deployments", "{id}"), {"GET"}),
    ("deployment_scans", ("deployments", "{id}", "scans"), {"POST"}),
    ("deployment_changes", ("deployments", "{id}", "changes"), {"POST"}),
    ("exposures", ("exposures",), {"GET"}),
    ("plans", ("plans",), {"POST"}),
    ("summary", ("summary",), {"GET"}),
    ("tokens", ("tokens",), {"POST"}),
]

# The seven state-changing endpoints that require an Idempotency-Key.
IDEMPOTENCY_ROUTES = {
    "releases", "advisories", "advisory_exploited",
    "deployment_scans", "deployment_changes", "plans", "tokens",
}

ROLE_TABLE = {
    "releases": {"feed"},
    "advisories": {"feed"},
    "advisory": {"ops"},
    "advisory_exploited": {"feed"},
    "deployment_scans": {"scanner"},
    "deployment_changes": {"ops"},
    "plans": {"ops"},
    "summary": {"ops"},
    "tokens": {"ops"},
}

NO_AUTH_ROUTES = {"health", "reset", "export", "import"}


def match_route(segments):
    """Match decoded path segments against the route patterns.

    Returns ``(route, ids)`` or ``None`` when the path is unknown. An id
    segment is validated after authentication and permission checks.
    """
    for route, pattern, _methods in ROUTES:
        if len(pattern) != len(segments):
            continue
        ids = []
        matched = True
        for seg, pat in zip(segments, pattern):
            if pat == "{id}":
                ids.append(seg)
            elif seg != pat:
                matched = False
                break
        if matched:
            return route, ids
    return None


def resolve_caller(token: str):
    """Map a bearer token to its caller identity, or None when unknown."""
    if token == STATE["tokens"]["feed"]:
        return "feed"
    if token == STATE["tokens"]["scanner"]:
        return "scanner"
    if token == STATE["tokens"]["ops"]:
        return "ops"
    for team_id, team_token in STATE["teams"].items():
        if team_token == token:
            return "team:" + team_id
    return None


def allowed_callers(route: str):
    """The caller identities allowed to reach ``route`` (None: no auth)."""
    if route in NO_AUTH_ROUTES:
        return None
    if route in ("deployment", "exposures"):
        return {"ops"} | {"team:" + team_id for team_id in STATE["teams"]}
    return ROLE_TABLE[route]


def check_path_ids(route: str, ids: list, caller: str, query: dict):
    """Check the ids in the path (and the ?deployment_id= filter).

    Returns ``None`` when the ids are fine, else ``(status, code, message)``.
    Another team's deployment is 404 not_found to a team, never 403.
    """
    if any(not is_id(value) for value in ids):
        return (404, "not_found", "invalid path id")
    if route == "advisory":
        if find_advisory(STATE, ids[0]) is None:
            return (404, "not_found", f"unknown advisory {ids[0]}")
    elif route == "advisory_exploited":
        if find_advisory(STATE, ids[0]) is None:
            return (404, "not_found", f"unknown advisory {ids[0]}")
    elif route == "deployment":
        deployment = find_deployment(STATE, ids[0])
        if deployment is None:
            return (404, "not_found", f"unknown deployment {ids[0]}")
        if caller != "ops" and "team:" + deployment["team_id"] != caller:
            return (404, "not_found", f"deployment {ids[0]} belongs to another team")
    elif route in ("deployment_scans", "deployment_changes"):
        if find_deployment(STATE, ids[0]) is None:
            return (404, "not_found", f"unknown deployment {ids[0]}")
    elif route == "exposures":
        values = query.get("deployment_id")
        if values:
            deployment = find_deployment(STATE, values[0])
            if deployment is None:
                return (404, "not_found", f"unknown deployment {values[0]}")
            if caller != "ops" and "team:" + deployment["team_id"] != caller:
                return (404, "not_found", f"deployment {values[0]} belongs to another team")
    return None


def validate_tokens_body(body):
    """Validate a POST /tokens body; return (token, day, (kind, value))."""
    if not isinstance(body, dict):
        raise ValidationError("body must be an object")
    allowed = {"token", "day", "role", "team_id"}
    unknown = set(body) - allowed
    if unknown:
        raise ValidationError(f"unknown fields {sorted(unknown)}")
    missing = {"token", "day"} - set(body)
    if missing:
        raise ValidationError(f"missing fields {sorted(missing)}")
    token = body["token"]
    if not isinstance(token, str) or token == "":
        raise ValidationError("token must be a non-empty string")
    day = body["day"]
    if not is_day(day):
        raise ValidationError("day must be an integer >= 0")
    selectors = set(body) & {"role", "team_id"}
    if len(selectors) != 1:
        raise ValidationError("exactly one of role or team_id is required")
    if "role" in body:
        if body["role"] not in ("feed", "scanner"):
            raise ValidationError("role must be feed or scanner")
        return token, day, ("role", body["role"])
    team_id = body["team_id"]
    if not is_id(team_id):
        raise ValidationError("team_id must be a valid id")
    return token, day, ("team_id", team_id)


def validate_mutation_body(route: str, body) -> None:
    """Validate request shape before retries, days, or business state checks."""
    if route == "tokens":
        validate_tokens_body(body)
        return
    fields = {
        "releases": {"package", "version", "day"},
        "advisories": {"advisory_id", "package", "ranges", "severity", "likelihood", "day"},
        "advisory_exploited": {"day"},
        "deployment_scans": {"day", "packages"},
        "plans": {"day", "slots"},
    }
    if route == "deployment_changes":
        if (not isinstance(body, dict) or "day" not in body
                or not set(body) & {"criticality", "windows"}
                or set(body) - {"day", "criticality", "windows"}):
            raise ValidationError("change requires day and criticality or windows")
    else:
        require_fields(body, fields[route])
    if not is_day(body["day"]):
        raise ValidationError("day must be an integer >= 0")
    if "package" in body and not is_package(body["package"]):
        raise ValidationError("invalid package")
    if route == "releases" and not is_version(body["version"]):
        raise ValidationError("invalid version")
    if route == "advisories":
        if not is_id(body["advisory_id"]):
            raise ValidationError("invalid advisory_id")
        ranges = body["ranges"]
        if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
            raise ValidationError("ranges must contain 1 to 10 ranges")
        for value in ranges:
            check_range(value)
        for field, upper in (("severity", 100), ("likelihood", 1000)):
            if not is_int(body[field]) or not 0 <= body[field] <= upper:
                raise ValidationError(f"invalid {field}")
    if route == "deployment_scans":
        if not isinstance(body["packages"], list):
            raise ValidationError("packages must be a list")
        seen = set()
        for package in body["packages"]:
            require_fields(package, {"package", "version"})
            if not is_package(package["package"]) or not is_version(package["version"]):
                raise ValidationError("invalid scan package or version")
            if package["package"] in seen:
                raise ValidationError("duplicate scan package")
            seen.add(package["package"])
    if route == "deployment_changes":
        if "criticality" in body:
            if not is_int(body["criticality"]) or not 1 <= body["criticality"] <= 5:
                raise ValidationError("criticality must be an integer 1..5")
        if "windows" in body:
            windows = body["windows"]
            if (not isinstance(windows, list) or not windows
                    or any(not is_int(w) or not 0 <= w <= 6 for w in windows)
                    or len(set(windows)) != len(windows)):
                raise ValidationError("windows must be distinct integers 0..6")
    if route == "plans":
        if not is_int(body["slots"]) or not 0 <= body["slots"] <= 1000:
            raise ValidationError("slots must be an integer 0..1000")


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    """Routes requests and keeps keep-alive connections exact."""

    protocol_version = "HTTP/1.1"
    timeout = 60

    def log_message(self, format, *args):  # noqa: A002 - stdlib signature
        pass

    # -- responses ---------------------------------------------------------

    def send_json(self, status: int, payload=None) -> None:
        body = b"" if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def fail(self, status: int, code: str, message: str | None = None) -> None:
        self.send_json(status, {"error": {"code": code, "message": message or code}})

    def validation_error(self, message: str):
        return (422, {"error": {"code": "validation_failed", "message": message}})

    # -- request plumbing --------------------------------------------------

    def read_body(self) -> bytes:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            return b""
        return self.rfile.read(length)

    def route_path(self) -> list:
        """The decoded path segments (percent-decoded once)."""
        path = urlparse(self.path).path
        if len(path) > 1:
            path = path.rstrip("/") or "/"
        segments = path.split("/")
        decoded = [unquote(segment) for segment in segments]
        if decoded and decoded[0] == "":
            decoded = decoded[1:]
        return decoded

    def request_path(self) -> str:
        return "/".join(self.route_path())

    def query_params(self) -> dict:
        return parse_qs(urlparse(self.path).query)

    def dispatch(self, method: str) -> None:
        global DIRTY
        try:
            raw = self.read_body()
            segments = self.route_path()
            match = match_route(segments)
            if match is None:
                self.fail(404, "not_found", "unknown path")
                return
            route, ids = match
            methods = None
            for candidate, _pattern, candidate_methods in ROUTES:
                if candidate == route:
                    methods = candidate_methods
                    break
            if method not in methods:
                self.fail(405, "method_not_allowed", "method not allowed for this path")
                return
            # Resolve auth and path ownership against the same state as the write.
            # Otherwise a token rotation/reset can race an already-authorized call.
            with LOCK:
                status, payload = self.authorized_business(route, ids, raw)
                if DIRTY:
                    persist(STATE)
                    DIRTY = False
                # Export includes mutable collections: detach before releasing LOCK.
                payload = json.loads(json.dumps(payload))
            self.send_json(status, payload)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # noqa: BLE001 - never kill the server thread
            print(f"internal error: {exc!r}", file=sys.stderr)
            try:
                self.fail(500, "internal_error")
            except Exception:
                pass

    # -- handlers ----------------------------------------------------------

    def authorized_business(self, route, ids, raw):
        caller = None
        if route not in NO_AUTH_ROUTES:
            header = self.headers.get("Authorization", "")
            parts = header.split(None, 1)
            token = parts[1].strip() if len(parts) == 2 and parts[0].lower() == "bearer" else ""
            caller = resolve_caller(token) if token else None
            if caller is None:
                return 401, {"error": {"code": "unauthenticated", "message": "missing or unknown token"}}
            if caller not in allowed_callers(route):
                return 403, {"error": {"code": "forbidden", "message": "caller is not allowed for this path"}}
            problem = check_path_ids(route, ids, caller, self.query_params())
            if problem is not None:
                status, code, message = problem
                return status, {"error": {"code": code, "message": message}}
        return self.business(route, ids, raw, caller)

    def business(self, route: str, ids: list, raw: bytes, caller) -> tuple:
        if route == "health":
            return 200, {"status": "ok"}
        if route == "reset":
            return self.handle_reset(raw)
        if route == "export":
            return 200, export_payload(STATE)
        if route == "import":
            return self.handle_import(raw)
        if route == "advisory":
            advisory = find_advisory(STATE, ids[0])
            if advisory is None:
                return 404, {"error": {"code": "not_found", "message": f"unknown advisory {ids[0]}"}}
            return 200, self._advisory_payload(advisory)
        if route == "deployment":
            deployment = find_deployment(STATE, ids[0])
            if deployment is None:
                return 404, {"error": {"code": "not_found", "message": f"unknown deployment {ids[0]}"}}
            return 200, {"deployment": self._deployment_payload(ids[0], deployment)}
        if route == "exposures":
            return self.handle_get_exposures(caller)
        if route == "summary":
            return self.handle_get_summary()
        if route in IDEMPOTENCY_ROUTES:
            return self.handle_mutation(route, ids, raw, caller)
        message = f"{route} is not implemented"
        return 501, {"error": {"code": "not_implemented", "message": message}}

    def handle_reset(self, raw: bytes) -> tuple:
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            return self.validation_error("body is not valid JSON")
        try:
            fixture = validate_fixture(body)
        except ValidationError as exc:
            return self.validation_error(str(exc))
        state = state_from_fixture(fixture)
        global STATE
        with LOCK:
            STATE = state
            touch()
        return 204, None

    def _validate_import_plan(self, plan, seen_days: set) -> None:
        require_fields(plan, {"day", "slots", "upgrades"})
        if not is_day(plan["day"]):
            raise ValidationError("plan.day must be an integer >= 0")
        if plan["day"] in seen_days:
            raise ValidationError("duplicate plan day")
        if not is_int(plan["slots"]) or not 0 <= plan["slots"] <= 1000:
            raise ValidationError("plan.slots must be an integer 0..1000")
        upgrades = plan["upgrades"]
        if not isinstance(upgrades, list):
            raise ValidationError("plan.upgrades must be a list")
        seen_pairs = set()
        for index, upgrade in enumerate(upgrades):
            require_fields(upgrade, {"deployment_id", "package", "version"})
            if not is_id(upgrade["deployment_id"]):
                raise ValidationError(f"plan.upgrades[{index}].deployment_id invalid")
            if not is_package(upgrade["package"]):
                raise ValidationError(f"plan.upgrades[{index}].package invalid")
            if not is_version(upgrade["version"]):
                raise ValidationError(f"plan.upgrades[{index}].version invalid")
            pair = (upgrade["deployment_id"], upgrade["package"])
            if pair in seen_pairs:
                raise ValidationError("duplicate plan upgrade pair")
            seen_pairs.add(pair)
        seen_days.add(plan["day"])

    def _validate_import_state(self, state) -> dict:
        if not isinstance(state, dict):
            raise ValidationError("state must be an object")
        expected = {
            "teams", "deployments", "tokens", "highest_day", "releases", "advisories",
            "scans", "changes", "plans", "exposures", "token_history", "new_tokens", "idempotency",
        }
        require_fields(state, expected)

        teams = state["teams"]
        if not isinstance(teams, list):
            raise ValidationError("teams must be a list")
        team_ids = set()
        team_tokens = set()
        norm_teams = {}
        for index, team in enumerate(teams):
            require_fields(team, {"team_id", "token"})
            team_id = team["team_id"]
            token = team["token"]
            if not is_id(team_id):
                raise ValidationError(f"teams[{index}].team_id invalid")
            if not isinstance(token, str) or token == "":
                raise ValidationError(f"teams[{index}].token invalid")
            if team_id in team_ids:
                raise ValidationError("duplicate team_id")
            if token in team_tokens:
                raise ValidationError("duplicate team token")
            team_ids.add(team_id)
            team_tokens.add(token)
            norm_teams[team_id] = token

        deployments = state["deployments"]
        if not isinstance(deployments, list):
            raise ValidationError("deployments must be a list")
        dep_ids = set()
        norm_deployments = {}
        for index, dep in enumerate(deployments):
            require_fields(dep, {"deployment_id", "team_id", "criticality", "windows"})
            dep_id = dep["deployment_id"]
            if not is_id(dep_id):
                raise ValidationError(f"deployments[{index}].deployment_id invalid")
            if dep_id in dep_ids:
                raise ValidationError("duplicate deployment_id")
            if dep["team_id"] not in team_ids:
                raise ValidationError("deployment team_id unknown")
            criticality = dep["criticality"]
            if not is_int(criticality) or not 1 <= criticality <= 5:
                raise ValidationError("deployment criticality invalid")
            windows = dep["windows"]
            if (not isinstance(windows, list) or not windows
                    or any(not is_int(w) or not 0 <= w <= 6 for w in windows)
                    or len(set(windows)) != len(windows)):
                raise ValidationError("deployment windows invalid")
            dep_ids.add(dep_id)
            norm_deployments[dep_id] = {
                "team_id": dep["team_id"],
                "criticality": criticality,
                "windows": sorted(windows),
            }

        tokens = state["tokens"]
        require_fields(tokens, {"feed", "scanner", "ops"})
        role_tokens = []
        for name in ("feed", "scanner", "ops"):
            token = tokens[name]
            if not isinstance(token, str) or token == "":
                raise ValidationError("role token invalid")
            role_tokens.append(token)
        if len(set(role_tokens)) != 3 or set(role_tokens) & team_tokens:
            raise ValidationError("tokens conflict")

        highest_day = state["highest_day"]
        if not is_day(highest_day):
            raise ValidationError("highest_day invalid")

        releases = state["releases"]
        if not isinstance(releases, list):
            raise ValidationError("releases must be a list")
        norm_releases = []
        seen_releases = set()
        for index, release in enumerate(releases):
            require_fields(release, {"package", "version", "day"})
            if not is_package(release["package"]) or not is_version(release["version"]) or not is_day(release["day"]):
                raise ValidationError(f"releases[{index}] invalid")
            key = (release["package"], release["version"])
            if key in seen_releases:
                raise ValidationError("duplicate release")
            seen_releases.add(key)
            norm_releases.append({"package": release["package"], "version": release["version"], "day": release["day"]})

        advisories = state["advisories"]
        if not isinstance(advisories, list):
            raise ValidationError("advisories must be a list")
        norm_advisories = []
        seen_adv = set()
        for index, adv in enumerate(advisories):
            require_fields(adv, {"advisory_id", "package", "ranges", "severity", "likelihood", "published_day", "exploited_day"})
            adv_id = adv["advisory_id"]
            if not is_id(adv_id) or adv_id in seen_adv:
                raise ValidationError("advisory invalid")
            if not is_package(adv["package"]):
                raise ValidationError("advisory package invalid")
            ranges = adv["ranges"]
            if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
                raise ValidationError("advisory ranges invalid")
            for value in ranges:
                check_range(value)
            if not is_int(adv["severity"]) or not 0 <= adv["severity"] <= 100:
                raise ValidationError("advisory severity invalid")
            if not is_int(adv["likelihood"]) or not 0 <= adv["likelihood"] <= 1000:
                raise ValidationError("advisory likelihood invalid")
            if not is_day(adv["published_day"]):
                raise ValidationError("advisory published_day invalid")
            exploited_day = adv["exploited_day"]
            if exploited_day is not None and not is_day(exploited_day):
                raise ValidationError("advisory exploited_day invalid")
            seen_adv.add(adv_id)
            norm_advisories.append({
                "advisory_id": adv_id,
                "package": adv["package"],
                "ranges": [{"introduced": r["introduced"], "fixed": r["fixed"]} for r in ranges],
                "severity": adv["severity"],
                "likelihood": adv["likelihood"],
                "published_day": adv["published_day"],
                "exploited_day": exploited_day,
            })

        scans = state["scans"]
        if not isinstance(scans, list):
            raise ValidationError("scans must be a list")
        norm_scans = []
        for index, scan in enumerate(scans):
            require_fields(scan, {"deployment_id", "day", "packages"})
            if not is_id(scan["deployment_id"]) or scan["deployment_id"] not in dep_ids:
                raise ValidationError("scan deployment invalid")
            if not is_day(scan["day"]):
                raise ValidationError("scan day invalid")
            pkgs = scan["packages"]
            if not isinstance(pkgs, list):
                raise ValidationError("scan packages invalid")
            seen = set()
            norm_pkgs = []
            for pkg in pkgs:
                require_fields(pkg, {"package", "version"})
                if not is_package(pkg["package"]) or not is_version(pkg["version"]):
                    raise ValidationError("scan package invalid")
                if pkg["package"] in seen:
                    raise ValidationError("duplicate scan package")
                seen.add(pkg["package"])
                norm_pkgs.append({"package": pkg["package"], "version": pkg["version"]})
            norm_scans.append({"deployment_id": scan["deployment_id"], "day": scan["day"], "packages": norm_pkgs})

        changes = state["changes"]
        if not isinstance(changes, list):
            raise ValidationError("changes must be a list")
        norm_changes = []
        for change in changes:
            if not isinstance(change, dict) or "day" not in change or "deployment_id" not in change:
                raise ValidationError("change invalid")
            if not is_id(change["deployment_id"]) or change["deployment_id"] not in dep_ids:
                raise ValidationError("change deployment invalid")
            if not is_day(change["day"]):
                raise ValidationError("change day invalid")
            if not set(change) & {"criticality", "windows"} or set(change) - {"deployment_id", "day", "criticality", "windows"}:
                raise ValidationError("change fields invalid")
            entry = {"deployment_id": change["deployment_id"], "day": change["day"]}
            if "criticality" in change:
                if not is_int(change["criticality"]) or not 1 <= change["criticality"] <= 5:
                    raise ValidationError("change criticality invalid")
                entry["criticality"] = change["criticality"]
            if "windows" in change:
                windows = change["windows"]
                if (not isinstance(windows, list) or not windows
                        or any(not is_int(w) or not 0 <= w <= 6 for w in windows)
                        or len(set(windows)) != len(windows)):
                    raise ValidationError("change windows invalid")
                entry["windows"] = sorted(windows)
            norm_changes.append(entry)

        plans = state["plans"]
        if not isinstance(plans, list):
            raise ValidationError("plans must be a list")
        norm_plans = []
        seen_plan_days = set()
        for plan in plans:
            self._validate_import_plan(plan, seen_plan_days)
            norm_plans.append({
                "day": plan["day"],
                "slots": plan["slots"],
                "upgrades": [
                    {"deployment_id": u["deployment_id"], "package": u["package"], "version": u["version"]}
                    for u in plan["upgrades"]
                ],
            })

        exposures = state["exposures"]
        if not isinstance(exposures, list):
            raise ValidationError("exposures must be a list")
        norm_exposures = []
        seen_exposure_keys = set()
        for exposure in exposures:
            require_fields(exposure, {"deployment_id", "advisory_id", "package", "version", "opened_day", "fix_by", "exploited", "overdue"})
            if not is_id(exposure["deployment_id"]) or exposure["deployment_id"] not in dep_ids:
                raise ValidationError("exposure deployment invalid")
            if not is_id(exposure["advisory_id"]):
                raise ValidationError("exposure advisory invalid")
            if not is_package(exposure["package"]) or not is_version(exposure["version"]):
                raise ValidationError("exposure package/version invalid")
            if not is_day(exposure["opened_day"]) or not is_int(exposure["fix_by"]):
                raise ValidationError("exposure days invalid")
            if not isinstance(exposure["exploited"], bool) or not isinstance(exposure["overdue"], bool):
                raise ValidationError("exposure flags invalid")
            key = (exposure["deployment_id"], exposure["advisory_id"])
            if key in seen_exposure_keys:
                raise ValidationError("duplicate exposure")
            seen_exposure_keys.add(key)
            norm_exposures.append({
                "deployment_id": exposure["deployment_id"],
                "advisory_id": exposure["advisory_id"],
                "package": exposure["package"],
                "version": exposure["version"],
                "opened_day": exposure["opened_day"],
                "fix_by": exposure["fix_by"],
                "exploited": exposure["exploited"],
                "overdue": exposure["overdue"],
            })

        token_history = state["token_history"]
        if not isinstance(token_history, list) or any(not isinstance(v, str) or v == "" for v in token_history):
            raise ValidationError("token_history invalid")
        new_tokens = state["new_tokens"]
        if not isinstance(new_tokens, list):
            raise ValidationError("new_tokens invalid")
        norm_new_tokens = []
        for record in new_tokens:
            if not isinstance(record, dict):
                raise ValidationError("new_tokens record invalid")
            if "day" not in record or not is_day(record["day"]):
                raise ValidationError("new_tokens day invalid")
            if not (("role" in record) ^ ("team_id" in record)):
                raise ValidationError("new_tokens selector invalid")
            if "role" in record:
                if record["role"] not in ("feed", "scanner"):
                    raise ValidationError("new_tokens role invalid")
                require_fields(record, {"day", "role"})
            else:
                if not is_id(record["team_id"]):
                    raise ValidationError("new_tokens team_id invalid")
                require_fields(record, {"day", "team_id"})
            if "token" in record and (not isinstance(record["token"], str) or record["token"] == ""):
                raise ValidationError("new_tokens token invalid")
            norm_new_tokens.append(dict(record))

        idempotency = state["idempotency"]
        if not isinstance(idempotency, dict):
            raise ValidationError("idempotency invalid")
        norm_idem = {}
        for identity, keys in idempotency.items():
            if not isinstance(identity, str) or not isinstance(keys, dict):
                raise ValidationError("idempotency identity invalid")
            norm_keys = {}
            for key, entry in keys.items():
                if not isinstance(key, str):
                    raise ValidationError("idempotency key invalid")
                require_fields(entry, {"path", "body", "status", "response"})
                if not isinstance(entry["path"], str) or not isinstance(entry["body"], str):
                    raise ValidationError("idempotency entry invalid")
                status = entry["status"]
                if not is_int(status) or not 100 <= status <= 599:
                    raise ValidationError("idempotency status invalid")
                norm_keys[key] = {
                    "path": entry["path"],
                    "body": entry["body"],
                    "status": status,
                    "response": entry["response"],
                }
            norm_idem[identity] = norm_keys

        return {
            "teams": norm_teams,
            "deployments": norm_deployments,
            "tokens": {"feed": tokens["feed"], "scanner": tokens["scanner"], "ops": tokens["ops"]},
            "highest_day": highest_day,
            "releases": norm_releases,
            "advisories": norm_advisories,
            "scans": norm_scans,
            "changes": norm_changes,
            "plans": norm_plans,
            "exposures": norm_exposures,
            "token_history": list(token_history),
            "new_tokens": norm_new_tokens,
            "idempotency": norm_idem,
        }

    def handle_import(self, raw: bytes) -> tuple:
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            return self.validation_error("body is not valid JSON")
        if not isinstance(body, dict):
            return self.validation_error("body must be an object")
        try:
            require_fields(body, {"format", "version", "state"})
            if body["format"] != "exposure-stage1-export":
                raise ValidationError("unsupported format")
            if body["version"] != 1:
                raise ValidationError("unsupported version")
            state = self._validate_import_state(body["state"])
        except ValidationError as exc:
            return self.validation_error(str(exc))
        global STATE
        with LOCK:
            STATE = state
            touch()
        return 204, None

    def handle_mutation(self, route: str, ids: list, raw: bytes, caller: str) -> tuple:
        """The shared body -> key -> replay -> day -> state pipeline."""
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            return self.validation_error("body is not valid JSON")
        try:
            validate_mutation_body(route, body)
        except ValidationError as exc:
            return self.validation_error(str(exc))
        key = self.headers.get("Idempotency-Key")
        if key is None or not (1 <= len(key) <= 200):
            return self.validation_error("Idempotency-Key must be 1 to 200 characters")
        path_str = self.request_path()
        identity = caller
        entry = idem_get(identity, key)
        if entry is not None:
            if entry["path"] != path_str or entry["body"] != canonical_json(body):
                return (409, {"error": {"code": "idempotency_key_reuse",
                                         "message": "idempotency key reused with a different request"}})
            return (entry["status"], entry["response"])
        entry = idem_store(identity, key, path_str, canonical_json(body))
        if body["day"] < STATE["highest_day"]:
            status, response = 409, {"error": {"code": "stale_time",
                                               "message": "day is lower than the highest accepted day"}}
        elif route == "tokens":
            status, response = self.handle_tokens(body)
        elif route == "releases":
            status, response = self.handle_post_release(body)
        elif route == "advisories":
            status, response = self.handle_post_advisory(body)
        elif route == "advisory_exploited":
            status, response = self.handle_post_advisory_exploited(ids[0], body)
        elif route == "deployment_scans":
            status, response = self.handle_post_scan(ids[0], body)
        elif route == "deployment_changes":
            status, response = self.handle_post_change(ids[0], body)
        elif route == "plans":
            status, response = self.handle_post_plan(body)
        else:
            status, response = 501, {"error": {"code": "not_implemented",
                                               "message": f"{route} is not implemented"}}
        if status in (200, 201):
            STATE["highest_day"] = max(STATE["highest_day"], body["day"])
            self._refresh_overdue()
        entry["status"] = status
        entry["response"] = response
        return status, response

    def _release_key(self, package: str, version: str):
        return (package, version)

    def _has_release(self, package: str, version: str) -> bool:
        for release in STATE["releases"]:
            if release["package"] == package and release["version"] == version:
                return True
        return False

    def _advisory_payload(self, advisory: dict) -> dict:
        return {
            "advisory": {
                "advisory_id": advisory["advisory_id"],
                "package": advisory["package"],
                "ranges": [dict(r) for r in advisory["ranges"]],
                "severity": advisory["severity"],
                "likelihood": advisory["likelihood"],
                "published_day": advisory["published_day"],
                "exploited_day": advisory["exploited_day"],
            }
        }

    def _version_in_ranges(self, version: str, ranges: list) -> bool:
        for rng in ranges:
            introduced = rng.get("introduced")
            fixed = rng.get("fixed")
            if introduced is not None and version_compare(version, introduced) < 0:
                continue
            if fixed is not None and version_compare(version, fixed) >= 0:
                continue
            return True
        return False

    def _fix_by(self, opened_day: int, severity: int) -> int:
        if severity >= 90:
            delta = 7
        elif severity >= 70:
            delta = 30
        elif severity >= 40:
            delta = 90
        else:
            delta = 180
        return opened_day + delta

    def _exposure_key(self, deployment_id: str, advisory_id: str):
        return (deployment_id, advisory_id)

    def _find_exposure(self, deployment_id: str, advisory_id: str):
        for exposure in STATE["exposures"]:
            if exposure["deployment_id"] == deployment_id and exposure["advisory_id"] == advisory_id:
                return exposure
        return None

    def _deployment_packages(self, deployment_id: str) -> dict:
        latest = None
        latest_index = -1
        for index, scan in enumerate(STATE["scans"]):
            if scan["deployment_id"] != deployment_id:
                continue
            if latest is None or scan["day"] > latest["day"] or (scan["day"] == latest["day"] and index > latest_index):
                latest = scan
                latest_index = index
        if latest is None:
            return {}
        packages = {}
        for pkg in latest.get("packages", []):
            packages[pkg["package"]] = pkg["version"]
        return packages

    def _deployment_payload(self, deployment_id: str, deployment: dict) -> dict:
        packages = self._deployment_packages(deployment_id)
        last_scan_day = None
        for scan in STATE["scans"]:
            if scan["deployment_id"] != deployment_id:
                continue
            if last_scan_day is None or scan["day"] > last_scan_day:
                last_scan_day = scan["day"]
        return {
            "deployment_id": deployment_id,
            "team_id": deployment["team_id"],
            "criticality": deployment["criticality"],
            "windows": list(deployment["windows"]),
            "packages": [{"package": name, "version": packages[name]} for name in sorted(packages)],
            "last_scan_day": last_scan_day,
        }

    def _refresh_overdue(self) -> None:
        highest = STATE["highest_day"]
        changed = False
        for exposure in STATE["exposures"]:
            overdue = highest > exposure["fix_by"]
            if exposure.get("overdue") != overdue:
                exposure["overdue"] = overdue
                changed = True
        if changed:
            touch()

    def _open_exposure(self, deployment_id: str, advisory: dict, version: str, day: int) -> None:
        if self._find_exposure(deployment_id, advisory["advisory_id"]) is not None:
            return
        STATE["exposures"].append({
            "deployment_id": deployment_id,
            "advisory_id": advisory["advisory_id"],
            "package": advisory["package"],
            "version": version,
            "opened_day": day,
            "fix_by": self._fix_by(day, advisory["severity"]),
            "exploited": advisory["exploited_day"] is not None,
            "overdue": STATE["highest_day"] > self._fix_by(day, advisory["severity"]),
        })
        touch()

    def _refresh_exposures_for_advisory(self, advisory: dict, day: int) -> None:
        for deployment_id in sorted(STATE["deployments"].keys()):
            pkgs = self._deployment_packages(deployment_id)
            version = pkgs.get(advisory["package"])
            if version is None:
                continue
            if self._version_in_ranges(version, advisory["ranges"]):
                self._open_exposure(deployment_id, advisory, version, day)

    def _exposure_payload(self, exposure: dict) -> dict:
        advisory = find_advisory(STATE, exposure["advisory_id"])
        severity = advisory["severity"] if advisory is not None else 0
        fix_by = self._fix_by(exposure["opened_day"], severity)
        highest = STATE["highest_day"]
        exploited = advisory["exploited_day"] is not None if advisory is not None else bool(exposure.get("exploited"))
        return {
            "deployment_id": exposure["deployment_id"],
            "advisory_id": exposure["advisory_id"],
            "package": exposure["package"],
            "version": exposure["version"],
            "opened_day": exposure["opened_day"],
            "fix_by": fix_by,
            "exploited": exploited,
            "overdue": highest > fix_by,
        }

    def _sorted_open_exposures(self) -> list:
        return sorted(STATE["exposures"], key=lambda e: (e["deployment_id"], e["advisory_id"]))

    def _criticality_on_day(self, deployment_id: str, day: int) -> int:
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 0
        return deployment["criticality"]

    def _reconcile_exposures_for_deployment(self, deployment_id: str, day: int) -> None:
        pkgs = self._deployment_packages(deployment_id)
        for advisory in STATE["advisories"]:
            version = pkgs.get(advisory["package"])
            exposed = version is not None and self._version_in_ranges(version, advisory["ranges"])
            existing = self._find_exposure(deployment_id, advisory["advisory_id"])
            if exposed:
                if existing is None:
                    self._open_exposure(deployment_id, advisory, version, day)
                else:
                    if existing.get("version") != version:
                        existing["version"] = version
                        touch()
                    if existing.get("exploited") != (advisory["exploited_day"] is not None):
                        existing["exploited"] = advisory["exploited_day"] is not None
                        touch()
            elif existing is not None:
                STATE["exposures"] = [e for e in STATE["exposures"] if not (e["deployment_id"] == deployment_id and e["advisory_id"] == advisory["advisory_id"])]
                touch()

    def handle_post_scan(self, deployment_id: str, body: dict) -> tuple:
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_id}"}}
        seen = set()
        for pkg in body["packages"]:
            name = pkg["package"]
            version = pkg["version"]
            if name in seen:
                return 422, {"error": {"code": "validation_failed", "message": "duplicate scan package"}}
            seen.add(name)
            if not self._has_release(name, version):
                return 409, {"error": {"code": "unknown_release", "message": "package version is not released"}}
        scan = {
            "deployment_id": deployment_id,
            "day": body["day"],
            "packages": [{"package": p["package"], "version": p["version"]} for p in body["packages"]],
        }
        STATE["scans"].append(scan)
        self._reconcile_exposures_for_deployment(deployment_id, body["day"])
        touch()
        return 200, {"deployment": self._deployment_payload(deployment_id, deployment)}

    def handle_post_change(self, deployment_id: str, body: dict) -> tuple:
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_id}"}}
        if "criticality" in body:
            deployment["criticality"] = body["criticality"]
        if "windows" in body:
            deployment["windows"] = sorted(body["windows"])
        STATE["changes"].append({"deployment_id": deployment_id, **{k: body[k] for k in body if k in ("day", "criticality", "windows")}})
        touch()
        return 200, {"deployment": self._deployment_payload(deployment_id, deployment)}

    def _mark_advisory_exploited_on_exposures(self, advisory_id: str) -> None:
        changed = False
        for exposure in STATE["exposures"]:
            if exposure["advisory_id"] == advisory_id and not exposure.get("exploited"):
                exposure["exploited"] = True
                changed = True
        if changed:
            touch()

    def handle_post_release(self, body: dict) -> tuple:
        package = body["package"]
        version = body["version"]
        if self._has_release(package, version):
            return 409, {"error": {"code": "already_released", "message": "package version already released"}}
        release = {"package": package, "version": version, "day": body["day"]}
        STATE["releases"].append(release)
        touch()
        return 201, {"release": {"package": package, "version": version, "day": body["day"]}}

    def handle_post_advisory(self, body: dict) -> tuple:
        advisory_id = body["advisory_id"]
        if find_advisory(STATE, advisory_id) is not None:
            return 409, {"error": {"code": "already_exists", "message": "advisory already exists"}}
        advisory = {
            "advisory_id": advisory_id,
            "package": body["package"],
            "ranges": [dict(r) for r in body["ranges"]],
            "severity": body["severity"],
            "likelihood": body["likelihood"],
            "published_day": body["day"],
            "exploited_day": None,
        }
        STATE["advisories"].append(advisory)
        self._refresh_exposures_for_advisory(advisory, body["day"])
        touch()
        return 201, self._advisory_payload(advisory)

    def handle_post_advisory_exploited(self, advisory_id: str, body: dict) -> tuple:
        advisory = find_advisory(STATE, advisory_id)
        if advisory is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown advisory {advisory_id}"}}
        if advisory.get("exploited_day") is not None:
            return 409, {"error": {"code": "already_exploited", "message": "advisory already flagged as exploited"}}
        advisory["exploited_day"] = body["day"]
        self._mark_advisory_exploited_on_exposures(advisory_id)
        touch()
        return 200, self._advisory_payload(advisory)

    def _released_versions_for_package(self, package: str) -> list:
        versions = []
        for release in STATE["releases"]:
            if release["package"] == package:
                versions.append(release["version"])
        unique = []
        seen = set()
        for v in versions:
            if v in seen:
                continue
            seen.add(v)
            unique.append(v)
        unique.sort(key=lambda v: version_parts(v))
        return unique

    def _plan_candidates(self, day: int) -> list:
        candidates = []
        for exposure in self._sorted_open_exposures():
            deployment = find_deployment(STATE, exposure["deployment_id"])
            if deployment is None:
                continue
            if day % 7 not in deployment["windows"]:
                continue
            advisory = find_advisory(STATE, exposure["advisory_id"])
            if advisory is None:
                continue
            running_version = exposure["version"]
            closing = None
            for version in self._released_versions_for_package(advisory["package"]):
                if version_compare(version, running_version) <= 0:
                    continue
                if not self._version_in_ranges(version, advisory["ranges"]):
                    closing = version
                    break
            if closing is None:
                continue
            severity = advisory["severity"]
            fix_by = self._fix_by(exposure["opened_day"], severity)
            overdue = day > fix_by
            weight = deployment["criticality"] * severity
            weight *= 10 if (advisory["exploited_day"] is not None and advisory["exploited_day"] <= day) else 1
            weight *= 5 if overdue else 1
            candidates.append({
                "weight": weight,
                "deployment_id": exposure["deployment_id"],
                "advisory_id": exposure["advisory_id"],
                "package": advisory["package"],
                "running_version": running_version,
                "upgrade_version": closing,
            })
        candidates.sort(key=lambda c: (-c["weight"], c["deployment_id"], c["advisory_id"]))
        return candidates

    def handle_post_plan(self, body: dict) -> tuple:
        day = body["day"]
        slots = body["slots"]
        for plan in STATE["plans"]:
            if plan["day"] == day:
                return 409, {"error": {"code": "already_planned", "message": "a plan already exists for this day"}}
        upgrades = []
        used = set()
        if slots > 0:
            for candidate in self._plan_candidates(day):
                key = (candidate["deployment_id"], candidate["package"])
                if key in used:
                    continue
                upgrades.append({
                    "deployment_id": candidate["deployment_id"],
                    "package": candidate["package"],
                    "version": candidate["upgrade_version"],
                })
                used.add(key)
                if len(upgrades) >= slots:
                    break
        plan = {
            "day": day,
            "slots": slots,
            "upgrades": upgrades,
        }
        STATE["plans"].append(plan)
        touch()
        return 201, {"plan": {"day": day, "slots": slots, "upgrades": [dict(u) for u in upgrades]}}

    def handle_get_exposures(self, caller: str) -> tuple:
        query = self.query_params()
        allowed = {"deployment_id", "limit", "after"}
        for name in query:
            if name not in allowed:
                continue
        deployment_filter = None
        if "deployment_id" in query:
            values = query["deployment_id"]
            if len(values) != 1:
                return self.validation_error("deployment_id must be a valid id")
            deployment_filter = values[0]
            if not is_id(deployment_filter):
                return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_filter}"}}
            deployment = find_deployment(STATE, deployment_filter)
            if deployment is None:
                return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_filter}"}}
            if caller != "ops" and caller != "team:" + deployment["team_id"]:
                return 404, {"error": {"code": "not_found", "message": f"deployment {deployment_filter} belongs to another team"}}
        limit = 100
        if "limit" in query:
            values = query["limit"]
            if len(values) != 1:
                return self.validation_error("limit must be an integer 1..500")
            raw = values[0]
            if not re.fullmatch(r"[0-9]+", raw or ""):
                return self.validation_error("limit must be an integer 1..500")
            limit = int(raw)
            if not 1 <= limit <= 500:
                return self.validation_error("limit must be an integer 1..500")
        after = None
        if "after" in query:
            values = query["after"]
            if len(values) != 1:
                return self.validation_error("after must be <deployment_id>/<advisory_id>")
            raw = values[0]
            parts = raw.split("/", 1)
            if len(parts) != 2 or not is_id(parts[0]) or not is_id(parts[1]):
                return self.validation_error("after must be <deployment_id>/<advisory_id>")
            after = (parts[0], parts[1])

        exposures = []
        for exposure in self._sorted_open_exposures():
            deployment = find_deployment(STATE, exposure["deployment_id"])
            if deployment is None:
                continue
            if caller != "ops" and caller != "team:" + deployment["team_id"]:
                continue
            if deployment_filter is not None and exposure["deployment_id"] != deployment_filter:
                continue
            key = (exposure["deployment_id"], exposure["advisory_id"])
            if after is not None and key <= after:
                continue
            exposures.append(self._exposure_payload(exposure))
        page = exposures[:limit]
        return 200, {"exposures": page, "has_more": len(exposures) > limit}

    def handle_get_summary(self) -> tuple:
        day = STATE["highest_day"]
        open_exposures = 0
        overdue = 0
        exploited_open = 0
        risk = 0
        for exposure in STATE["exposures"]:
            advisory = find_advisory(STATE, exposure["advisory_id"])
            if advisory is None:
                continue
            deployment_id = exposure["deployment_id"]
            severity = advisory["severity"]
            fix_by = self._fix_by(exposure["opened_day"], severity)
            exploited = advisory["exploited_day"] is not None
            is_overdue = day > fix_by
            open_exposures += 1
            if is_overdue:
                overdue += 1
            if exploited:
                exploited_open += 1
            weight = self._criticality_on_day(deployment_id, day) * severity
            weight *= 10 if (advisory["exploited_day"] is not None and advisory["exploited_day"] <= day) else 1
            weight *= 5 if is_overdue else 1
            risk += weight
        return 200, {
            "day": day,
            "open_exposures": open_exposures,
            "overdue": overdue,
            "exploited_open": exploited_open,
            "risk": risk,
        }

    def handle_tokens(self, body: dict) -> tuple:
        token, day, selector = validate_tokens_body(body)
        kind, value = selector
        if kind == "team_id" and value not in STATE["teams"]:
            response = {"error": {"code": "not_found", "message": f"unknown team {value}"}}
            return 404, response
        if token in set(STATE["token_history"]):
            response = {"error": {"code": "token_taken",
                                   "message": "token already taken"}}
            return 409, response
        if kind == "role":
            STATE["tokens"][value] = token
            record = {"day": day, "role": value}
            response = {"token": {"role": value, "day": day}}
        else:
            STATE["teams"][value] = token
            record = {"day": day, "team_id": value}
            response = {"token": {"team_id": value, "day": day}}
        STATE["token_history"] = sorted(set(STATE["token_history"]) | {token})
        STATE["new_tokens"].append(record)
        touch()
        return 200, response

    # -- methods -----------------------------------------------------------

    def do_GET(self):       # noqa: N802 - stdlib naming
        self.guarded("GET")

    def do_POST(self):      # noqa: N802
        self.guarded("POST")

    def do_PUT(self):       # noqa: N802
        self.guarded("PUT")

    def do_PATCH(self):     # noqa: N802
        self.guarded("PATCH")

    def do_DELETE(self):    # noqa: N802
        self.guarded("DELETE")

    def do_OPTIONS(self):   # noqa: N802
        self.guarded("OPTIONS")

    def do_HEAD(self):
        self.read_body()
        match = match_route(self.route_path())
        if match is None:
            status = 404
        elif match[0] == "health":
            status = 200
        else:
            status = 405
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def guarded(self, method: str) -> None:
        try:
            self.dispatch(method)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # noqa: BLE001 - never kill the server thread
            print(f"internal error: {exc!r}", file=sys.stderr)
            try:
                self.fail(500, "internal_error")
            except Exception:
                pass


class Server(ThreadingHTTPServer):
    """Threaded server sized for the harness's in-flight burst."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256


def main() -> None:
    global STATE
    os.makedirs(DATA_DIR, exist_ok=True)
    with LOCK:
        STATE = load_state()
    port = int(os.environ.get("PORT", "8080"))
    server = Server(("0.0.0.0", port), Handler)
    print(f"exposure stage-1 listening on 0.0.0.0:{port} (data: {DATA_DIR})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
