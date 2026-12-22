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
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
PACKAGE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
VERSION_PATTERN = re.compile(r"^(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}$")
ECOSYSTEMS = {"plain", "wren", "heron", "crane"}
WREN_CORE = re.compile(r"^(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$")
WREN_IDENT = re.compile(r"^[0-9A-Za-z-]+$")
WREN_NUM_IDENT = re.compile(r"^(0|[1-9][0-9]*)$")
HERON_EPOCH = re.compile(r"^((0|[1-9][0-9]{0,8})!)?(.*)$")
HERON_SUFFIX = re.compile(r"^(a|b|rc|\.post|\.dev)(0|[1-9][0-9]{0,8})$")
CRANE_EPOCH = re.compile(r"^((0|[1-9][0-9]{0,8}):)?(.*)$")
CRANE_CHARS = re.compile(r"^[0-9A-Za-z.+~]+$")
CRANE_DIGIT_RUN = re.compile(r"^[0-9]{1,9}$")

DATA_DIR = os.environ.get("DATA_DIR") or "/app/data"
STATE_FILE = os.path.join(DATA_DIR, "state.json")
JOURNAL_FILE = os.path.join(DATA_DIR, "state.journal.jsonl")
JOURNAL_COMPACT_BYTES = 1024 * 1024  # 1 MiB

class _ReadLockGuard:
    __slots__ = ("_lock",)

    def __init__(self, lock: "WriterPreferringRWLock") -> None:
        self._lock = lock

    def __enter__(self):
        self._lock.acquire_read()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self._lock.release_read()
        return False


class _WriteLockGuard:
    __slots__ = ("_lock",)

    def __init__(self, lock: "WriterPreferringRWLock") -> None:
        self._lock = lock

    def __enter__(self):
        self._lock.acquire_write()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self._lock.release_write()
        return False


class WriterPreferringRWLock:
    """Non-reentrant writer-preferring RWLock preventing writer starvation."""

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._active_readers = 0
        self._active_writer = False
        self._waiting_writers = 0
        self._read_guard = _ReadLockGuard(self)
        self._write_guard = _WriteLockGuard(self)

    def acquire_read(self) -> None:
        with self._cond:
            while self._active_writer or self._waiting_writers > 0:
                self._cond.wait()
            self._active_readers += 1

    def release_read(self) -> None:
        with self._cond:
            if self._active_readers <= 0:
                raise RuntimeError("release_read without active reader")
            self._active_readers -= 1
            if self._active_readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self._waiting_writers += 1
            try:
                while self._active_writer or self._active_readers > 0:
                    self._cond.wait()
                self._active_writer = True
            finally:
                self._waiting_writers -= 1

    def release_write(self) -> None:
        with self._cond:
            if not self._active_writer:
                raise RuntimeError("release_write without active writer")
            self._active_writer = False
            self._cond.notify_all()

    def read_lock(self) -> _ReadLockGuard:
        return self._read_guard

    def write_lock(self) -> _WriteLockGuard:
        return self._write_guard


HEAVY_READ_LIMIT = 1
HEAVY_READ_SEM = threading.BoundedSemaphore(HEAVY_READ_LIMIT)
RWLOCK = WriterPreferringRWLock()
_HEALTH_BODY = json.dumps({"status": "ok"}, sort_keys=True).encode("utf-8")
STATE: dict = {}
DIRTY = False
FULL_SNAPSHOT_NEEDED = False
PENDING_OPS: list = []
TOUCHED_IDEM: list = []
SNAPSHOT_GEN = 0
JOURNAL_SEQ = 0
JOURNAL_BYTES = 0

SCALAR_INT_KEYS = ("highest_day", "as_of_floor", "known_floor", "scan_floor", "next_seq")
APPEND_ONLY_LIST_KEYS = (
    "day_transitions",
    "releases",
    "scans",
    "changes",
    "plans",
    "yanks",
    "freezes",
    "acceptances",
    "advisory_amendments",
    "advisory_withdrawals",
    "advisory_exploit_events",
    "new_tokens",
)


# ---------------------------------------------------------------------------
# shared validators
# ---------------------------------------------------------------------------

class ValidationError(Exception):
    """A body that does not match the expected contract."""


def is_id(value) -> bool:
    return isinstance(value, str) and ID_PATTERN.fullmatch(value) is not None


def is_package(value) -> bool:
    return isinstance(value, str) and PACKAGE_PATTERN.fullmatch(value) is not None


def is_ecosystem(value) -> bool:
    return isinstance(value, str) and value in ECOSYSTEMS


def _valid_wren_identifiers(text: str, numeric_rule: bool) -> bool:
    if text == "":
        return False
    for ident in text.split("."):
        if not ident or WREN_IDENT.fullmatch(ident) is None:
            return False
        if numeric_rule and ident.isdigit() and WREN_NUM_IDENT.fullmatch(ident) is None:
            return False
    return True


def _parse_wren(version: str):
    core = version
    prerelease = None
    build = None
    if "+" in core:
        core, build = core.split("+", 1)
        if not _valid_wren_identifiers(build, numeric_rule=False):
            return None
    if "-" in core:
        core, prerelease = core.split("-", 1)
        if not _valid_wren_identifiers(prerelease, numeric_rule=True):
            return None
    match = WREN_CORE.fullmatch(core)
    if match is None:
        return None
    major, minor, patch = (int(match.group(1)), int(match.group(2)), int(match.group(3)))
    pre = None
    if prerelease is not None:
        pre = []
        for ident in prerelease.split("."):
            if ident.isdigit():
                pre.append((0, int(ident), ident))
            else:
                pre.append((1, ident, ident))
    return ("wren", (major, minor, patch), pre)


def _parse_heron(version: str):
    match = HERON_EPOCH.fullmatch(version)
    epoch = int(match.group(2) or "0")
    rest = match.group(3)
    if rest == "" or rest.startswith(".") or "." * 2 in rest:
        return None
    suffix = None
    suffix_kind = 3  # no suffix
    suffix_num = 0
    core = rest
    # split off known suffix at first valid boundary
    # find suffix marker
    for marker, kind in ((".dev", 0), (".post", 4), ("a", 1), ("b", 2), ("rc", 2)):
        # 'rc' is kind 2? wait: spec says a older than b then rc then no suffix then .post
        pass
    # explicit parse
    # locate suffix start: .postN .devN or aN bN rcN after release
    m = re.match(r"^([0-9]+(?:\.[0-9]+)*?)((?:a|b|rc|\.post|\.dev)(?:0|[1-9][0-9]{0,8}))?$", rest)
    if m is None:
        return None
    release_text = m.group(1)
    suffix_text = m.group(2)
    if release_text == "" or release_text.endswith("."):
        return None
    release_parts = release_text.split(".")
    if len(release_parts) < 1 or len(release_parts) > 5:
        return None
    release = []
    for part in release_parts:
        if re.fullmatch(r"0|[1-9][0-9]{0,8}", part) is None:
            return None
        release.append(int(part))
    if suffix_text is None:
        kind = 3
        num = 0
    else:
        sm = HERON_SUFFIX.fullmatch(suffix_text)
        if sm is None:
            return None
        tag = sm.group(1)
        num = int(sm.group(2))
        kind = {"dev": 0, ".dev": 0, "a": 1, "b": 2, "rc": 2, ".post": 4}[tag] if tag not in ("rc",) else 2
        # but rc vs b need ordering: a(1) < b? spec: ".dev is older than a, which is older than b, then rc, then no suffix, then .post"
        kind = {".dev": 0, "a": 1, "b": 2, "rc": 3, ".post": 5}[tag]
    return ("heron", epoch, tuple(release), kind, num)


def _crane_split(part: str):
    # split into (non-digit, digit) runs alternating starting with non-digit
    runs = []
    i = 0
    while i < len(part):
        j = i
        while j < len(part) and not part[j].isdigit():
            j += 1
        nondigit = part[i:j]
        k = j
        while k < len(part) and part[k].isdigit():
            k += 1
        digit = part[j:k]
        if digit != "" and CRANE_DIGIT_RUN.fullmatch(digit) is None:
            return None
        runs.append((nondigit, int(digit) if digit != "" else None))
        i = k
    return runs


def _crane_char_order(ch: str) -> tuple:
    # ~ is older than end of run, which is older than any letter; letters older than '.' older than '+'
    if ch == "~":
        return (0, 0)
    if ch.isalpha():
        return (2, ch)
    if ch == ".":
        return (3, ch)
    if ch == "+":
        return (4, ch)
    # digits shouldn't appear here
    return (5, ch)


def _parse_crane(version: str):
    match = CRANE_EPOCH.fullmatch(version)
    epoch = int(match.group(2) or "0")
    rest = match.group(3)
    if rest == "" or not rest[0].isdigit():
        return None
    # split revision: last '-'? spec says "optionally - and a revision" (only one revision marker implied)
    # upstream starts with digit; revision after '-'
    # But '-' is not allowed char in upstream/revision per spec? spec: chars are 0-9 A-Z a-z . + ~ ; revision separated by -
    # So split on '-' : upstream is first, revision is rest joined? Actually "optionally - and a revision" => one hyphen separator.
    if "-" in rest:
        upstream, revision = rest.rsplit("-", 1)
        if upstream == "" or revision == "":
            return None
    else:
        upstream, revision = rest, "0"
    if not upstream[0].isdigit():
        return None
    for part in (upstream, revision):
        if CRANE_CHARS.fullmatch(part) is None:
            return None
        if _crane_split(part) is None:
            return None
    return ("crane", epoch, upstream, revision)


def is_version(value, ecosystem: str = "plain") -> bool:
    if not isinstance(value, str) or len(value) > 64:
        return False
    if ecosystem == "plain":
        return VERSION_PATTERN.fullmatch(value) is not None
    if ecosystem == "wren":
        return _parse_wren(value) is not None
    if ecosystem == "heron":
        return _parse_heron(value) is not None
    if ecosystem == "crane":
        return _parse_crane(value) is not None
    return False


def is_int(value) -> bool:
    return type(value) is int        # JSON true/false are bools, not integers


def is_day(value) -> bool:
    return is_int(value) and value >= 0


def version_parts(version: str) -> tuple[int, int, int]:
    parts = version.split(".")
    return (int(parts[0]), int(parts[1]), int(parts[2]))


def _cmp_int(a: int, b: int) -> int:
    return -1 if a < b else (1 if a > b else 0)


def _cmp_plain(left: str, right: str) -> int:
    return _cmp_int_tuple(version_parts(left), version_parts(right))


def _cmp_int_tuple(a: tuple, b: tuple) -> int:
    if a < b:
        return -1
    if a > b:
        return 1
    return 0


def _cmp_wren(left: str, right: str) -> int:
    _, lcore, lpre = _parse_wren(left)
    _, rcore, rpre = _parse_wren(right)
    c = _cmp_int_tuple(lcore, rcore)
    if c != 0:
        return c
    if lpre is None and rpre is None:
        return 0
    if lpre is None:
        return 1
    if rpre is None:
        return -1
    for i in range(max(len(lpre), len(rpre))):
        if i >= len(lpre):
            return -1
        if i >= len(rpre):
            return 1
        lk, lv, _ = lpre[i]
        rk, rv, _ = rpre[i]
        if lk != rk:
            # numeric identifier is newer than alphanumeric one
            return 1 if lk == 0 else -1
        if lk == 0:
            c = _cmp_int(int(lv), int(rv))
        else:
            if lv < rv:
                c = -1
            elif lv > rv:
                c = 1
            else:
                c = 0
        if c != 0:
            return c
    return 0


def _cmp_heron_release(lr: tuple, rr: tuple) -> int:
    n = max(len(lr), len(rr))
    for i in range(n):
        a = lr[i] if i < len(lr) else 0
        b = rr[i] if i < len(rr) else 0
        c = _cmp_int(a, b)
        if c != 0:
            return c
    return 0


def _cmp_heron(left: str, right: str) -> int:
    _, le, lr, lk, ln = _parse_heron(left)
    _, re_, rr, rk, rn = _parse_heron(right)
    c = _cmp_int(le, re_)
    if c != 0:
        return c
    c = _cmp_heron_release(lr, rr)
    if c != 0:
        return c
    c = _cmp_int(lk, rk)
    if c != 0:
        return c
    return _cmp_int(ln, rn)


def _cmp_crane_part(left: str, right: str) -> int:
    lr = _crane_split(left)
    rr = _crane_split(right)
    n = max(len(lr), len(rr))
    for i in range(n):
        lnd, ld = lr[i] if i < len(lr) else ("", None)
        rnd, rd = rr[i] if i < len(rr) else ("", None)
        # compare non-digit runs char by char
        ln = max(len(lnd), len(rnd))
        for j in range(ln):
            lch = lnd[j] if j < len(lnd) else None
            rch = rnd[j] if j < len(rnd) else None
            if lch == rch:
                continue
            # end of run vs char
            if lch is None:
                lo = (1, "")
            else:
                lo = _crane_char_order(lch)
            if rch is None:
                ro = (1, "")
            else:
                ro = _crane_char_order(rch)
            if lo < ro:
                return -1
            if lo > ro:
                return 1
        # compare digit runs as numbers; empty/None is 0
        lv = ld if ld is not None else 0
        rv = rd if rd is not None else 0
        c = _cmp_int(lv, rv)
        if c != 0:
            return c
    return 0


def _cmp_crane(left: str, right: str) -> int:
    _, le, lu, lr = _parse_crane(left)
    _, re_, ru, rr = _parse_crane(right)
    c = _cmp_int(le, re_)
    if c != 0:
        return c
    c = _cmp_crane_part(lu, ru)
    if c != 0:
        return c
    return _cmp_crane_part(lr, rr)


def _version_sort_key(version: str, ecosystem: str):
    # produce a comparable key by using a wrapper
    return (0, version)  # fallback unused


class _VersionKey:
    __slots__ = ("ecosystem", "version")
    def __init__(self, version: str, ecosystem: str):
        self.version = version
        self.ecosystem = ecosystem
    def __lt__(self, other):
        return version_compare(self.version, other.version, self.ecosystem) < 0
    def __gt__(self, other):
        return version_compare(self.version, other.version, self.ecosystem) > 0
    def __eq__(self, other):
        return version_compare(self.version, other.version, self.ecosystem) == 0


def version_key(version: str, ecosystem: str):
    return _VersionKey(version, ecosystem)


def version_compare(left: str, right: str, ecosystem: str = "plain") -> int:
    if ecosystem == "plain":
        return _cmp_plain(left, right)
    if ecosystem == "wren":
        return _cmp_wren(left, right)
    if ecosystem == "heron":
        return _cmp_heron(left, right)
    if ecosystem == "crane":
        return _cmp_crane(left, right)
    return _cmp_plain(left, right)


def check_range(range_value, ecosystem: str = "plain") -> None:
    """Validate a range object; raise ValidationError when it is not one."""
    if not isinstance(range_value, dict):
        raise ValidationError("range must be an object")
    if set(range_value) != {"introduced", "fixed"}:
        raise ValidationError("range must have exactly introduced and fixed")
    for key in ("introduced", "fixed"):
        value = range_value[key]
        if value is not None and not is_version(value, ecosystem):
            raise ValidationError(f"range {key} must be a version or null")
    if range_value["introduced"] is not None and range_value["fixed"] is not None:
        if version_compare(range_value["introduced"], range_value["fixed"], ecosystem) >= 0:
            raise ValidationError("introduced must be older than fixed")


def _try_check_range(range_value, ecosystem: str) -> bool:
    try:
        check_range(range_value, ecosystem)
        return True
    except ValidationError:
        return False


def version_in_range(version: str, range_value: dict, ecosystem: str = "plain") -> bool:
    introduced = range_value["introduced"]
    fixed = range_value["fixed"]
    if introduced is not None and version_compare(version, introduced, ecosystem) < 0:
        return False
    if fixed is not None and version_compare(version, fixed, ecosystem) >= 0:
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
        "as_of_floor": 0,
        "known_floor": 0,
        "scan_floor": 0,
        "next_seq": 1,
        "day_transitions": [],
        "releases": [],
        "advisories": [],
        "scans": [],
        "changes": [],
        "plans": [],
        "exposures": [],
        "yanks": [],
        "freezes": [],
        "acceptances": [],
        "advisory_amendments": [],  # S4 history (moment order by request acceptance)
        "advisory_withdrawals": [], # S4 history
        "advisory_exploit_events": [], # S4 history (includes since)
        "token_history": [],  # every token ever held, for 409 token_taken
        "new_tokens": [],     # records of tokens minted by POST /tokens
        "idempotency": {},    # caller identity -> key -> recorded response
    }


def _dir_fsync() -> None:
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


def _atomic_write_bytes(target_path: str, payload: bytes, prefix: str = ".state-") -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    handle_fd, tmp_path = tempfile.mkstemp(prefix=prefix, suffix=".tmp", dir=DATA_DIR)
    try:
        with os.fdopen(handle_fd, "wb") as handle:
            if payload:
                handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target_path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    _dir_fsync()


def persist_snapshot(state: dict, gen: int) -> None:
    """Commit full ``state`` snapshot durably and reset the journal."""
    snapshot = dict(state)
    snapshot["_journal_gen"] = gen
    payload = json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode("utf-8")
    _atomic_write_bytes(STATE_FILE, payload, prefix=".state-")
    _atomic_write_bytes(JOURNAL_FILE, b"", prefix=".journal-")


def persist(state: dict) -> None:
    """Commit ``state`` durably via full snapshot + empty journal reset."""
    global SNAPSHOT_GEN, JOURNAL_SEQ, JOURNAL_BYTES
    SNAPSHOT_GEN = max(SNAPSHOT_GEN, 0) + 1
    persist_snapshot(state, SNAPSHOT_GEN)
    JOURNAL_SEQ = 0
    JOURNAL_BYTES = 0


def append_journal(ops: list) -> None:
    """Append a CRC-protected diff record to ``JOURNAL_FILE`` and fsync; compact if > 1 MiB."""
    global SNAPSHOT_GEN, JOURNAL_SEQ, JOURNAL_BYTES
    if not ops:
        return
    os.makedirs(DATA_DIR, exist_ok=True)
    if not os.path.exists(STATE_FILE):
        SNAPSHOT_GEN = max(SNAPSHOT_GEN, 1)
        persist_snapshot(empty_state(), SNAPSHOT_GEN)
        JOURNAL_SEQ = 0
        JOURNAL_BYTES = 0
    JOURNAL_SEQ += 1
    payload_bytes = json.dumps(
        {"gen": SNAPSHOT_GEN, "seq": JOURNAL_SEQ, "ops": ops},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    crc_hex = f"{zlib.crc32(payload_bytes) & 0xFFFFFFFF:08x}".encode("ascii")
    line = crc_hex + b" " + payload_bytes + b"\n"
    need_dir_sync = not os.path.exists(JOURNAL_FILE)
    with open(JOURNAL_FILE, "ab") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())
    if need_dir_sync:
        _dir_fsync()
    JOURNAL_BYTES = os.path.getsize(JOURNAL_FILE)
    if JOURNAL_BYTES > JOURNAL_COMPACT_BYTES:
        persist(STATE)


def _apply_ops(state: dict, ops: list) -> None:
    """Apply a list of journal diff operations to ``state`` in-place."""
    for op in ops:
        kind = op[0]
        if kind == "set_field":
            state[op[1]] = op[2]
        elif kind == "set_dict_key":
            state.setdefault(op[1], {})[op[2]] = op[3]
        elif kind == "set_idem":
            state.setdefault("idempotency", {}).setdefault(op[1], {})[op[2]] = op[3]
        elif kind == "add_token_history":
            state["token_history"] = sorted(set(state.get("token_history", [])) | {op[1]})
        elif kind == "append":
            state.setdefault(op[1], []).extend(op[2])
        elif kind == "patch_adv":
            adv_id, fields = op[1], op[2]
            for adv in state.get("advisories", []):
                if adv.get("advisory_id") == adv_id:
                    adv.update(fields)
                    break
        elif kind == "sync_exposures":
            del_set = {(pair[0], pair[1]) for pair in op[1]}
            exp_map = {
                (e["deployment_id"], e["advisory_id"]): e
                for e in state.get("exposures", [])
                if (e["deployment_id"], e["advisory_id"]) not in del_set
            }
            for e in op[2]:
                exp_map[(e["deployment_id"], e["advisory_id"])] = e
            state["exposures"] = [exp_map[k] for k in sorted(exp_map)]
        elif kind == "mark_exp_exploited":
            adv_id = op[1]
            for e in state.get("exposures", []):
                if e.get("advisory_id") == adv_id and not e.get("exploited"):
                    e["exploited"] = True
        elif kind == "patch_exposures_overdue":
            upd_map = {(u[0], u[1]): u[2] for u in op[1]}
            for e in state.get("exposures", []):
                key = (e["deployment_id"], e["advisory_id"])
                if key in upd_map:
                    e["overdue"] = upd_map[key]


def _capture_pre_mutation_state() -> dict:
    PENDING_OPS.clear()
    TOUCHED_IDEM.clear()
    return {
        "scalars": {k: STATE.get(k) for k in SCALAR_INT_KEYS},
        "tokens": dict(STATE.get("tokens", {})),
        "append_lens": {k: len(STATE.get(k, [])) for k in APPEND_ONLY_LIST_KEYS},
        "adv_len": len(STATE.get("advisories", [])),
    }


def _collect_diff_ops(pre: dict) -> list:
    ops = []
    for k, old_v in pre["scalars"].items():
        new_v = STATE.get(k)
        if new_v != old_v:
            ops.append(["set_field", k, new_v])
    new_tokens = STATE.get("tokens", {})
    if new_tokens != pre["tokens"]:
        ops.append(["set_field", "tokens", dict(new_tokens)])
    for k, old_len in pre["append_lens"].items():
        lst = STATE.get(k, [])
        if len(lst) > old_len:
            ops.append(["append", k, lst[old_len:]])
    advs = STATE.get("advisories", [])
    if len(advs) > pre["adv_len"]:
        ops.append(["append", "advisories", advs[pre["adv_len"]:]])
    if PENDING_OPS:
        ops.extend(PENDING_OPS)
    seen_idem = set()
    for identity, key in TOUCHED_IDEM:
        if (identity, key) in seen_idem:
            continue
        seen_idem.add((identity, key))
        entry = STATE.get("idempotency", {}).get(identity, {}).get(key)
        if entry is not None:
            ops.append(["set_idem", identity, key, entry])
    return ops


def _ensure_event_seqs(state: dict) -> None:
    """Ensure every moment-ordered event has a deterministic seq/pub_seq and valid next_seq."""
    max_seq = 0
    missing = []
    for idx, adv in enumerate(state.get("advisories", [])):
        if isinstance(adv, dict):
            if "pub_seq" in adv and is_int(adv["pub_seq"]) and adv["pub_seq"] >= 1:
                max_seq = max(max_seq, adv["pub_seq"])
            else:
                missing.append((adv.get("published_day", 0), 0, idx, "adv", adv))
    for idx, scan in enumerate(state.get("scans", [])):
        if isinstance(scan, dict):
            if "seq" in scan and is_int(scan["seq"]) and scan["seq"] >= 1:
                max_seq = max(max_seq, scan["seq"])
            else:
                missing.append((scan.get("day", 0), 1, idx, "scan", scan))
    for idx, ch in enumerate(state.get("changes", [])):
        if isinstance(ch, dict):
            if "seq" in ch and is_int(ch["seq"]) and ch["seq"] >= 1:
                max_seq = max(max_seq, ch["seq"])
            else:
                missing.append((ch.get("day", 0), 2, idx, "change", ch))
    for idx, ev in enumerate(state.get("advisory_amendments", [])):
        if isinstance(ev, dict):
            if "seq" in ev and is_int(ev["seq"]) and ev["seq"] >= 1:
                max_seq = max(max_seq, ev["seq"])
            else:
                missing.append((ev.get("day", 0), 3, idx, "amend", ev))
    for idx, ev in enumerate(state.get("advisory_withdrawals", [])):
        if isinstance(ev, dict):
            if "seq" in ev and is_int(ev["seq"]) and ev["seq"] >= 1:
                max_seq = max(max_seq, ev["seq"])
            else:
                missing.append((ev.get("day", 0), 4, idx, "withdraw", ev))
    for idx, ev in enumerate(state.get("advisory_exploit_events", [])):
        if isinstance(ev, dict):
            if "seq" in ev and is_int(ev["seq"]) and ev["seq"] >= 1:
                max_seq = max(max_seq, ev["seq"])
            else:
                missing.append((ev.get("day", 0), 5, idx, "exploit", ev))
    for idx, acc in enumerate(state.get("acceptances", [])):
        if isinstance(acc, dict):
            if "seq" in acc and is_int(acc["seq"]) and acc["seq"] >= 1:
                max_seq = max(max_seq, acc["seq"])
            else:
                missing.append((acc.get("from", 0), 6, idx, "accept", acc))
    if missing:
        missing.sort(key=lambda item: (item[0], item[1], item[2]))
        cur = max_seq + 1
        for _, _, _, kind, obj in missing:
            if kind == "adv":
                obj["pub_seq"] = cur
            else:
                obj["seq"] = cur
            cur += 1
        max_seq = cur - 1
    for t in state.get("day_transitions", []):
        if isinstance(t, dict) and "seq" in t and is_int(t["seq"]) and t["seq"] >= 1:
            max_seq = max(max_seq, t["seq"])
    existing_next = state.get("next_seq", 1)
    if not is_int(existing_next) or existing_next < 1:
        existing_next = 1
    state["next_seq"] = max(existing_next, max_seq + 1)


def _reconstruct_day_transitions(state: dict) -> None:
    events = []
    for adv in state.get("advisories", []):
        if isinstance(adv, dict) and "pub_seq" in adv:
            events.append((adv["pub_seq"], adv.get("published_day", 0)))
    for scan in state.get("scans", []):
        if isinstance(scan, dict) and "seq" in scan:
            events.append((scan["seq"], scan.get("day", 0)))
    for ch in state.get("changes", []):
        if isinstance(ch, dict) and "seq" in ch:
            events.append((ch["seq"], ch.get("day", 0)))
    for ev in state.get("advisory_amendments", []):
        if isinstance(ev, dict) and "seq" in ev:
            events.append((ev["seq"], ev.get("day", 0)))
    for ev in state.get("advisory_withdrawals", []):
        if isinstance(ev, dict) and "seq" in ev:
            events.append((ev["seq"], ev.get("day", 0)))
    for ev in state.get("advisory_exploit_events", []):
        if isinstance(ev, dict) and "seq" in ev:
            events.append((ev["seq"], ev.get("day", 0)))
    for acc in state.get("acceptances", []):
        if isinstance(acc, dict) and "seq" in acc:
            events.append((acc["seq"], acc.get("from", 0)))
    events.sort()
    transitions = []
    cur_high = 0
    for seq, day in events:
        if day > cur_high:
            transitions.append({"day": day, "seq": seq})
            cur_high = day
    highest = state.get("highest_day", 0)
    if cur_high < highest:
        seq = state.get("next_seq", 1)
        state["next_seq"] = seq + 1
        transitions.append({"day": highest, "seq": seq})
    state["day_transitions"] = transitions


def _normalize_state(state: dict) -> dict:
    state.setdefault("releases", [])
    state.setdefault("advisories", [])
    state.setdefault("scans", [])
    state.setdefault("changes", [])
    state.setdefault("plans", [])
    state.setdefault("exposures", [])
    state.setdefault("yanks", [])
    state.setdefault("freezes", [])
    state.setdefault("acceptances", [])
    state.setdefault("advisory_amendments", [])
    state.setdefault("advisory_withdrawals", [])
    state.setdefault("advisory_exploit_events", [])
    state.setdefault("day_transitions", [])
    state.setdefault("tokens", {})
    state.setdefault("idempotency", {})
    state.setdefault("as_of_floor", 0)
    state.setdefault("known_floor", 0)
    state.setdefault("scan_floor", 0)
    state.setdefault("next_seq", 1)
    for release in state["releases"]:
        if isinstance(release, dict):
            release.setdefault("ecosystem", "plain")
            release.setdefault("requires", [])
    for exposure in state["exposures"]:
        if isinstance(exposure, dict):
            exposure.setdefault("ecosystem", "plain")
    for advisory in state.get("advisories", []):
        if isinstance(advisory, dict):
            advisory.setdefault("ecosystem", "plain")
            if "initial_ranges" not in advisory:
                advisory["initial_ranges"] = [dict(r) for r in advisory.get("ranges", [])]
            if "initial_severity" not in advisory:
                advisory["initial_severity"] = advisory.get("severity", 0)
    for scan in state.get("scans", []):
        if isinstance(scan, dict):
            for pkg in scan.get("packages", []):
                if isinstance(pkg, dict):
                    pkg.setdefault("ecosystem", "plain")
    for yank in state.get("yanks", []):
        if isinstance(yank, dict):
            yank.setdefault("ecosystem", "plain")
    if not isinstance(state.get("deployment_initial"), dict):
        state["deployment_initial"] = {
            dep_id: {"criticality": dep.get("criticality"), "windows": list(dep.get("windows", []))}
            for dep_id, dep in (state.get("deployments") or {}).items()
            if isinstance(dep, dict)
        }
    _ensure_event_seqs(state)
    return state


def load_state() -> dict:
    """Load the latest durable snapshot and replay any valid committed journal records."""
    global SNAPSHOT_GEN, JOURNAL_SEQ, JOURNAL_BYTES
    SNAPSHOT_GEN = 0
    JOURNAL_SEQ = 0
    JOURNAL_BYTES = 0

    snap_gen = 0
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "rb") as handle:
                raw = handle.read()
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
        raw_gen = loaded.pop("_journal_gen", 0)
        snap_gen = raw_gen if is_int(raw_gen) and raw_gen >= 0 else 0
        has_transitions = "day_transitions" in loaded
        state = empty_state()
        state.update(loaded)
        state = _normalize_state(state)
        if not has_transitions:
            _reconstruct_day_transitions(state)
    else:
        state = empty_state()

    SNAPSHOT_GEN = snap_gen

    if not os.path.exists(JOURNAL_FILE):
        return state

    valid_offset = 0
    expected_seq = 1
    saw_stale_gen = False
    saw_current_gen = False
    saw_corrupt_tail = False
    max_gen_seen = snap_gen

    try:
        with open(JOURNAL_FILE, "rb") as handle:
            while True:
                raw_line = handle.readline()
                if not raw_line:
                    break
                if not raw_line.endswith(b"\n"):
                    print(f"warning: ignoring incomplete trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                stripped = raw_line[:-1]
                if stripped.endswith(b"\r"):
                    stripped = stripped[:-1]
                if not stripped:
                    valid_offset = handle.tell()
                    continue
                parts = stripped.split(b" ", 1)
                if len(parts) != 2 or len(parts[0]) != 8:
                    print(f"warning: ignoring corrupt trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                try:
                    expected_crc = int(parts[0], 16)
                except ValueError:
                    print(f"warning: ignoring corrupt trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                if (zlib.crc32(parts[1]) & 0xFFFFFFFF) != expected_crc:
                    print(f"warning: ignoring CRC-mismatch trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                try:
                    rec = json.loads(parts[1])
                except ValueError:
                    print(f"warning: ignoring invalid JSON trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                if (
                    not isinstance(rec, dict)
                    or not is_int(rec.get("gen"))
                    or not is_int(rec.get("seq"))
                    or not isinstance(rec.get("ops"), list)
                ):
                    print(f"warning: ignoring malformed trailing record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                rec_gen = rec["gen"]
                rec_seq = rec["seq"]
                max_gen_seen = max(max_gen_seen, rec_gen)
                if rec_gen != snap_gen:
                    if rec_gen < snap_gen:
                        saw_stale_gen = True
                        valid_offset = handle.tell()
                        continue
                    print(f"warning: ignoring out-of-epoch record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                if rec_seq != expected_seq:
                    print(f"warning: ignoring out-of-sequence record in {JOURNAL_FILE}", file=sys.stderr)
                    saw_corrupt_tail = True
                    break
                _apply_ops(state, rec["ops"])
                saw_current_gen = True
                expected_seq += 1
                valid_offset = handle.tell()
    except OSError as exc:
        print(f"warning: cannot read {JOURNAL_FILE}: {exc}", file=sys.stderr)
        return state

    SNAPSHOT_GEN = max(snap_gen, max_gen_seen)
    JOURNAL_SEQ = expected_seq - 1
    JOURNAL_BYTES = valid_offset

    if saw_stale_gen and not saw_current_gen:
        SNAPSHOT_GEN = snap_gen
        _atomic_write_bytes(JOURNAL_FILE, b"", prefix=".journal-")
        JOURNAL_SEQ = 0
        JOURNAL_BYTES = 0
    elif saw_corrupt_tail:
        try:
            with open(JOURNAL_FILE, "r+b") as handle:
                handle.truncate(valid_offset)
                handle.flush()
                os.fsync(handle.fileno())
            JOURNAL_BYTES = valid_offset
        except OSError as exc:
            print(f"warning: cannot truncate {JOURNAL_FILE}: {exc}", file=sys.stderr)

    if JOURNAL_BYTES > JOURNAL_COMPACT_BYTES:
        persist(state)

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
    state["deployment_initial"] = {
        dep_id: {"criticality": dep["criticality"], "windows": list(dep["windows"])}
        for dep_id, dep in state["deployments"].items()
    }
    state["as_of_floor"] = 0
    state["known_floor"] = 0
    state["scan_floor"] = 0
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
    TOUCHED_IDEM.append((identity, key))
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
            "next_seq": state.get("next_seq", 1),
            "day_transitions": [dict(t) for t in state.get("day_transitions", [])],
            "as_of_floor": state.get("as_of_floor", 0),
            "known_floor": state.get("known_floor", 0),
            "scan_floor": state.get("scan_floor", 0),
            "releases": [dict(r, requires=[dict(req, range=dict(req["range"])) for req in r.get("requires", [])]) for r in state["releases"]],
            "advisories": list(state["advisories"]),
            "scans": list(state["scans"]),
            "changes": list(state["changes"]),
            "plans": list(state["plans"]),
            "exposures": list(state["exposures"]),
            "yanks": list(state.get("yanks", [])),
            "freezes": list(state.get("freezes", [])),
            "acceptances": [dict(acc) for acc in state.get("acceptances", [])],
            "advisory_amendments": [
                dict(ev, **({"ranges": [dict(r) for r in ev["ranges"]]} if "ranges" in ev else {}))
                for ev in state.get("advisory_amendments", [])
            ],
            "advisory_withdrawals": [
                dict(ev)
                for ev in state.get("advisory_withdrawals", [])
            ],
            "advisory_exploit_events": [
                dict(ev)
                for ev in state.get("advisory_exploit_events", [])
            ],
            "token_history": list(state["token_history"]),
            "new_tokens": list(state["new_tokens"]),
            "idempotency": state["idempotency"],
            "deployment_initial": {
                dep_id: {"criticality": v.get("criticality"), "windows": list(v.get("windows", []))}
                for dep_id, v in sorted((state.get("deployment_initial") or {}).items())
            },
        },
    }


# ---------------------------------------------------------------------------
# routing
# ---------------------------------------------------------------------------

ROUTES = [
    ("health", ["health"], {"GET"}),
    ("reset", ["_test", "reset"], {"POST"}),
    ("export", ["_test", "export"], {"GET"}),
    ("import", ["_test", "import"], {"POST"}),
    ("dashboard", ["dashboard"], {"GET"}),
    ("tokens", ["tokens"], {"POST"}),
    ("releases", ["releases"], {"POST"}),
    ("yanks", ["yanks"], {"POST"}),
    ("advisories", ["advisories"], {"POST"}),
    ("advisory", ["advisories", None], {"GET"}),
    ("advisory_exploited", ["advisories", None, "exploited"], {"POST"}),
    ("advisory_amendments", ["advisories", None, "amendments"], {"POST"}),
    ("advisory_withdrawal", ["advisories", None, "withdrawal"], {"POST"}),
    ("deployment_scans", ["deployments", None, "scans"], {"POST"}),
    ("deployment", ["deployments", None], {"GET"}),
    ("deployment_changes", ["deployments", None, "changes"], {"POST"}),
    ("exposures", ["exposures"], {"GET"}),
    ("summary", ["summary"], {"GET"}),
    ("plans", ["plans"], {"POST"}),
    ("freezes", ["freezes"], {"POST"}),
    ("acceptances", ["acceptances"], {"POST"}),
]

# State-changing endpoints that require an Idempotency-Key.
IDEMPOTENCY_ROUTES = {
    "releases", "yanks", "advisories", "advisory_exploited", "advisory_amendments", "advisory_withdrawal",
    "deployment_scans", "deployment_changes", "freezes", "acceptances", "plans", "tokens",
}

ROLE_TABLE = {
    "releases": {"feed"},
    "yanks": {"feed"},
    "advisories": {"feed"},
    "advisory": {"ops"},
    "advisory_exploited": {"feed"},
    "advisory_amendments": {"feed"},
    "advisory_withdrawal": {"feed"},
    "deployment_scans": {"scanner"},
    "deployment_changes": {"ops"},
    "freezes": {"ops", "team"},  # team = any team caller, ownership checked separately
    "acceptances": {"ops", "team"},  # team = any team caller, ownership checked separately
    "plans": {"ops"},
    "summary": {"ops"},
    "tokens": {"ops"},
}

NO_AUTH_ROUTES = {"health", "reset", "export", "import", "dashboard"}
LOCKLESS_ROUTES = {"health", "dashboard"}
HEAVY_READ_ROUTES = {"exposures", "summary", "export"}
READ_ROUTES = {"advisory", "deployment"} | HEAVY_READ_ROUTES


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
            if pat is None:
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
    allowed = ROLE_TABLE[route]
    if "team" in allowed:
        return (set(allowed) - {"team"}) | {"team:" + team_id for team_id in STATE["teams"]}
    return allowed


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
    elif route == "freezes":
        # ownership checked during business after body validation? but spec says unknown/other team 404.
        # body not parsed here; handled in business.
        pass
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


def _validate_ecosystem_field(body: dict, allowed: set) -> str:
    if "ecosystem" in body:
        if not is_ecosystem(body["ecosystem"]):
            raise ValidationError("ecosystem must be plain, wren, heron, or crane")
        allowed = set(allowed) | {"ecosystem"}
    return "plain" if "ecosystem" not in body else body["ecosystem"]


def _validate_requires_field(body: dict, ecosystem: str, package_name: str) -> list:
    requires = body.get("requires", [])
    if not isinstance(requires, list) or len(requires) > 10:
        raise ValidationError("requires must be a list of at most 10 requirements")
    seen = set()
    normalized = []
    for req in requires:
        if not isinstance(req, dict):
            raise ValidationError("requirement must be an object")
        expected = {"package", "range"}
        missing = expected - set(req)
        if missing:
            raise ValidationError(f"missing fields {sorted(missing)}")
        unknown = set(req) - expected
        if unknown:
            raise ValidationError(f"unknown fields {sorted(unknown)}")
        dep_pkg = req["package"]
        if not is_package(dep_pkg):
            raise ValidationError("invalid package")
        if dep_pkg == package_name:
            raise ValidationError("requirement cannot name the release's own package")
        if dep_pkg in seen:
            raise ValidationError("duplicate requirement package")
        seen.add(dep_pkg)
        check_range(req["range"], ecosystem)
        rng = req["range"]
        normalized.append({
            "package": dep_pkg,
            "range": {
                k: rng[k] for k in ("introduced", "fixed") if k in rng
            },
        })
    return normalized


def validate_mutation_body(route: str, body, advisory=None) -> None:
    """Validate request shape before retries, days, or business state checks."""
    if route == "tokens":
        validate_tokens_body(body)
        return
    fields = {
        "releases": {"package", "version", "day"},
        "yanks": {"package", "version", "day"},
        "advisories": {"advisory_id", "package", "ranges", "severity", "likelihood", "day"},
        "advisory_exploited": {"day", "since"},
        "advisory_amendments": {"day", "ranges", "severity"},
        "advisory_withdrawal": {"day"},
        "deployment_scans": {"day", "packages"},
        "freezes": {"deployment_id", "from", "until", "day"},
        "acceptances": {"deployment_id", "advisory_id", "until", "day"},
        "plans": {"day", "slots"},
    }
    if route == "deployment_changes":
        if not isinstance(body, dict):
            raise ValidationError("expected an object")
        if "day" not in body or not set(body) & {"criticality", "windows"}:
            raise ValidationError("change requires day and criticality or windows")
        unknown = set(body) - {"day", "criticality", "windows"}
        if unknown:
            raise ValidationError(f"unknown fields {sorted(unknown)}")
    else:
        if not isinstance(body, dict):
            raise ValidationError("expected an object")
        expected = set(fields[route])
        if route in ("releases", "yanks", "advisories") and "ecosystem" in body:
            # validate ecosystem value early (and allow field)
            if not is_ecosystem(body["ecosystem"]):
                raise ValidationError("ecosystem must be plain, wren, heron, or crane")
            expected = expected | {"ecosystem"}
        if route == "releases" and "requires" in body:
            expected = expected | {"requires"}
        missing = expected - set(body)
        # S4: exploited.since is optional; amendment requires day plus ranges/severity (at least one) handled above
        if route == "advisory_exploited":
            missing = {"day"} - set(body)
        elif route == "advisory_amendments":
            missing = {"day"} - set(body)
        elif route == "advisory_withdrawal":
            missing = {"day"} - set(body)
        if missing:
            raise ValidationError(f"missing fields {sorted(missing)}")
        unknown = set(body) - expected
        if unknown:
            raise ValidationError(f"unknown fields {sorted(unknown)}")
    if route in ("releases", "yanks", "advisories") and "ecosystem" in body and not is_ecosystem(body["ecosystem"]):
        raise ValidationError("ecosystem must be plain, wren, heron, or crane")
    ecosystem = body.get("ecosystem", "plain") if route in ("releases", "yanks", "advisories") else "plain"
    if route in ("releases", "yanks", "advisories") and not is_ecosystem(ecosystem):
        raise ValidationError("ecosystem must be plain, wren, heron, or crane")
    if not is_day(body["day"]):
        raise ValidationError("day must be an integer >= 0")
    if "package" in body and not is_package(body["package"]):
        raise ValidationError("invalid package")
    if route == "releases" and not is_version(body["version"], ecosystem):
        raise ValidationError("invalid version")
    if route == "releases":
        _validate_requires_field(body, ecosystem, body["package"])
    if route == "yanks":
        if not is_version(body["version"], ecosystem):
            raise ValidationError("invalid version")
    if route == "advisories":
        if not is_id(body["advisory_id"]):
            raise ValidationError("invalid advisory_id")
        ranges = body["ranges"]
        if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
            raise ValidationError("ranges must contain 1 to 10 ranges")
        for value in ranges:
            check_range(value, ecosystem)
        for field, upper in (("severity", 100), ("likelihood", 1000)):
            if not is_int(body[field]) or not 0 <= body[field] <= upper:
                raise ValidationError(f"invalid {field}")
    if route == "advisory_exploited":
        if "since" in body:
            since = body["since"]
            if not is_day(since) or since > body["day"]:
                raise ValidationError("since invalid")
    if route == "advisory_amendments":
        if "ranges" not in body and "severity" not in body:
            raise ValidationError("amendment must include ranges or severity")
        if "ranges" in body:
            ranges = body["ranges"]
            if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
                raise ValidationError("ranges must contain 1 to 10 ranges")
            for value in ranges:
                if advisory is not None:
                    check_range(value, advisory.get("ecosystem", "plain"))
                else:
                    if not isinstance(value, dict):
                        raise ValidationError("range must be an object")
                    if set(value) != {"introduced", "fixed"}:
                        raise ValidationError("range must have exactly introduced and fixed")
                    for key in ("introduced", "fixed"):
                        if value[key] is not None and not isinstance(value[key], str):
                            raise ValidationError(f"range {key} must be a version or null")
                    if not any(_try_check_range(value, eco) for eco in ECOSYSTEMS):
                        raise ValidationError("range is invalid")
        if "severity" in body:
            sev = body["severity"]
            if not is_int(sev) or not 0 <= sev <= 100:
                raise ValidationError("invalid severity")
    if route == "deployment_scans":
        if not isinstance(body["packages"], list):
            raise ValidationError("packages must be a list")
        seen = set()
        for package in body["packages"]:
            if not isinstance(package, dict):
                raise ValidationError("scan package must be an object")
            expected_pkg = {"package", "version"}
            if "ecosystem" in package:
                if not is_ecosystem(package["ecosystem"]):
                    raise ValidationError("ecosystem must be plain, wren, heron, or crane")
                expected_pkg = {"package", "version", "ecosystem"}
            missing = expected_pkg - set(package)
            if missing:
                raise ValidationError(f"missing fields {sorted(missing)}")
            unknown = set(package) - expected_pkg
            if unknown:
                raise ValidationError(f"unknown fields {sorted(unknown)}")
            pkg_ecosystem = package.get("ecosystem", "plain")
            if not is_package(package["package"]) or not is_version(package["version"], pkg_ecosystem):
                raise ValidationError("invalid scan package or version")
            key = (pkg_ecosystem, package["package"])
            if key in seen:
                raise ValidationError("duplicate scan package")
            seen.add(key)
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
    if route == "freezes":
        if not is_id(body["deployment_id"]):
            raise ValidationError("deployment_id must be a valid id")
        for field in ("from", "until", "day"):
            if not is_day(body[field]):
                raise ValidationError(f"{field} must be an integer >= 0")
        if body["from"] < body["day"]:
            raise ValidationError("from must be >= day")
        if body["until"] < body["from"]:
            raise ValidationError("until must be >= from")
    if route == "acceptances":
        if not is_id(body["deployment_id"]):
            raise ValidationError("deployment_id must be a valid id")
        if not is_id(body["advisory_id"]):
            raise ValidationError("advisory_id must be a valid id")
        if not is_day(body["until"]):
            raise ValidationError("until must be an integer >= 0")
        if body["until"] < body["day"]:
            raise ValidationError("until must be >= day")
    if route == "plans":
        if not is_int(body["slots"]) or not 0 <= body["slots"] <= 1000:
            raise ValidationError("slots must be an integer 0..1000")


DASHBOARD_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Exposure Dashboard</title>
<style>
body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;margin:16px;line-height:1.4;color:#111;background:#f7f7f5}
main{max-width:1100px;margin:0 auto}
h1{margin:0 0 12px;font-size:24px}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:end;margin-bottom:12px}
label{display:flex;flex-direction:column;gap:4px;font-size:14px}
input,select,button{font:inherit;padding:8px 10px;border:1px solid #999;border-radius:4px;background:#fff;color:#111}
button{cursor:pointer}
#dashboard-error{margin:10px 0;padding:10px;border:1px solid #b00020;background:#fff1f1;color:#7a0014}
.hidden{display:none}
#summary{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin:12px 0}
.card{padding:10px;border:1px solid #ccc;background:#fff;border-radius:4px}
.card .label{font-size:12px;color:#444}
.card .value{font-size:22px;font-weight:600}
table{width:100%;border-collapse:collapse;background:#fff}
th,td{border:1px solid #ccc;padding:8px;text-align:left;vertical-align:top;font-size:14px}
th{background:#efefec}
</style>
</head>
<body>
<main>
  <h1>Exposure Dashboard</h1>
  <div class="row">
    <label>Ops token
      <input id="dashboard-token" data-testid="dashboard-token" type="text" autocomplete="off" spellcheck="false">
    </label>
    <label>Ecosystem
      <select id="exposures-ecosystem" data-testid="exposures-ecosystem">
        <option value="">All ecosystems</option>
        <option value="plain">plain</option>
        <option value="wren">wren</option>
        <option value="heron">heron</option>
        <option value="crane">crane</option>
      </select>
    </label>
    <button id="dashboard-open" data-testid="dashboard-open" type="button">Open</button>
    <button id="dashboard-refresh" data-testid="dashboard-refresh" type="button">Refresh</button>
  </div>
  <div id="dashboard-error" data-testid="dashboard-error" class="hidden" role="alert"></div>
  <div id="summary-mount"></div>
  <div id="exposures-mount"></div>
</main>
<script>
(function () {
  var tokenInput = document.getElementById('dashboard-token');
  var ecoSelect = document.getElementById('exposures-ecosystem');
  var openBtn = document.getElementById('dashboard-open');
  var refreshBtn = document.getElementById('dashboard-refresh');
  var errorBox = document.getElementById('dashboard-error');
  var summaryMount = document.getElementById('summary-mount');
  var exposuresMount = document.getElementById('exposures-mount');

  function showError(message) {
    errorBox.textContent = message;
    errorBox.classList.remove('hidden');
  }
  function clearError() {
    errorBox.textContent = '';
    errorBox.classList.add('hidden');
  }
  function clearFleet() {
    summaryMount.textContent = '';
    exposuresMount.textContent = '';
  }

  function makeSummaryCard(testId, label, value) {
    var card = document.createElement('div');
    card.className = 'card';
    var l = document.createElement('div');
    l.className = 'label';
    l.textContent = label;
    var v = document.createElement('div');
    v.className = 'value';
    v.setAttribute('data-testid', testId);
    v.textContent = String(value);
    card.appendChild(l);
    card.appendChild(v);
    return card;
  }

  function renderSummary(summary) {
    summaryMount.textContent = '';
    var wrap = document.createElement('div');
    wrap.id = 'summary';
    wrap.appendChild(makeSummaryCard('summary-day', 'Day', summary.day));
    wrap.appendChild(makeSummaryCard('summary-open-exposures', 'Open exposures', summary.open_exposures));
    wrap.appendChild(makeSummaryCard('summary-overdue', 'Overdue', summary.overdue));
    wrap.appendChild(makeSummaryCard('summary-exploited-open', 'Exploited open', summary.exploited_open));
    wrap.appendChild(makeSummaryCard('summary-risk', 'Risk', summary.risk));
    summaryMount.appendChild(wrap);
  }

  function exposureState(exposure) {
    if (exposure.exploited) return 'exploited';
    if (exposure.overdue) return 'overdue';
    return 'open';
  }

  function renderExposures(exposures) {
    exposuresMount.textContent = '';
    var table = document.createElement('table');
    var thead = document.createElement('thead');
    var headRow = document.createElement('tr');
    ['Package', 'Version', 'Due', 'State'].forEach(function (name) {
      var th = document.createElement('th');
      th.textContent = name;
      headRow.appendChild(th);
    });
    thead.appendChild(headRow);
    table.appendChild(thead);
    var tbody = document.createElement('tbody');
    tbody.setAttribute('data-testid', 'exposures');
    exposures.forEach(function (exposure) {
      var base = 'exposure-' + exposure.deployment_id + '/' + exposure.advisory_id;
      var tr = document.createElement('tr');
      tr.setAttribute('data-testid', base);

      var tdPkg = document.createElement('td');
      tdPkg.setAttribute('data-testid', base + '-package');
      tdPkg.textContent = exposure.ecosystem + ' ' + exposure.package;
      tr.appendChild(tdPkg);

      var tdVer = document.createElement('td');
      tdVer.setAttribute('data-testid', base + '-version');
      tdVer.textContent = exposure.version;
      tr.appendChild(tdVer);

      var tdDue = document.createElement('td');
      tdDue.setAttribute('data-testid', base + '-due');
      tdDue.textContent = String(exposure.fix_by);
      tr.appendChild(tdDue);

      var tdState = document.createElement('td');
      tdState.setAttribute('data-testid', base + '-state');
      tdState.textContent = exposureState(exposure);
      tr.appendChild(tdState);

      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    exposuresMount.appendChild(table);
  }

  async function loadFleet() {
    var token = tokenInput.value;
    var eco = ecoSelect.value;
    clearError();
    var headers = { 'Authorization': 'Bearer ' + token };
    var summaryUrl = '/summary';
    var exposuresUrl = '/exposures?limit=50';
    if (eco) {
      exposuresUrl += '&ecosystem=' + encodeURIComponent(eco);
    }
    var summaryResp;
    var exposuresResp;
    try {
      summaryResp = await fetch(summaryUrl, { headers: headers });
      exposuresResp = await fetch(exposuresUrl, { headers: headers });
    } catch (err) {
      clearFleet();
      showError('Network error');
      return;
    }

    if (!summaryResp.ok || !exposuresResp.ok) {
      clearFleet();
      var msg = 'Request failed';
      var bad = !summaryResp.ok ? summaryResp : exposuresResp;
      try {
        var data = await bad.json();
        if (data && data.error && data.error.message) {
          msg = data.error.message;
        }
      } catch (_e) {
        msg = 'Request failed (' + bad.status + ')';
      }
      if (bad.status === 401 || bad.status === 403) {
        msg = 'Token is not the ops token';
      }
      showError(msg);
      return;
    }

    var summary;
    var exposuresData;
    try {
      summary = await summaryResp.json();
      exposuresData = await exposuresResp.json();
    } catch (err) {
      clearFleet();
      showError('Invalid response');
      return;
    }

    clearError();
    renderSummary(summary);
    renderExposures((exposuresData && exposuresData.exposures) ? exposuresData.exposures : []);
  }

  openBtn.addEventListener('click', function () { loadFleet(); });
  refreshBtn.addEventListener('click', function () { loadFleet(); });
})();
</script>
</body>
</html>'''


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

    def send_json_bytes(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def send_json(self, status: int, payload=None) -> None:
        body = b"" if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
        self.send_json_bytes(status, body)

    def send_html(self, status: int, html: str) -> None:
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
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
        return parse_qs(urlparse(self.path).query, keep_blank_values=True)

    def dispatch(self, method: str) -> None:
        global DIRTY, FULL_SNAPSHOT_NEEDED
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
            # Lockless paths: neither read nor mutate STATE or auth tables.
            if route == "health":
                self.send_json_bytes(200, _HEALTH_BODY)
                return
            if route == "dashboard":
                self.send_html(200, DASHBOARD_HTML)
                return
            # Resolve auth and path ownership against the same state snapshot as the handler.
            # Otherwise a token rotation/reset can race an already-authorized call.
            if route in READ_ROUTES:
                if route in HEAVY_READ_ROUTES:
                    with HEAVY_READ_SEM:
                        with RWLOCK.read_lock():
                            status, payload = self.authorized_business(route, ids, raw)
                            body = b"" if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
                else:
                    with RWLOCK.read_lock():
                        status, payload = self.authorized_business(route, ids, raw)
                        body = b"" if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
                self.send_json_bytes(status, body)
                return
            with RWLOCK.write_lock():
                snap = _capture_pre_mutation_state()
                try:
                    status, payload = self.authorized_business(route, ids, raw)
                    if DIRTY:
                        if FULL_SNAPSHOT_NEEDED:
                            persist(STATE)
                            FULL_SNAPSHOT_NEEDED = False
                        else:
                            append_journal(_collect_diff_ops(snap))
                        DIRTY = False
                finally:
                    PENDING_OPS.clear()
                    TOUCHED_IDEM.clear()
                    FULL_SNAPSHOT_NEEDED = False
                    DIRTY = False
                body = b"" if payload is None else json.dumps(payload, sort_keys=True).encode("utf-8")
            self.send_json_bytes(status, body)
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
        if route == "dashboard":
            return 200, DASHBOARD_HTML
        if route == "advisory":
            advisory = find_advisory(STATE, ids[0])
            if advisory is None:
                return 404, {"error": {"code": "not_found", "message": f"unknown advisory {ids[0]}"}}
            return 200, self._advisory_payload(advisory)
        if route == "deployment":
            deployment = find_deployment(STATE, ids[0])
            if deployment is None:
                return 404, {"error": {"code": "not_found", "message": f"unknown deployment {ids[0]}"}}
            query = self.query_params()
            as_of, err = self._parse_as_of(query)
            if err is not None:
                return err
            # reject unknown params? only as_of specified; keep tolerant for others? better reject unknown? spec doesn't say; safest ignore others.
            return 200, {"deployment": self._deployment_payload(ids[0], deployment, as_of=as_of)}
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
        global STATE, FULL_SNAPSHOT_NEEDED
        STATE = state
        FULL_SNAPSHOT_NEEDED = True
        touch()
        return 204, None

    def _validate_import_plan(self, plan, seen_days: set) -> None:
        if not isinstance(plan, dict):
            raise ValidationError("plan invalid")
        for key in ("day", "slots", "upgrades"):
            if key not in plan:
                raise ValidationError("plan missing field")
        allowed_plan = {"day", "slots", "upgrades"}
        unknown = set(plan) - allowed_plan
        if unknown:
            raise ValidationError(f"unknown fields {sorted(unknown)}")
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
            if not isinstance(upgrade, dict):
                raise ValidationError("plan upgrade invalid")
            allowed = {"deployment_id", "package", "version", "ecosystem"}
            for key in ("deployment_id", "package", "version"):
                if key not in upgrade:
                    raise ValidationError("plan upgrade missing field")
            unknown = set(upgrade) - allowed
            if unknown:
                raise ValidationError(f"unknown fields {sorted(unknown)}")
            if not is_id(upgrade["deployment_id"]):
                raise ValidationError(f"plan.upgrades[{index}].deployment_id invalid")
            ecosystem = upgrade.get("ecosystem", "plain")
            if not is_ecosystem(ecosystem):
                raise ValidationError("plan upgrade ecosystem invalid")
            if not is_package(upgrade["package"]):
                raise ValidationError(f"plan.upgrades[{index}].package invalid")
            if not is_version(upgrade["version"], ecosystem):
                raise ValidationError(f"plan.upgrades[{index}].version invalid")
            pair = (upgrade["deployment_id"], ecosystem, upgrade["package"])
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
        # S2 adds yanks/freezes; stage-1 exports won't have them. as_of_floor/deployment_initial are stage-3 internal.
        # S4 adds advisory_amendments/advisory_withdrawals/advisory_exploit_events (+ amended/withdrawn fields on advisories) and next_seq.
        allowed = set(expected) | {
            "yanks", "freezes", "acceptances", "as_of_floor", "known_floor", "scan_floor",
            "deployment_initial", "advisory_amendments", "advisory_withdrawals",
            "advisory_exploit_events", "next_seq", "day_transitions",
        }
        missing = expected - set(state)
        # tolerate missing yanks/freezes from stage-1 exports
        missing = {m for m in missing if m not in ("yanks", "freezes")}
        if missing:
            raise ValidationError(f"missing fields {sorted(missing)}")
        unknown = set(state) - allowed
        if unknown:
            raise ValidationError(f"unknown fields {sorted(unknown)}")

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
        if "next_seq" in state:
            if not is_int(state["next_seq"]) or state["next_seq"] < 1:
                raise ValidationError("next_seq invalid")
        if "as_of_floor" in state:
            if not is_day(state["as_of_floor"]) or state["as_of_floor"] > highest_day:
                raise ValidationError("as_of_floor invalid")
        if "known_floor" in state:
            if not is_day(state["known_floor"]) or state["known_floor"] > highest_day:
                raise ValidationError("known_floor invalid")
        if "scan_floor" in state:
            if not is_day(state["scan_floor"]) or state["scan_floor"] > highest_day:
                raise ValidationError("scan_floor invalid")

        releases = state["releases"]
        if not isinstance(releases, list):
            raise ValidationError("releases must be a list")
        norm_releases = []
        for index, release in enumerate(releases):
            if not isinstance(release, dict):
                raise ValidationError(f"releases[{index}] invalid")
            allowed = {"package", "version", "day", "ecosystem", "requires"}
            for key in ("package", "version", "day"):
                if key not in release:
                    raise ValidationError(f"releases[{index}] missing field")
            unknown = set(release) - allowed
            if unknown:
                raise ValidationError(f"unknown fields {sorted(unknown)}")
            ecosystem = release.get("ecosystem", "plain")
            if not is_ecosystem(ecosystem):
                raise ValidationError("release ecosystem invalid")
            if not is_package(release["package"]) or not is_version(release["version"], ecosystem) or not is_day(release["day"]):
                raise ValidationError(f"releases[{index}] invalid")
            if any(r.get("ecosystem", "plain") == ecosystem and r["package"] == release["package"] and version_compare(r["version"], release["version"], ecosystem) == 0 for r in norm_releases):
                raise ValidationError("duplicate release")
            reqs = _validate_requires_field(release, ecosystem, release["package"]) if "requires" in release else []
            norm_releases.append({"ecosystem": ecosystem, "package": release["package"], "version": release["version"], "day": release["day"], "requires": reqs})

        advisories = state["advisories"]
        if not isinstance(advisories, list):
            raise ValidationError("advisories must be a list")
        norm_advisories = []
        seen_adv = set()
        for index, adv in enumerate(advisories):
            if not isinstance(adv, dict):
                raise ValidationError("advisory invalid")
            allowed = {
                "advisory_id", "package", "ranges", "severity", "likelihood",
                "published_day", "exploited_day", "ecosystem", "amended_day",
                "withdrawn_day", "initial_ranges", "initial_severity", "pub_seq",
            }
            for key in ("advisory_id", "package", "ranges", "severity", "likelihood", "published_day", "exploited_day"):
                if key not in adv:
                    raise ValidationError("advisory missing field")
            unknown = set(adv) - allowed
            if unknown:
                raise ValidationError(f"unknown fields {sorted(unknown)}")
            adv_id = adv["advisory_id"]
            if not is_id(adv_id) or adv_id in seen_adv:
                raise ValidationError("advisory invalid")
            ecosystem = adv.get("ecosystem", "plain")
            if not is_ecosystem(ecosystem):
                raise ValidationError("advisory ecosystem invalid")
            if not is_package(adv["package"]):
                raise ValidationError("advisory package invalid")
            ranges = adv["ranges"]
            if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
                raise ValidationError("advisory ranges invalid")
            for value in ranges:
                check_range(value, ecosystem)
            if not is_int(adv["severity"]) or not 0 <= adv["severity"] <= 100:
                raise ValidationError("advisory severity invalid")
            if not is_int(adv["likelihood"]) or not 0 <= adv["likelihood"] <= 1000:
                raise ValidationError("advisory likelihood invalid")
            if not is_day(adv["published_day"]):
                raise ValidationError("advisory published_day invalid")
            exploited_day = adv["exploited_day"]
            if exploited_day is not None and not is_day(exploited_day):
                raise ValidationError("advisory exploited_day invalid")
            amended_day = adv.get("amended_day")
            withdrawn_day = adv.get("withdrawn_day")
            if amended_day is not None and not is_day(amended_day):
                raise ValidationError("advisory amended_day invalid")
            if withdrawn_day is not None and not is_day(withdrawn_day):
                raise ValidationError("advisory withdrawn_day invalid")
            if "initial_ranges" in adv:
                init_ranges = adv["initial_ranges"]
                if not isinstance(init_ranges, list) or not 1 <= len(init_ranges) <= 10:
                    raise ValidationError("advisory initial_ranges invalid")
                for value in init_ranges:
                    check_range(value, ecosystem)
            else:
                init_ranges = ranges
            if "initial_severity" in adv:
                if not is_int(adv["initial_severity"]) or not 0 <= adv["initial_severity"] <= 100:
                    raise ValidationError("advisory initial_severity invalid")
                init_severity = adv["initial_severity"]
            else:
                init_severity = adv["severity"]
            if "pub_seq" in adv and (not is_int(adv["pub_seq"]) or adv["pub_seq"] < 1):
                raise ValidationError("advisory pub_seq invalid")
            seen_adv.add(adv_id)
            norm_adv = {
                "advisory_id": adv_id,
                "ecosystem": ecosystem,
                "package": adv["package"],
                "ranges": [{"introduced": r["introduced"], "fixed": r["fixed"]} for r in ranges],
                "initial_ranges": [{"introduced": r["introduced"], "fixed": r["fixed"]} for r in init_ranges],
                "severity": adv["severity"],
                "initial_severity": init_severity,
                "likelihood": adv["likelihood"],
                "published_day": adv["published_day"],
                "exploited_day": exploited_day,
                "amended_day": amended_day,
                "withdrawn_day": withdrawn_day,
            }
            if "pub_seq" in adv:
                norm_adv["pub_seq"] = adv["pub_seq"]
            norm_advisories.append(norm_adv)

        scans = state["scans"]
        if not isinstance(scans, list):
            raise ValidationError("scans must be a list")
        norm_scans = []
        for index, scan in enumerate(scans):
            if not isinstance(scan, dict):
                raise ValidationError("scan invalid")
            for key in ("deployment_id", "day", "packages"):
                if key not in scan:
                    raise ValidationError("scan missing field")
            unknown = set(scan) - {"deployment_id", "day", "packages", "seq"}
            if unknown:
                raise ValidationError(f"unknown fields {sorted(unknown)}")
            if "seq" in scan and (not is_int(scan["seq"]) or scan["seq"] < 1):
                raise ValidationError("scan seq invalid")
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
                if not isinstance(pkg, dict):
                    raise ValidationError("scan package invalid")
                allowed = {"package", "version", "ecosystem"}
                for key in ("package", "version"):
                    if key not in pkg:
                        raise ValidationError("scan package missing field")
                unknown = set(pkg) - allowed
                if unknown:
                    raise ValidationError("scan package unknown field")
                ecosystem = pkg.get("ecosystem", "plain")
                if not is_ecosystem(ecosystem):
                    raise ValidationError("scan package ecosystem invalid")
                if not is_package(pkg["package"]) or not is_version(pkg["version"], ecosystem):
                    raise ValidationError("scan package invalid")
                key = (ecosystem, pkg["package"])
                if key in seen:
                    raise ValidationError("duplicate scan package")
                seen.add(key)
                norm_pkgs.append({"ecosystem": ecosystem, "package": pkg["package"], "version": pkg["version"]})
            norm_scan = {"deployment_id": scan["deployment_id"], "day": scan["day"], "packages": norm_pkgs}
            if "seq" in scan:
                norm_scan["seq"] = scan["seq"]
            norm_scans.append(norm_scan)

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
            if "seq" in change and (not is_int(change["seq"]) or change["seq"] < 1):
                raise ValidationError("change seq invalid")
            if not set(change) & {"criticality", "windows"} or set(change) - {"deployment_id", "day", "criticality", "windows", "seq"}:
                raise ValidationError("change fields invalid")
            entry = {"deployment_id": change["deployment_id"], "day": change["day"]}
            if "seq" in change:
                entry["seq"] = change["seq"]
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
                    {
                        "deployment_id": u["deployment_id"],
                        "ecosystem": u.get("ecosystem", "plain"),
                        "package": u["package"],
                        "version": u["version"],
                    }
                    for u in plan["upgrades"]
                ],
            })

        exposures = state["exposures"]
        if not isinstance(exposures, list):
            raise ValidationError("exposures must be a list")
        norm_exposures = []
        seen_exposure_keys = set()
        for exposure in exposures:
            if not isinstance(exposure, dict):
                raise ValidationError("exposure invalid")
            allowed = {"deployment_id", "advisory_id", "package", "version", "opened_day", "fix_by", "exploited", "overdue", "ecosystem"}
            for key in ("deployment_id", "advisory_id", "package", "version", "opened_day", "fix_by", "exploited", "overdue"):
                if key not in exposure:
                    raise ValidationError("exposure missing field")
            unknown = set(exposure) - allowed
            if unknown:
                raise ValidationError("exposure unknown field")
            if not is_id(exposure["deployment_id"]) or exposure["deployment_id"] not in dep_ids:
                raise ValidationError("exposure deployment invalid")
            if not is_id(exposure["advisory_id"]):
                raise ValidationError("exposure advisory invalid")
            ecosystem = exposure.get("ecosystem", "plain")
            if not is_ecosystem(ecosystem):
                raise ValidationError("exposure ecosystem invalid")
            if not is_package(exposure["package"]) or not is_version(exposure["version"], ecosystem):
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
                "ecosystem": ecosystem,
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

        yanks = state.get("yanks", [])
        if not isinstance(yanks, list):
            raise ValidationError("yanks must be a list")
        norm_yanks = []
        for index, yank in enumerate(yanks):
            if not isinstance(yank, dict):
                raise ValidationError("yank invalid")
            allowed = {"ecosystem", "package", "version", "day"}
            for key in ("package", "version", "day"):
                if key not in yank:
                    raise ValidationError("yank missing field")
            unknown = set(yank) - allowed
            if unknown:
                raise ValidationError("yank unknown field")
            ecosystem = yank.get("ecosystem", "plain")
            if not is_ecosystem(ecosystem):
                raise ValidationError("yank ecosystem invalid")
            if not is_package(yank["package"]) or not is_version(yank["version"], ecosystem) or not is_day(yank["day"]):
                raise ValidationError("yank invalid")
            if any(y.get("ecosystem", "plain") == ecosystem and y["package"] == yank["package"] and version_compare(y["version"], yank["version"], ecosystem) == 0 for y in norm_yanks):
                raise ValidationError("duplicate yank")
            norm_yanks.append({"ecosystem": ecosystem, "package": yank["package"], "version": yank["version"], "day": yank["day"]})

        freezes = state.get("freezes", [])
        if not isinstance(freezes, list):
            raise ValidationError("freezes must be a list")
        norm_freezes = []
        for index, freeze in enumerate(freezes):
            if not isinstance(freeze, dict):
                raise ValidationError("freeze invalid")
            allowed = {"deployment_id", "from", "until", "day"}
            for key in allowed:
                if key not in freeze:
                    raise ValidationError("freeze missing field")
            unknown = set(freeze) - allowed
            if unknown:
                raise ValidationError("freeze unknown field")
            if not is_id(freeze["deployment_id"]) or freeze["deployment_id"] not in dep_ids:
                raise ValidationError("freeze deployment invalid")
            for field in ("from", "until", "day"):
                if not is_day(freeze[field]):
                    raise ValidationError("freeze day invalid")
            if freeze["from"] < freeze["day"] or freeze["until"] < freeze["from"]:
                raise ValidationError("freeze range invalid")
            norm_freezes.append({
                "deployment_id": freeze["deployment_id"],
                "from": freeze["from"],
                "until": freeze["until"],
                "day": freeze["day"],
            })

        acceptances = state.get("acceptances", [])
        if not isinstance(acceptances, list):
            raise ValidationError("acceptances must be a list")
        norm_acceptances = []
        for index, acc in enumerate(acceptances):
            if not isinstance(acc, dict):
                raise ValidationError(f"acceptances[{index}] invalid")
            allowed_acc = {"deployment_id", "advisory_id", "from", "until", "seq"}
            for key in ("deployment_id", "advisory_id", "from", "until"):
                if key not in acc:
                    raise ValidationError(f"acceptances[{index}] missing {key}")
            unknown = set(acc) - allowed_acc
            if unknown:
                raise ValidationError(f"acceptances[{index}] unknown fields {sorted(unknown)}")
            if not is_id(acc["deployment_id"]) or acc["deployment_id"] not in dep_ids:
                raise ValidationError(f"acceptances[{index}].deployment_id invalid")
            if not is_id(acc["advisory_id"]):
                raise ValidationError(f"acceptances[{index}].advisory_id invalid")
            if not is_day(acc["from"]) or not is_day(acc["until"]) or acc["until"] < acc["from"]:
                raise ValidationError(f"acceptances[{index}] invalid days")
            if "seq" in acc and (not is_int(acc["seq"]) or acc["seq"] < 1):
                raise ValidationError(f"acceptances[{index}].seq invalid")
            norm_acc = {
                "deployment_id": acc["deployment_id"],
                "advisory_id": acc["advisory_id"],
                "from": acc["from"],
                "until": acc["until"],
            }
            if "seq" in acc:
                norm_acc["seq"] = acc["seq"]
            norm_acceptances.append(norm_acc)

        idempotency = state["idempotency"]
        if not isinstance(idempotency, dict):
            raise ValidationError("idempotency invalid")
        def _norm_s4_events(key, required):
            raw = state.get(key, [])
            if raw is None:
                raw = []
            if not isinstance(raw, list):
                raise ValidationError(f"{key} must be a list")
            out = []
            for i, ev in enumerate(raw):
                if not isinstance(ev, dict):
                    raise ValidationError(f"{key}[{i}] invalid")
                for f in required:
                    if f not in ev:
                        raise ValidationError(f"{key}[{i}] missing {f}")
                if not is_id(ev["advisory_id"]):
                    raise ValidationError(f"{key}[{i}].advisory_id invalid")
                if not is_day(ev["day"]):
                    raise ValidationError(f"{key}[{i}].day invalid")
                if "seq" in ev and (not is_int(ev["seq"]) or ev["seq"] < 1):
                    raise ValidationError(f"{key}[{i}].seq invalid")
                out.append(dict(ev))
            return out
        norm_adv_amend = _norm_s4_events("advisory_amendments", ["advisory_id", "day"])
        norm_adv_withdraw = _norm_s4_events("advisory_withdrawals", ["advisory_id", "day"])
        norm_adv_expl = _norm_s4_events("advisory_exploit_events", ["advisory_id", "day"])
        adv_eco = {a["advisory_id"]: a.get("ecosystem", "plain") for a in norm_advisories}
        for i, ev in enumerate(norm_adv_amend):
            if "severity" in ev and (not is_int(ev["severity"]) or not 0 <= ev["severity"] <= 100):
                raise ValidationError(f"advisory_amendments[{i}].severity invalid")
            if "ranges" in ev:
                ranges = ev["ranges"]
                if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
                    raise ValidationError(f"advisory_amendments[{i}].ranges invalid")
                eco = adv_eco.get(ev["advisory_id"], "plain")
                for r in ranges:
                    check_range(r, eco)
        for i, ev in enumerate(norm_adv_expl):
            if "since" in ev and (not is_day(ev["since"]) or ev["since"] > ev["day"]):
                raise ValidationError(f"advisory_exploit_events[{i}].since invalid")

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

        is_stage4_export = any(
            k in state
            for k in (
                "next_seq",
                "day_transitions",
                "advisory_amendments",
                "advisory_withdrawals",
                "advisory_exploit_events",
                "acceptances",
                "known_floor",
                "scan_floor",
            )
        )
        is_stage3_export = (not is_stage4_export) and (
            "as_of_floor" in state or "deployment_initial" in state
        )
        is_stage2_export = (not is_stage4_export) and (not is_stage3_export) and (
            "yanks" in state or "freezes" in state
        )

        if is_stage4_export:
            floor = state.get("as_of_floor", 0)
            known_floor = state.get("known_floor", 0)
            scan_floor = state.get("scan_floor", 0)
        elif is_stage3_export:
            floor = state.get("as_of_floor", 0)
            known_floor = highest_day
            scan_floor = highest_day
        elif is_stage2_export:
            floor = highest_day
            known_floor = highest_day
            scan_floor = highest_day
        else:
            # stage-1 export shape => no S3/S4 floor restriction.
            floor = 0
            known_floor = 0
            scan_floor = 0

        dep_initial = {}
        raw_initial = state.get("deployment_initial")
        if isinstance(raw_initial, dict):
            for dep_id, dep in norm_deployments.items():
                raw = raw_initial.get(dep_id)
                if isinstance(raw, dict) and "criticality" in raw and "windows" in raw:
                    crit = raw["criticality"]
                    wins = raw["windows"]
                    if is_int(crit) and 1 <= crit <= 5 and isinstance(wins, list) and wins and all(is_int(w) and 0 <= w <= 6 for w in wins) and len(set(wins)) == len(wins):
                        dep_initial[dep_id] = {"criticality": crit, "windows": sorted(wins)}
                        continue
                dep_initial[dep_id] = {"criticality": dep["criticality"], "windows": list(dep["windows"])}
        else:
            # Imported stage-2/stage-1 export: no initial snapshot. Use current deployment config as baseline.
            dep_initial = {dep_id: {"criticality": dep["criticality"], "windows": list(dep["windows"])} for dep_id, dep in norm_deployments.items()}

        norm_state = {
            "teams": norm_teams,
            "deployments": norm_deployments,
            "deployment_initial": dep_initial,
            "tokens": {"feed": tokens["feed"], "scanner": tokens["scanner"], "ops": tokens["ops"]},
            "highest_day": highest_day,
            "next_seq": state.get("next_seq", 1),
            "as_of_floor": floor,
            "known_floor": known_floor,
            "scan_floor": scan_floor,
            "releases": norm_releases,
            "advisories": norm_advisories,
            "scans": norm_scans,
            "changes": norm_changes,
            "plans": norm_plans,
            "exposures": norm_exposures,
            "yanks": norm_yanks,
            "freezes": norm_freezes,
            "acceptances": norm_acceptances,
            "advisory_amendments": norm_adv_amend,
            "advisory_withdrawals": norm_adv_withdraw,
            "advisory_exploit_events": norm_adv_expl,
            "token_history": list(token_history),
            "new_tokens": norm_new_tokens,
            "idempotency": norm_idem,
            "day_transitions": [],
        }
        if "day_transitions" in state:
            raw_trans = state["day_transitions"]
            if not isinstance(raw_trans, list):
                raise ValidationError("day_transitions must be a list")
            norm_trans = []
            for i, tr in enumerate(raw_trans):
                require_fields(tr, {"day", "seq"})
                if not is_day(tr["day"]) or not is_int(tr["seq"]) or tr["seq"] < 1:
                    raise ValidationError(f"day_transitions[{i}] invalid")
                norm_trans.append({"day": tr["day"], "seq": tr["seq"]})
            norm_state["day_transitions"] = norm_trans
        _ensure_event_seqs(norm_state)
        if "day_transitions" not in state:
            _reconstruct_day_transitions(norm_state)
        return norm_state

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
        global STATE, FULL_SNAPSHOT_NEEDED
        STATE = state
        FULL_SNAPSHOT_NEEDED = True
        touch()
        return 204, None

    def handle_mutation(self, route: str, ids: list, raw: bytes, caller: str) -> tuple:
        """The shared body -> key -> replay -> day -> state pipeline."""
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            return self.validation_error("body is not valid JSON")
        advisory = find_advisory(STATE, ids[0]) if route == "advisory_amendments" and ids else None
        try:
            validate_mutation_body(route, body, advisory=advisory)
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
        prev_highest = STATE["highest_day"]
        seq_before = STATE.get("next_seq", 1)
        scan_floor = STATE.get("scan_floor", 0)
        if not is_int(scan_floor) or scan_floor < 0:
            scan_floor = 0
        stale_limit = max(scan_floor, max(0, prev_highest - 14)) if route == "deployment_scans" else prev_highest
        if body["day"] < stale_limit:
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
        elif route == "advisory_amendments":
            status, response = self.handle_post_advisory_amendments(ids[0], body)
        elif route == "advisory_withdrawal":
            status, response = self.handle_post_advisory_withdrawal(ids[0], body)
        elif route == "deployment_scans":
            status, response = self.handle_post_scan(ids[0], body)
        elif route == "deployment_changes":
            status, response = self.handle_post_change(ids[0], body)
        elif route == "yanks":
            status, response = self.handle_post_yank(body)
        elif route == "freezes":
            status, response = self.handle_post_freeze(body, caller)
        elif route == "acceptances":
            status, response = self.handle_post_acceptances(body, caller)
        elif route == "plans":
            status, response = self.handle_post_plan(body)
        else:
            status, response = 501, {"error": {"code": "not_implemented",
                                               "message": f"{route} is not implemented"}}
        if status in (200, 201):
            if STATE.get("next_seq", 1) == seq_before:
                req_seq = self._alloc_seq()
            else:
                req_seq = seq_before
            if body["day"] > prev_highest:
                STATE.setdefault("day_transitions", []).append({
                    "day": body["day"],
                    "seq": req_seq,
                })
                touch()
            STATE["highest_day"] = max(STATE["highest_day"], body["day"])
            self._refresh_overdue()
        entry["status"] = status
        entry["response"] = response
        return status, response

    def _release_key(self, ecosystem: str, package: str, version: str):
        return (ecosystem, package, version)

    def _has_release(self, ecosystem: str, package: str, version: str) -> bool:
        for release in STATE["releases"]:
            if release.get("ecosystem", "plain") == ecosystem and release["package"] == package and version_compare(release["version"], version, ecosystem) == 0:
                return True
        return False

    def _find_release(self, ecosystem: str, package: str, version: str):
        for release in STATE["releases"]:
            if release.get("ecosystem", "plain") == ecosystem and release["package"] == package and version_compare(release["version"], version, ecosystem) == 0:
                return release
        return None

    def _is_yanked(self, ecosystem: str, package: str, version: str) -> bool:
        for yank in STATE.get("yanks", []):
            if yank.get("ecosystem", "plain") == ecosystem and yank["package"] == package and version_compare(yank["version"], version, ecosystem) == 0:
                return True
        return False

    def _deployment_frozen_on_day(self, deployment_id: str, day: int) -> bool:
        for freeze in STATE.get("freezes", []):
            if freeze["deployment_id"] == deployment_id and freeze["from"] <= day <= freeze["until"]:
                return True
        return False

    def _advisory_payload(self, advisory: dict) -> dict:
        return {
            "advisory": {
                "advisory_id": advisory["advisory_id"],
                "ecosystem": advisory.get("ecosystem", "plain"),
                "package": advisory["package"],
                "ranges": [dict(r) for r in advisory["ranges"]],
                "severity": advisory["severity"],
                "likelihood": advisory["likelihood"],
                "published_day": advisory["published_day"],
                "exploited_day": advisory["exploited_day"],
                "amended_day": advisory.get("amended_day"),
                "withdrawn_day": advisory.get("withdrawn_day"),
            }
        }

    def _version_in_ranges(self, version: str, ranges: list, ecosystem: str = "plain") -> bool:
        for rng in ranges:
            introduced = rng.get("introduced")
            fixed = rng.get("fixed")
            if introduced is not None and version_compare(version, introduced, ecosystem) < 0:
                continue
            if fixed is not None and version_compare(version, fixed, ecosystem) >= 0:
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

    def _alloc_seq(self) -> int:
        seq = STATE.get("next_seq", 1)
        STATE["next_seq"] = seq + 1
        touch()
        return seq

    def _deployment_packages(self, deployment_id: str, as_of: int | None = None, max_seq: int | None = None) -> dict:
        latest = None
        latest_key = None
        for index, scan in enumerate(STATE["scans"]):
            if scan["deployment_id"] != deployment_id:
                continue
            if as_of is not None and scan["day"] > as_of:
                continue
            seq = scan.get("seq", index + 1)
            if max_seq is not None and seq > max_seq:
                continue
            key = (scan["day"], seq, index)
            if latest_key is None or key > latest_key:
                latest = scan
                latest_key = key
        if latest is None:
            return {}
        packages = {}
        for pkg in latest.get("packages", []):
            ecosystem = pkg.get("ecosystem", "plain")
            packages[(ecosystem, pkg["package"])] = pkg["version"]
        return packages

    def _deployment_state_as_of(self, deployment_id: str, as_of: int | None = None, max_seq: int | None = None) -> dict | None:
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return None
        base = {"criticality": deployment["criticality"], "windows": list(deployment["windows"])}
        if as_of is None:
            return base
        # reconstruct from initial snapshot (if known) + changes with day <= as_of (and seq <= max_seq) in (day, seq) order
        initial = STATE.get("deployment_initial", {}).get(deployment_id)
        if initial is None:
            initial = {"criticality": deployment["criticality"], "windows": list(deployment["windows"])}
            any_gt = any(ch.get("deployment_id") == deployment_id and ch.get("day", 0) > as_of for ch in STATE.get("changes", []))
            if not any_gt:
                return base
        result = {"criticality": initial["criticality"], "windows": list(initial["windows"])}
        matching = [
            (ch.get("day", 0), ch.get("seq", idx + 1), idx, ch)
            for idx, ch in enumerate(STATE.get("changes", []))
            if ch.get("deployment_id") == deployment_id
            and ch.get("day", 0) <= as_of
            and (max_seq is None or ch.get("seq", idx + 1) <= max_seq)
        ]
        matching.sort(key=lambda item: (item[0], item[1], item[2]))
        for _, _, _, ch in matching:
            if "criticality" in ch:
                result["criticality"] = ch["criticality"]
            if "windows" in ch:
                result["windows"] = sorted(ch["windows"])
        return result

    def _release_requires(self, ecosystem: str, package: str, version: str) -> list:
        release = self._find_release(ecosystem, package, version)
        if release is None:
            return []
        return [dict(r, range=dict(r["range"])) for r in release.get("requires", [])]

    def _version_in_range(self, version: str, rng: dict, ecosystem: str) -> bool:
        introduced = rng.get("introduced")
        fixed = rng.get("fixed")
        if introduced is not None and version_compare(version, introduced, ecosystem) < 0:
            return False
        if fixed is not None and version_compare(version, fixed, ecosystem) >= 0:
            return False
        return True

    def _rule3_allows(self, deployment_id: str, upgrades: dict) -> bool:
        # upgrades: (ecosystem, package) -> version (full planned set for deployment, including existing)
        base = self._deployment_packages(deployment_id)
        final = dict(base)
        final.update(upgrades)
        upgraded = {(e, p) for (e, p), v in upgrades.items() if base.get((e, p)) != v}
        # every requirement of an upgraded package holds
        for (eco, pkg) in upgraded:
            ver = final.get((eco, pkg))
            if ver is None:
                return False
            for req in self._release_requires(eco, pkg, ver):
                dep_key = (eco, req["package"])
                dep_ver = final.get(dep_key)
                if dep_ver is None or not self._version_in_range(dep_ver, req["range"], eco):
                    return False
        # every requirement on an upgraded package holds
        for (eco, pkg), ver in final.items():
            for req in self._release_requires(eco, pkg, ver):
                dep_key = (eco, req["package"])
                if dep_key in upgraded:
                    dep_ver = final.get(dep_key)
                    if dep_ver is None or not self._version_in_range(dep_ver, req["range"], eco):
                        return False
        return True

    def _exposure_closes(self, exposure: dict, deployment_id: str, upgrades: dict) -> bool:
        advisory = find_advisory(STATE, exposure["advisory_id"])
        if advisory is None:
            return False
        ecosystem = exposure.get("ecosystem", advisory.get("ecosystem", "plain"))
        pkg = exposure.get("package", advisory["package"])
        base = self._deployment_packages(deployment_id)
        final = dict(base)
        final.update(upgrades)
        version = final.get((ecosystem, pkg))
        if version is None:
            return False
        return not self._version_in_ranges(version, advisory["ranges"], ecosystem)

    def _upgrade_versions_for(self, ecosystem: str, package: str, running_version: str, closes_advisory=None) -> list:
        versions = []
        for version in self._released_versions_for_package(ecosystem, package):
            if version_compare(version, running_version, ecosystem) <= 0:
                continue
            if self._is_yanked(ecosystem, package, version):
                continue
            if closes_advisory is not None:
                if self._version_in_ranges(version, closes_advisory["ranges"], ecosystem):
                    continue
            versions.append(version)
        return versions

    def _compute_via(self, deployment_id: str, exposure_ecosystem: str, exposure_package: str, as_of: int | None = None, max_seq: int | None = None) -> list:
        pkgs = self._deployment_packages(deployment_id, as_of=as_of, max_seq=max_seq)
        # map (ecosystem, package) -> version for packages present on deployment
        present = dict(pkgs)
        if (exposure_ecosystem, exposure_package) not in present:
            # exposure package not running; no top-level reaches it
            return []
        # Build dependency edges among present packages (same ecosystem dependencies as per release requires)
        deps = {}  # (eco,pkg) -> list[(eco,dep_pkg)] that are present
        reverse = {}
        nodes = list(present.keys())
        for key in nodes:
            deps[key] = []
            reverse.setdefault(key, [])
        for (eco, pkg), version in present.items():
            reqs = self._release_requires(eco, pkg, version)
            for req in reqs:
                dep_key = (eco, req["package"])
                if dep_key in present:
                    deps[(eco, pkg)].append(dep_key)
                    reverse.setdefault(dep_key, []).append((eco, pkg))
        # top-level: no other package the deployment runs requires it
        top_level = []
        for key in nodes:
            if not reverse.get(key):
                top_level.append(key)
        # reachability from top-level nodes following requirements edges
        reachable_from = {}
        def dfs(start, cur, seen):
            if cur in seen:
                return
            seen.add(cur)
            reachable_from.setdefault(cur, set()).add(start)
            for nxt in deps.get(cur, []):
                dfs(start, nxt, seen)
        for tl in top_level:
            dfs(tl, tl, set())
        target = (exposure_ecosystem, exposure_package)
        sources = reachable_from.get(target, set())
        # include package itself when it is top-level (handled naturally)
        # names by package name, in package order, without repeats
        names = sorted({name for (_eco, name) in sources})
        return names

    def _deployment_payload(self, deployment_id: str, deployment: dict, as_of: int | None = None) -> dict:
        packages = self._deployment_packages(deployment_id, as_of=as_of)
        last_scan_day = None
        for scan in STATE["scans"]:
            if scan["deployment_id"] != deployment_id:
                continue
            if as_of is not None and scan["day"] > as_of:
                continue
            if last_scan_day is None or scan["day"] > last_scan_day:
                last_scan_day = scan["day"]
        items = [
            {"ecosystem": ecosystem, "package": name, "version": version}
            for (ecosystem, name), version in packages.items()
        ]
        items.sort(key=lambda item: (item["ecosystem"], item["package"]))
        dep_state = self._deployment_state_as_of(deployment_id, as_of=as_of) or {
            "criticality": deployment["criticality"], "windows": list(deployment["windows"])
        }
        return {
            "deployment_id": deployment_id,
            "team_id": deployment["team_id"],
            "criticality": dep_state["criticality"],
            "windows": list(dep_state["windows"]),
            "packages": items,
            "last_scan_day": last_scan_day,
        }

    def _accepted_until_for(self, deployment_id: str, advisory_id: str, day: int, max_seq: int | None = None) -> int | None:
        best = None
        for idx, acc in enumerate(STATE.get("acceptances", [])):
            if acc.get("deployment_id") != deployment_id or acc.get("advisory_id") != advisory_id:
                continue
            seq = acc.get("seq", idx + 1)
            if max_seq is not None and seq > max_seq:
                continue
            if acc["from"] <= day <= acc["until"]:
                if best is None or acc["until"] > best:
                    best = acc["until"]
        return best

    def _refresh_overdue(self) -> None:
        highest = STATE["highest_day"]
        updates = []
        for exposure in STATE["exposures"]:
            accepted_until = self._accepted_until_for(
                exposure["deployment_id"], exposure["advisory_id"], highest
            )
            overdue = (highest > exposure["fix_by"]) and (accepted_until is None)
            if exposure.get("overdue") != overdue:
                exposure["overdue"] = overdue
                updates.append([exposure["deployment_id"], exposure["advisory_id"], overdue])
        if updates:
            PENDING_OPS.append(["patch_exposures_overdue", updates])
            touch()

    def _replay_state(self, cutoff_day: int, max_seq: int | None = None) -> tuple[list, dict, dict]:
        """Replay all accepted timeline events with day <= cutoff_day (and seq <= max_seq) in (day, seq) order."""
        events = []
        for idx, adv in enumerate(STATE.get("advisories", [])):
            pub_seq = adv.get("pub_seq", 0)
            if adv.get("published_day", 0) <= cutoff_day and (max_seq is None or pub_seq <= max_seq):
                events.append((
                    adv["published_day"],
                    pub_seq,
                    0,
                    idx,
                    "adv_publish",
                    adv,
                ))
        for idx, scan in enumerate(STATE.get("scans", [])):
            seq = scan.get("seq", idx + 1)
            if scan.get("day", 0) <= cutoff_day and (max_seq is None or seq <= max_seq):
                events.append((
                    scan["day"],
                    seq,
                    1,
                    idx,
                    "scan",
                    scan,
                ))
        for idx, ev in enumerate(STATE.get("advisory_amendments", [])):
            seq = ev.get("seq", idx + 1)
            if ev.get("day", 0) <= cutoff_day and (max_seq is None or seq <= max_seq):
                events.append((
                    ev["day"],
                    seq,
                    2,
                    idx,
                    "adv_amend",
                    ev,
                ))
        for idx, ev in enumerate(STATE.get("advisory_withdrawals", [])):
            seq = ev.get("seq", idx + 1)
            if ev.get("day", 0) <= cutoff_day and (max_seq is None or seq <= max_seq):
                events.append((
                    ev["day"],
                    seq,
                    3,
                    idx,
                    "adv_withdraw",
                    ev,
                ))
        events.sort(key=lambda item: (item[0], item[1], item[2], item[3]))

        exploit_events = STATE.get("advisory_exploit_events", [])
        advs_with_exploit_events = {
            ev["advisory_id"] for ev in exploit_events if isinstance(ev, dict) and "advisory_id" in ev
        }
        exploit_day_by_adv = {}
        for idx, ev in enumerate(exploit_events):
            if not isinstance(ev, dict):
                continue
            ev_seq = ev.get("seq", idx + 1)
            if max_seq is not None and ev_seq > max_seq:
                continue
            adv_id = ev.get("advisory_id")
            if adv_id is not None:
                exploit_day_by_adv[adv_id] = ev.get("since", ev.get("day"))

        dep_pkgs = {dep_id: {} for dep_id in STATE.get("deployments", {})}
        adv_states = {}
        open_exposures = {}
        open_by_dep = {}
        open_by_adv = {}
        adv_by_pkg = {}

        def close_pair(dep_id: str, adv_id: str) -> None:
            key = (dep_id, adv_id)
            if key in open_exposures:
                del open_exposures[key]
                s_dep = open_by_dep.get(dep_id)
                if s_dep is not None:
                    s_dep.discard(adv_id)
                s_adv = open_by_adv.get(adv_id)
                if s_adv is not None:
                    s_adv.discard(dep_id)

        def eval_pair(dep_id: str, adv_id: str, moment_day: int) -> None:
            st = adv_states.get(adv_id)
            if st is None or not st["published"] or st["withdrawn"]:
                close_pair(dep_id, adv_id)
                return
            eco = st["ecosystem"]
            pkg = st["package"]
            version = dep_pkgs.get(dep_id, {}).get((eco, pkg))
            exposed = version is not None and self._version_in_ranges(version, st["ranges"], eco)
            key = (dep_id, adv_id)
            if exposed:
                existing = open_exposures.get(key)
                if existing is None:
                    open_exposures[key] = {
                        "deployment_id": dep_id,
                        "advisory_id": adv_id,
                        "ecosystem": eco,
                        "package": pkg,
                        "version": version,
                        "opened_day": moment_day,
                    }
                    open_by_dep.setdefault(dep_id, set()).add(adv_id)
                    open_by_adv.setdefault(adv_id, set()).add(dep_id)
                else:
                    existing["version"] = version
                    existing["ecosystem"] = eco
                    existing["package"] = pkg
            else:
                close_pair(dep_id, adv_id)

        for m_day, _seq, _kind_tie, _idx, kind, obj in events:
            if kind == "adv_publish":
                adv_id = obj["advisory_id"]
                eco = obj.get("ecosystem", "plain")
                pkg = obj["package"]
                init_ranges = obj.get("initial_ranges", obj["ranges"])
                init_sev = obj.get("initial_severity", obj["severity"])
                if adv_id in advs_with_exploit_events:
                    exp_day = exploit_day_by_adv.get(adv_id)
                else:
                    exp_day = obj.get("exploited_day")
                adv_states[adv_id] = {
                    "advisory_id": adv_id,
                    "ecosystem": eco,
                    "package": pkg,
                    "ranges": [dict(r) for r in init_ranges],
                    "severity": init_sev,
                    "published": True,
                    "withdrawn": False,
                    "exploited_day": exp_day,
                }
                adv_by_pkg.setdefault((eco, pkg), []).append(adv_id)
                for dep_id in dep_pkgs:
                    eval_pair(dep_id, adv_id, m_day)
            elif kind == "scan":
                dep_id = obj["deployment_id"]
                pkgs = {}
                for p in obj.get("packages", []):
                    pkgs[(p.get("ecosystem", "plain"), p["package"])] = p["version"]
                dep_pkgs[dep_id] = pkgs
                cand_advs = set(open_by_dep.get(dep_id, ()))
                for eco_pkg in pkgs:
                    for adv_id in adv_by_pkg.get(eco_pkg, ()):
                        cand_advs.add(adv_id)
                for adv_id in cand_advs:
                    eval_pair(dep_id, adv_id, m_day)
            elif kind == "adv_amend":
                adv_id = obj["advisory_id"]
                st = adv_states.get(adv_id)
                if st is None or st["withdrawn"]:
                    continue
                if "ranges" in obj:
                    st["ranges"] = [dict(r) for r in obj["ranges"]]
                if "severity" in obj:
                    st["severity"] = obj["severity"]
                for dep_id in dep_pkgs:
                    eval_pair(dep_id, adv_id, m_day)
            elif kind == "adv_withdraw":
                adv_id = obj["advisory_id"]
                st = adv_states.get(adv_id)
                if st is not None:
                    st["withdrawn"] = True
                for dep_id in list(open_by_adv.get(adv_id, ())):
                    close_pair(dep_id, adv_id)

        out = []
        for (dep_id, adv_id), exp in sorted(open_exposures.items()):
            st = adv_states[adv_id]
            severity = st["severity"]
            fix_by = self._fix_by(exp["opened_day"], severity)
            exploited = st["exploited_day"] is not None and st["exploited_day"] <= cutoff_day
            accepted_until = self._accepted_until_for(dep_id, adv_id, cutoff_day, max_seq=max_seq)
            out.append({
                "deployment_id": dep_id,
                "advisory_id": adv_id,
                "ecosystem": exp["ecosystem"],
                "package": exp["package"],
                "version": exp["version"],
                "opened_day": exp["opened_day"],
                "fix_by": fix_by,
                "exploited": exploited,
                "overdue": (cutoff_day > fix_by) and (accepted_until is None),
            })
        return out, adv_states, dep_pkgs

    def _sync_exposures(self, read_day: int | None = None) -> None:
        cutoff = STATE["highest_day"] if read_day is None else read_day
        exposures, _adv_states, _dep_pkgs = self._replay_state(cutoff)
        old_list = STATE.get("exposures", [])
        old_map = {(e["deployment_id"], e["advisory_id"]): e for e in old_list}
        new_map = {(e["deployment_id"], e["advisory_id"]): e for e in exposures}
        deleted = [[dep_id, adv_id] for (dep_id, adv_id) in old_map if (dep_id, adv_id) not in new_map]
        upserted = [e for k, e in new_map.items() if old_map.get(k) != e]
        STATE["exposures"] = exposures
        if deleted or upserted or exposures != old_list:
            PENDING_OPS.append(["sync_exposures", deleted, upserted])
        touch()

    def _exposure_payload(self, exposure: dict, as_of: int | None = None, adv_states: dict | None = None, max_seq: int | None = None) -> dict:
        advisory = find_advisory(STATE, exposure["advisory_id"])
        if adv_states is not None:
            st = adv_states.get(exposure["advisory_id"])
            severity = st["severity"] if st is not None else 0
            exploited_day = st.get("exploited_day") if st is not None else None
        else:
            severity = advisory["severity"] if advisory is not None else 0
            exploited_day = advisory.get("exploited_day") if advisory is not None else None
        fix_by = self._fix_by(exposure["opened_day"], severity)
        ref_day = STATE["highest_day"] if as_of is None else as_of
        exploited = bool(exploited_day is not None and exploited_day <= ref_day)
        accepted_until = self._accepted_until_for(
            exposure["deployment_id"], exposure["advisory_id"], ref_day, max_seq=max_seq
        )
        overdue = (ref_day > fix_by) and (accepted_until is None)
        ecosystem = exposure.get("ecosystem", advisory.get("ecosystem", "plain") if advisory is not None else "plain")
        pkg = exposure.get("package", advisory["package"] if advisory is not None else "")
        version = exposure["version"]
        via = self._compute_via(exposure["deployment_id"], ecosystem, pkg, as_of=as_of, max_seq=max_seq)
        if as_of is not None:
            pkgs = self._deployment_packages(exposure["deployment_id"], as_of=as_of, max_seq=max_seq)
            version = pkgs.get((ecosystem, pkg), version)
        return {
            "deployment_id": exposure["deployment_id"],
            "advisory_id": exposure["advisory_id"],
            "ecosystem": ecosystem,
            "package": pkg,
            "version": version,
            "via": via,
            "opened_day": exposure["opened_day"],
            "fix_by": fix_by,
            "exploited": exploited,
            "overdue": overdue,
            "accepted_until": accepted_until,
        }

    def _sorted_open_exposures(self) -> list:
        return sorted(STATE["exposures"], key=lambda e: (e["deployment_id"], e["advisory_id"]))

    def _exposures_as_of(self, as_of: int, max_seq: int | None = None) -> list:
        exposures, _adv_states, _dep_pkgs = self._replay_state(as_of, max_seq=max_seq)
        return exposures

    def _criticality_on_day(self, deployment_id: str, day: int, max_seq: int | None = None) -> int:
        st = self._deployment_state_as_of(deployment_id, as_of=day, max_seq=max_seq)
        if st is None:
            return 0
        return st["criticality"]

    def handle_post_scan(self, deployment_id: str, body: dict) -> tuple:
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_id}"}}
        seen = set()
        for pkg in body["packages"]:
            ecosystem = pkg.get("ecosystem", "plain")
            name = pkg["package"]
            version = pkg["version"]
            key = (ecosystem, name)
            if key in seen:
                return 422, {"error": {"code": "validation_failed", "message": "duplicate scan package"}}
            seen.add(key)
            if not self._has_release(ecosystem, name, version):
                return 409, {"error": {"code": "unknown_release", "message": "package version is not released"}}
        scan = {
            "deployment_id": deployment_id,
            "day": body["day"],
            "seq": self._alloc_seq(),
            "packages": [{"ecosystem": p.get("ecosystem", "plain"), "package": p["package"], "version": p["version"]} for p in body["packages"]],
        }
        STATE["scans"].append(scan)
        self._sync_exposures(read_day=max(STATE["highest_day"], body["day"]))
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
        PENDING_OPS.append([
            "set_dict_key",
            "deployments",
            deployment_id,
            {
                "team_id": deployment["team_id"],
                "criticality": deployment["criticality"],
                "windows": list(deployment["windows"]),
            },
        ])
        STATE["changes"].append({
            "deployment_id": deployment_id,
            "seq": self._alloc_seq(),
            **{k: body[k] for k in body if k in ("day", "criticality", "windows")},
        })
        touch()
        return 200, {"deployment": self._deployment_payload(deployment_id, deployment)}

    def _mark_advisory_exploited_on_exposures(self, advisory_id: str) -> None:
        changed = False
        for exposure in STATE["exposures"]:
            if exposure["advisory_id"] == advisory_id and not exposure.get("exploited"):
                exposure["exploited"] = True
                changed = True
        if changed:
            PENDING_OPS.append(["mark_exp_exploited", advisory_id])
            touch()

    def _normalize_requires(self, body: dict, ecosystem: str, package_name: str) -> list:
        return _validate_requires_field(body, ecosystem, package_name)

    def _release_payload(self, release: dict) -> dict:
        return {
            "ecosystem": release.get("ecosystem", "plain"),
            "package": release["package"],
            "version": release["version"],
            "day": release["day"],
            "requires": [dict(r, range=dict(r["range"])) for r in release.get("requires", [])],
        }

    def handle_post_release(self, body: dict) -> tuple:
        ecosystem = body.get("ecosystem", "plain")
        package = body["package"]
        version = body["version"]
        if self._has_release(ecosystem, package, version):
            return 409, {"error": {"code": "already_released", "message": "package version already released"}}
        requires = self._normalize_requires(body, ecosystem, package)
        release = {"ecosystem": ecosystem, "package": package, "version": version, "day": body["day"], "requires": requires}
        STATE["releases"].append(release)
        touch()
        return 201, {"release": self._release_payload(release)}

    def handle_post_advisory(self, body: dict) -> tuple:
        advisory_id = body["advisory_id"]
        if find_advisory(STATE, advisory_id) is not None:
            return 409, {"error": {"code": "already_exists", "message": "advisory already exists"}}
        ecosystem = body.get("ecosystem", "plain")
        init_ranges = [dict(r) for r in body["ranges"]]
        init_sev = body["severity"]
        advisory = {
            "advisory_id": advisory_id,
            "ecosystem": ecosystem,
            "package": body["package"],
            "ranges": [dict(r) for r in init_ranges],
            "initial_ranges": init_ranges,
            "severity": init_sev,
            "initial_severity": init_sev,
            "likelihood": body["likelihood"],
            "published_day": body["day"],
            "pub_seq": self._alloc_seq(),
            "exploited_day": None,
            "amended_day": None,
            "withdrawn_day": None,
        }
        STATE["advisories"].append(advisory)
        self._sync_exposures(read_day=max(STATE["highest_day"], body["day"]))
        touch()
        return 201, self._advisory_payload(advisory)

    def handle_post_advisory_exploited(self, advisory_id: str, body: dict) -> tuple:
        advisory = find_advisory(STATE, advisory_id)
        if advisory is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown advisory {advisory_id}"}}
        if advisory.get("withdrawn_day") is not None:
            return 409, {"error": {"code": "withdrawn", "message": "advisory is withdrawn"}}
        if advisory.get("exploited_day") is not None:
            return 409, {"error": {"code": "already_exploited", "message": "advisory already flagged as exploited"}}
        since = body.get("since", body["day"])
        if not is_day(since) or since > body["day"]:
            return 422, {"error": {"code": "validation_failed", "message": "since invalid"}}
        if since < advisory["published_day"]:
            return 409, {"error": {"code": "before_publication", "message": "since before publication"}}
        advisory["exploited_day"] = since
        PENDING_OPS.append(["patch_adv", advisory_id, {"exploited_day": since}])
        STATE.setdefault("advisory_exploit_events", []).append({
            "advisory_id": advisory_id,
            "day": body["day"],
            "since": since,
            "seq": self._alloc_seq(),
        })
        self._mark_advisory_exploited_on_exposures(advisory_id)
        touch()
        return 200, self._advisory_payload(advisory)

    def handle_post_advisory_amendments(self, advisory_id: str, body: dict) -> tuple:
        advisory = find_advisory(STATE, advisory_id)
        if advisory is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown advisory {advisory_id}"}}
        if advisory.get("withdrawn_day") is not None:
            return 409, {"error": {"code": "withdrawn", "message": "advisory is withdrawn"}}
        if "ranges" not in body and "severity" not in body:
            return 422, {"error": {"code": "validation_failed", "message": "amendment must include ranges or severity"}}
        if "ranges" in body:
            ranges = body["ranges"]
            if not isinstance(ranges, list) or not 1 <= len(ranges) <= 10:
                return 422, {"error": {"code": "validation_failed", "message": "advisory ranges invalid"}}
            for value in ranges:
                if not isinstance(value, dict):
                    return 422, {"error": {"code": "validation_failed", "message": "range must be an object"}}
                if set(value.keys()) - {"introduced", "fixed"}:
                    return 422, {"error": {"code": "validation_failed", "message": "unknown range fields"}}
                try:
                    check_range(value, advisory.get("ecosystem", "plain"))
                except ValidationError as exc:
                    return 422, {"error": {"code": "validation_failed", "message": str(exc)}}
            advisory["ranges"] = [{"introduced": r["introduced"], "fixed": r["fixed"]} for r in ranges]
        if "severity" in body:
            sev = body["severity"]
            if not is_int(sev) or not 0 <= sev <= 100:
                return 422, {"error": {"code": "validation_failed", "message": "advisory severity invalid"}}
            advisory["severity"] = sev
        advisory["amended_day"] = body["day"]
        patch = {"amended_day": body["day"]}
        if "ranges" in body:
            patch["ranges"] = [dict(r) for r in advisory["ranges"]]
        if "severity" in body:
            patch["severity"] = advisory["severity"]
        PENDING_OPS.append(["patch_adv", advisory_id, patch])
        STATE.setdefault("advisory_amendments", []).append({
            "advisory_id": advisory_id,
            "day": body["day"],
            "seq": self._alloc_seq(),
            "ranges": [dict(r) for r in advisory["ranges"]],
            "severity": advisory["severity"],
        })
        self._sync_exposures(read_day=max(STATE["highest_day"], body["day"]))
        touch()
        return 200, self._advisory_payload(advisory)

    def handle_post_advisory_withdrawal(self, advisory_id: str, body: dict) -> tuple:
        advisory = find_advisory(STATE, advisory_id)
        if advisory is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown advisory {advisory_id}"}}
        if advisory.get("withdrawn_day") is not None:
            return 409, {"error": {"code": "withdrawn", "message": "advisory is withdrawn"}}
        advisory["withdrawn_day"] = body["day"]
        PENDING_OPS.append(["patch_adv", advisory_id, {"withdrawn_day": body["day"]}])
        STATE.setdefault("advisory_withdrawals", []).append({
            "advisory_id": advisory_id,
            "day": body["day"],
            "seq": self._alloc_seq(),
        })
        self._sync_exposures(read_day=max(STATE["highest_day"], body["day"]))
        touch()
        return 200, self._advisory_payload(advisory)

    def _released_versions_for_package(self, ecosystem: str, package: str) -> list:
        versions = []
        for release in STATE["releases"]:
            if release.get("ecosystem", "plain") == ecosystem and release["package"] == package:
                versions.append(release["version"])
        unique = []
        for v in versions:
            if any(version_compare(v, u, ecosystem) == 0 for u in unique):
                continue
            unique.append(v)
        unique.sort(key=lambda v: version_key(v, ecosystem))
        return unique

    def _plan_exposure_entries(self, day: int) -> list:
        entries = []
        for exposure in self._sorted_open_exposures():
            deployment = find_deployment(STATE, exposure["deployment_id"])
            if deployment is None:
                continue
            if self._deployment_frozen_on_day(exposure["deployment_id"], day):
                continue
            if day % 7 not in deployment["windows"]:
                continue
            advisory = find_advisory(STATE, exposure["advisory_id"])
            if advisory is None or advisory.get("withdrawn_day") is not None:
                continue
            if self._accepted_until_for(exposure["deployment_id"], exposure["advisory_id"], day) is not None:
                continue
            ecosystem = exposure.get("ecosystem", advisory.get("ecosystem", "plain"))
            severity = advisory["severity"]
            fix_by = self._fix_by(exposure["opened_day"], severity)
            overdue = day > fix_by
            weight = deployment["criticality"] * severity
            weight *= 10 if (advisory["exploited_day"] is not None and advisory["exploited_day"] <= day) else 1
            weight *= 5 if overdue else 1
            entries.append({
                "weight": weight,
                "deployment_id": exposure["deployment_id"],
                "advisory_id": exposure["advisory_id"],
                "ecosystem": ecosystem,
                "package": exposure.get("package", advisory["package"]),
                "version": exposure["version"],
                "advisory": advisory,
                "exposure": exposure,
            })
        entries.sort(key=lambda c: (-c["weight"], c["deployment_id"], c["advisory_id"]))
        return entries

    def _closing_version_for_upgrade(self, deployment_id: str, upgrades: dict, ecosystem: str, package: str, advisory) -> str | None:
        # oldest version that closes the exposure and that rule 3 allows (given existing upgrades)
        base = self._deployment_packages(deployment_id)
        running = upgrades.get((ecosystem, package), base.get((ecosystem, package)))
        if running is None:
            return None
        for version in self._upgrade_versions_for(ecosystem, package, running, closes_advisory=advisory):
            trial = dict(upgrades)
            trial[(ecosystem, package)] = version
            if self._rule3_allows(deployment_id, trial):
                return version
        return None

    def _valid_upgrade_set_closes(self, deployment_id: str, upgrades: dict, exposure: dict) -> bool:
        return self._rule3_allows(deployment_id, upgrades) and self._exposure_closes(exposure, deployment_id, upgrades)

    def _find_smallest_closing_set(self, deployment_id: str, day: int, exposure: dict, max_slots: int) -> dict | None:
        # Find a set of upgrades of this one deployment, allowed by rule 3, that closes exposure, with fewest upgrades.
        # Bounded brute force over running packages' candidate versions.
        advisory = find_advisory(STATE, exposure["advisory_id"])
        if advisory is None:
            return None
        base = self._deployment_packages(deployment_id)
        if not base:
            return None
        # candidate versions per package: keep current + versions that move forward (not yanked). Keep bounded.
        pkg_keys = list(base.keys())
        # order keys deterministically
        pkg_keys.sort()
        candidates = {}
        for key in pkg_keys:
            eco, pkg = key
            running = base[key]
            vers = [running]
            for v in self._upgrade_versions_for(eco, pkg, running, closes_advisory=None):
                vers.append(v)
            # include versions that close this advisory even if not otherwise special (already included)
            # bound to avoid blowup
            candidates[key] = vers[:12]
        # also ensure the exposed package has closing versions considered
        eco_e = exposure.get("ecosystem", advisory.get("ecosystem", "plain"))
        pkg_e = exposure.get("package", advisory["package"])
        key_e = (eco_e, pkg_e)
        if key_e in base:
            running = base[key_e]
            needed = [running]
            for v in self._upgrade_versions_for(eco_e, pkg_e, running, closes_advisory=advisory):
                if v not in needed:
                    needed.append(v)
            for v in needed:
                if v not in candidates[key_e]:
                    candidates[key_e].append(v)
            candidates[key_e] = candidates[key_e][:12]

        # Try increasing set sizes (number of packages changed)
        best = None
        keys = pkg_keys
        n = len(keys)
        # Precompute indices
        def upgrades_from_choice(choice):
            up = {}
            for i, vidx in enumerate(choice):
                k = keys[i]
                v = candidates[k][vidx]
                if v != base.get(k):
                    up[k] = v
            return up
        # iterative DFS with pruning by number of changed packages
        # limit total combinations
        max_combos = 4000
        combos = 0
        # order by number of changed packages
        from itertools import product
        # Build index ranges
        ranges = [range(len(candidates[k])) for k in keys]
        # To prioritize smallest number of upgrades, iterate by target size
        # Enumerate all combos but check in size order by grouping
        by_size = {}
        # heuristic: if too many combos, fall back to targeted search
        total = 1
        for r in ranges:
            total *= len(r)
            if total > max_combos:
                break
        if total <= max_combos:
            for choice in product(*ranges):
                up = upgrades_from_choice(choice)
                size = len(up)
                if size == 0 or size > max_slots:
                    continue
                by_size.setdefault(size, []).append(up)
            for size in sorted(by_size.keys()):
                for up in by_size[size]:
                    if self._valid_upgrade_set_closes(deployment_id, up, exposure):
                        return up
            return None
        # fallback: try single-package and two-package sets involving exposed pkg and its deps/requirers
        relevant = {key_e} if key_e in base else set()
        # include packages that require or are required by exposed package
        for (eco,pkg), ver in base.items():
            for req in self._release_requires(eco, pkg, ver):
                if (eco, req["package"]) == key_e:
                    relevant.add((eco,pkg))
                if (eco,pkg) == key_e and (eco, req["package"]) in base:
                    relevant.add((eco, req["package"]))
        ordered = [k for k in keys if k in relevant] + [k for k in keys if k not in relevant]
        # try size 1..max_slots
        def candidates_for(k):
            return candidates[k]
        # size 1
        for k in ordered:
            for v in candidates_for(k):
                if v == base.get(k):
                    continue
                up = {k:v}
                if self._valid_upgrade_set_closes(deployment_id, up, exposure):
                    return up
        # size 2
        if max_slots >= 2:
            for i in range(len(ordered)):
                for j in range(i+1, len(ordered)):
                    k1,k2 = ordered[i], ordered[j]
                    for v1 in candidates_for(k1):
                        for v2 in candidates_for(k2):
                            up = {}
                            if v1 != base.get(k1): up[k1]=v1
                            if v2 != base.get(k2): up[k2]=v2
                            if len(up)==0 or len(up)>max_slots:
                                continue
                            if self._valid_upgrade_set_closes(deployment_id, up, exposure):
                                return up
        # size 3 limited to relevant keys
        if max_slots >= 3:
            rel = [k for k in ordered if k in relevant]
            if key_e in base and key_e not in rel:
                rel.append(key_e)
            if len(rel) >= 2:
                for i in range(len(rel)):
                    for j in range(i+1,len(rel)):
                        for k in range(j+1,len(rel)):
                            k1,k2,k3 = rel[i],rel[j],rel[k]
                            for v1 in candidates_for(k1):
                                for v2 in candidates_for(k2):
                                    for v3 in candidates_for(k3):
                                        up={}
                                        if v1!=base.get(k1): up[k1]=v1
                                        if v2!=base.get(k2): up[k2]=v2
                                        if v3!=base.get(k3): up[k3]=v3
                                        if len(up)==0 or len(up)>max_slots: continue
                                        if self._valid_upgrade_set_closes(deployment_id, up, exposure):
                                            return up
        return None

    def handle_post_yank(self, body: dict) -> tuple:
        ecosystem = body.get("ecosystem", "plain")
        package = body["package"]
        version = body["version"]
        release = self._find_release(ecosystem, package, version)
        if release is None:
            return 409, {"error": {"code": "unknown_release", "message": "package version is not released"}}
        if self._is_yanked(ecosystem, package, version):
            return 409, {"error": {"code": "already_yanked", "message": "release already yanked"}}
        yank = {
            "ecosystem": release.get("ecosystem", "plain"),
            "package": release["package"],
            "version": release["version"],
            "day": body["day"],
        }
        STATE.setdefault("yanks", []).append(yank)
        touch()
        return 200, {"yank": dict(yank)}

    def handle_post_freeze(self, body: dict, caller: str) -> tuple:
        deployment_id = body["deployment_id"]
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_id}"}}
        if caller != "ops" and caller != "team:" + deployment["team_id"]:
            return 404, {"error": {"code": "not_found", "message": f"deployment {deployment_id} belongs to another team"}}
        freeze = {
            "deployment_id": deployment_id,
            "from": body["from"],
            "until": body["until"],
            "day": body["day"],
        }
        STATE.setdefault("freezes", []).append(freeze)
        touch()
        return 201, {"freeze": dict(freeze)}

    def handle_post_acceptances(self, body: dict, caller: str) -> tuple:
        deployment_id = body["deployment_id"]
        advisory_id = body["advisory_id"]
        deployment = find_deployment(STATE, deployment_id)
        if deployment is None:
            return 404, {"error": {"code": "not_found", "message": f"unknown deployment {deployment_id}"}}
        if caller != "ops" and caller != "team:" + deployment["team_id"]:
            return 404, {"error": {"code": "not_found", "message": f"deployment {deployment_id} belongs to another team"}}
        advisory = find_advisory(STATE, advisory_id)
        if advisory is None or advisory.get("withdrawn_day") is not None or self._find_exposure(deployment_id, advisory_id) is None:
            return 409, {"error": {"code": "not_exposed", "message": "deployment has no open exposure for advisory"}}
        acceptance = {
            "deployment_id": deployment_id,
            "advisory_id": advisory_id,
            "from": body["day"],
            "until": body["until"],
            "seq": self._alloc_seq(),
        }
        STATE.setdefault("acceptances", []).append(acceptance)
        touch()
        return 201, {
            "acceptance": {
                "deployment_id": deployment_id,
                "advisory_id": advisory_id,
                "from": body["day"],
                "until": body["until"],
            }
        }

    def handle_post_plan(self, body: dict) -> tuple:
        day = body["day"]
        slots = body["slots"]
        for plan in STATE["plans"]:
            if plan["day"] == day:
                return 409, {"error": {"code": "already_planned", "message": "a plan already exists for this day"}}

        # upgrades keyed by (deployment_id, ecosystem, package) -> version
        selected = {}
        used_slots = 0

        def add_upgrade(dep_id, eco, pkg, version):
            nonlocal used_slots
            key = (dep_id, eco, pkg)
            prev = selected.get(key)
            if prev == version:
                return True
            # if changing an already selected upgrade, doesn't consume extra slot but must remain valid; keep simple
            if prev is None:
                if used_slots >= slots:
                    return False
                selected[key] = version
                used_slots += 1
            else:
                selected[key] = version
            return True

        def selected_for(dep_id):
            return {(eco,pkg): v for (d,eco,pkg), v in selected.items() if d == dep_id}

        def exposure_is_open(entry):
            # exposure remains open if no selected upgrades close it
            dep_id = entry["deployment_id"]
            return not self._exposure_closes(entry["exposure"], dep_id, selected_for(dep_id))

        def try_add_single_for_entry(entry):
            dep_id = entry["deployment_id"]
            eco = entry["ecosystem"]
            pkg = entry["package"]
            advisory = entry["advisory"]
            cur = selected_for(dep_id)
            if (eco,pkg) in cur:
                # already upgrading this package; ensure it closes? if not, maybe different version not considered here
                return self._exposure_closes(entry["exposure"], dep_id, cur)
            version = self._closing_version_for_upgrade(dep_id, cur, eco, pkg, advisory)
            if version is None:
                return False
            trial = dict(cur)
            trial[(eco,pkg)] = version
            if not self._rule3_allows(dep_id, trial):
                return False
            if used_slots >= slots:
                return False
            return add_upgrade(dep_id, eco, pkg, version)

        def try_add_smallest_set_for_exposure(entry):
            dep_id = entry["deployment_id"]
            remaining = slots - used_slots
            if remaining <= 0:
                return False
            # Need a set of upgrades of this one deployment (rule 3 allows, together) that closes this exposure.
            # Consider current selected upgrades as fixed baseline? The spec states "set of upgrades ... allowed to be added to the plan together".
            # We'll search for a set that is compatible with existing selected upgrades for this deployment.
            base = self._deployment_packages(dep_id)
            fixed = selected_for(dep_id)
            # brute-force via _find_smallest_closing_set on a synthetic view by temporarily? easier: search manually including fixed.
            # Adjust by trying to extend fixed set.
            exposure = entry["exposure"]
            advisory = find_advisory(STATE, exposure["advisory_id"])
            if advisory is None:
                return False
            # candidate packages: those in base not fixed plus maybe fixed stays
            keys = list(base.keys())
            keys.sort()
            # build candidate versions per key; fixed keys locked
            cand = {}
            for k in keys:
                eco,pkg = k
                running = base[k]
                if k in fixed:
                    cand[k] = [fixed[k]]
                else:
                    vers = [running]
                    for v in self._upgrade_versions_for(eco,pkg,running, closes_advisory=None):
                        vers.append(v)
                    # ensure closing versions for exposed package
                    if k == (entry["ecosystem"], entry["package"]):
                        for v in self._upgrade_versions_for(eco,pkg,running, closes_advisory=advisory):
                            if v not in vers:
                                vers.append(v)
                    cand[k] = vers[:12]
            # try sizes
            from itertools import product
            total=1
            for k in keys: total *= len(cand[k])
            if total <= 4000:
                by_size={}
                for choice in product(*[range(len(cand[k])) for k in keys]):
                    up={}
                    for i,k in enumerate(keys):
                        v=cand[k][choice[i]]
                        if v != base.get(k):
                            up[k]=v
                    # must include fixed
                    if not all(fixed.get(k)==up.get(k) for k in fixed.keys()):
                        # allow fixed to be present; but fixed may equal base? no, fixed means selected upgrade
                        pass
                    # enforce fixed
                    ok=True
                    for k,v in fixed.items():
                        if up.get(k)!=v:
                            ok=False; break
                    if not ok: continue
                    new_slots = len([k for k in up.keys() if k not in fixed])
                    if new_slots<=0 or new_slots>remaining: continue
                    by_size.setdefault(new_slots,[]).append(up)
                for size in sorted(by_size.keys()):
                    for up in by_size[size]:
                        if self._valid_upgrade_set_closes(dep_id, up, exposure):
                            for k,v in up.items():
                                if k not in fixed:
                                    add_upgrade(dep_id, k[0], k[1], v)
                            return True
                return False
            # fallback: use smallest_closing_set ignoring fixed? then merge
            up = self._find_smallest_closing_set(dep_id, day, exposure, remaining)
            if up is None:
                return False
            merged = dict(fixed)
            merged.update(up)
            if not self._valid_upgrade_set_closes(dep_id, merged, exposure):
                return False
            new_slots = len([k for k in merged.keys() if k not in fixed])
            if new_slots > remaining:
                return False
            for k,v in merged.items():
                if k not in fixed:
                    add_upgrade(dep_id,k[0],k[1],v)
            return True

        if slots > 0:
            progressed = True
            while progressed and used_slots < slots:
                progressed = False
                # walk exposures in order; add single upgrade when rule 3 allows
                for entry in self._plan_exposure_entries(day):
                    if used_slots >= slots:
                        break
                    if not exposure_is_open(entry):
                        continue
                    # try add single upgrade for this exposure
                    dep_id = entry["deployment_id"]
                    cur = selected_for(dep_id)
                    if (entry["ecosystem"], entry["package"]) in cur:
                        continue
                    before = used_slots
                    if try_add_single_for_entry(entry):
                        progressed = True
                        break
                if progressed:
                    continue
                # no single upgrade added in a full walk; try first exposure that a set can close
                for entry in self._plan_exposure_entries(day):
                    if used_slots >= slots:
                        break
                    if not exposure_is_open(entry):
                        continue
                    if try_add_smallest_set_for_exposure(entry):
                        progressed = True
                        break
                # if none, stop

        upgrades = []
        for (dep_id, eco, pkg), version in selected.items():
            upgrades.append({
                "deployment_id": dep_id,
                "ecosystem": eco,
                "package": pkg,
                "version": version,
            })
        upgrades.sort(key=lambda u: (u["deployment_id"], u["ecosystem"], u["package"]))
        plan = {
            "day": day,
            "slots": slots,
            "upgrades": upgrades,
        }
        STATE["plans"].append(plan)
        touch()
        return 201, {"plan": {"day": day, "slots": slots, "upgrades": [dict(u) for u in upgrades]}}

    def _parse_as_of(self, query: dict) -> tuple[int | None, tuple | None]:
        if "as_of" not in query:
            return None, None
        values = query["as_of"]
        if len(values) != 1:
            return None, self.validation_error("as_of must be an integer 0..highest accepted day")
        raw = values[0]
        if not re.fullmatch(r"[0-9]+", raw or ""):
            return None, self.validation_error("as_of must be an integer 0..highest accepted day")
        as_of = int(raw)
        floor = STATE.get("as_of_floor", 0)
        if not isinstance(floor, int) or floor < 0:
            floor = 0
        if not (0 <= as_of <= STATE["highest_day"]) or as_of < floor:
            return None, self.validation_error("as_of must be an integer 0..highest accepted day")
        return as_of, None

    def _parse_known(self, query: dict, as_of: int | None) -> tuple[int | None, tuple | None]:
        if "known" not in query:
            return None, None
        if as_of is None:
            return None, self.validation_error("known requires as_of")
        values = query["known"]
        if len(values) != 1:
            return None, self.validation_error("known must be an integer as_of..highest accepted day")
        raw = values[0]
        if not re.fullmatch(r"[0-9]+", raw or ""):
            return None, self.validation_error("known must be an integer as_of..highest accepted day")
        known = int(raw)
        known_floor = STATE.get("known_floor", 0)
        if not is_int(known_floor) or known_floor < 0:
            known_floor = 0
        if known < as_of or known > STATE["highest_day"] or known < known_floor:
            return None, self.validation_error("known must be an integer as_of..highest accepted day")
        return known, None

    def _max_seq_for_known(self, known: int | None) -> int | None:
        if known is None:
            return None
        seqs = [
            t["seq"]
            for t in STATE.get("day_transitions", [])
            if isinstance(t, dict) and t.get("day", 0) > known and is_int(t.get("seq"))
        ]
        if not seqs:
            return None
        return min(seqs) - 1

    def handle_get_exposures(self, caller: str) -> tuple:
        query = self.query_params()
        allowed = {"deployment_id", "limit", "after", "ecosystem", "as_of", "known"}
        for name in query:
            if name not in allowed:
                continue
        deployment_filter = None
        ecosystem_filter = None
        if "ecosystem" in query:
            values = query["ecosystem"]
            if len(values) != 1 or not is_ecosystem(values[0]):
                return self.validation_error("ecosystem must be plain, wren, heron, or crane")
            ecosystem_filter = values[0]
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
        as_of, err = self._parse_as_of(query)
        if err is not None:
            return err
        known, err = self._parse_known(query, as_of)
        if err is not None:
            return err
        max_seq = self._max_seq_for_known(known)

        exposures = []
        if as_of is not None:
            source, adv_states, _dep_pkgs = self._replay_state(as_of, max_seq=max_seq)
        else:
            adv_states = None
            source = self._sorted_open_exposures()
        for exposure in source:
            deployment = find_deployment(STATE, exposure["deployment_id"])
            if deployment is None:
                continue
            if caller != "ops" and caller != "team:" + deployment["team_id"]:
                continue
            if deployment_filter is not None and exposure["deployment_id"] != deployment_filter:
                continue
            if ecosystem_filter is not None and exposure.get("ecosystem", "plain") != ecosystem_filter:
                continue
            key = (exposure["deployment_id"], exposure["advisory_id"])
            if after is not None and key <= after:
                continue
            exposures.append(self._exposure_payload(exposure, as_of=as_of, adv_states=adv_states, max_seq=max_seq))
        page = exposures[:limit]
        return 200, {"exposures": page, "has_more": len(exposures) > limit}

    def handle_get_summary(self) -> tuple:
        query = self.query_params()
        as_of, err = self._parse_as_of(query)
        if err is not None:
            return err
        known, err = self._parse_known(query, as_of)
        if err is not None:
            return err
        max_seq = self._max_seq_for_known(known)
        day = STATE["highest_day"] if as_of is None else as_of
        open_exposures = 0
        overdue = 0
        exploited_open = 0
        risk = 0
        if as_of is not None:
            source, adv_states, _dep_pkgs = self._replay_state(day, max_seq=max_seq)
        else:
            adv_states = None
            source = self._sorted_open_exposures()
        for exposure in source:
            advisory = find_advisory(STATE, exposure["advisory_id"])
            if advisory is None:
                continue
            deployment_id = exposure["deployment_id"]
            if adv_states is not None:
                st = adv_states.get(exposure["advisory_id"])
                severity = st["severity"] if st is not None else 0
                exploited_day = st.get("exploited_day") if st is not None else None
            else:
                severity = advisory["severity"]
                exploited_day = advisory.get("exploited_day")
            fix_by = self._fix_by(exposure["opened_day"], severity)
            exploited = exploited_day is not None and exploited_day <= day
            accepted_until = self._accepted_until_for(deployment_id, exposure["advisory_id"], day, max_seq=max_seq)
            is_overdue = (day > fix_by) and (accepted_until is None)
            open_exposures += 1
            if is_overdue:
                overdue += 1
            if exploited:
                exploited_open += 1
            if accepted_until is not None:
                weight = 0
            else:
                weight = self._criticality_on_day(deployment_id, day, max_seq=max_seq) * severity
                weight *= 10 if exploited else 1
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
            PENDING_OPS.append(["set_dict_key", "teams", value, token])
            record = {"day": day, "team_id": value}
            response = {"token": {"team_id": value, "day": day}}
        STATE["token_history"] = sorted(set(STATE["token_history"]) | {token})
        PENDING_OPS.append(["add_token_history", token])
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
    with RWLOCK.write_lock():
        STATE = load_state()
    port = int(os.environ.get("PORT", "8080"))
    server = Server(("0.0.0.0", port), Handler)
    print(f"exposure stage-4 listening on 0.0.0.0:{port} (data: {DATA_DIR})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

