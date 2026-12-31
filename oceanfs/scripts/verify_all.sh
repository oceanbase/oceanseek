#!/usr/bin/env bash
# OceanFS comprehensive evaluator (dual-mode).
#
# Verifies all 10 functional tests (10 points each, 100 points total) from
# https://github.com/oceanbase/oceanseek/issues/15 and measures all 3
# performance/ranking metrics:
#   1. time to a usable branch (fork + mount + first verified read, 3 trials, median)
#   2. initialization time (import ./input main until success + validation)
#   3. additional storage (before fork, after fork, after add/modify/delete),
#      reporting BOTH physical information_schema.TABLES bytes (DATA_LENGTH +
#      INDEX_LENGTH) and logical payload bytes (SUM(OCTET_LENGTH(data)) from
#      ofs_chunks in cow mode / file_chunks in fork-db mode). Best-effort
#      ANALYZE TABLE refreshes table statistics before every storage snapshot.
#
# Storage modes (OCEANFS_STORAGE_MODE):
#   cow      (default) Single-DB Copy-on-Write. Runs inside one pre-created
#            empty database (OCEANFS_DATABASE). When the caller supplies
#            OCEANFS_DATABASE, this script uses it directly and never issues
#            CREATE DATABASE or DROP DATABASE; cleanup only drops branches and
#            the OceanFS tables. When OCEANFS_DATABASE is unset, the script
#            creates an isolated database under the random prefix and drops it
#            on exit.
#   fork-db  Branch-per-database native OceanSeek FORK DATABASE mode (one
#            database per branch under OCEANFS_DB_PREFIX).
#
# After the official 100/100 scorecard and performance metrics, the script also
# runs an extra, clearly-labeled extended/bonus check: nested fork
# main -> nested_a -> nested_b, then dropping intermediate nested_a while
# nested_b remains intact.
#
# Connection (inherited by the OceanFS CLI and the storage-query helper):
#   OCEANFS_HOST (default 127.0.0.1)
#   OCEANFS_PORT (default 2881; use 3306 for MySQL/MariaDB)
#   OCEANFS_USER (default root)
#   OCEANFS_PASSWORD (default empty)
#   OCEANFS_STORAGE_MODE (default cow; or fork-db)
#   OCEANFS_DATABASE (optional pre-created empty database for cow mode)
#
# An isolated random OCEANFS_DB_PREFIX, temp workspace and OCEANFS_STATE_DIR are
# created for this run. An EXIT trap unmounts every mountpoint, drops every
# branch, cleans up the test database/tables as appropriate, and removes the
# temp directory.
#
# Optional environment:
#   OCEANFS_BIN=/path/to/oceanfs          override CLI executable (skips build)
#   OCEANFS_VERIFY_REPORT=/path/report.json  write machine-readable JSON report
#   OCEANFS_BENCH_FILE=data/medium.bin    designated file for time-to-branch metric
#   OCEANFS_CMD_TIMEOUT=120               per-command timeout in seconds
#   OCEANFS_IMPORT_TIMEOUT=600            import timeout in seconds
#   OCEANFS_VERBOSE=1                     print Python tracebacks on test failures

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
OCEANFS_DIR="${OCEANFS_DIR:-$(cd -- "$SCRIPT_DIR/.." && pwd)}"

export OCEANFS_HOST="${OCEANFS_HOST:-127.0.0.1}"
export OCEANFS_PORT="${OCEANFS_PORT:-2881}"
export OCEANFS_USER="${OCEANFS_USER:-root}"
export OCEANFS_PASSWORD="${OCEANFS_PASSWORD:-}"

RAW_STORAGE_MODE="${OCEANFS_STORAGE_MODE:-cow}"
STORAGE_MODE="$(printf '%s' "$RAW_STORAGE_MODE" | tr '[:upper:]' '[:lower:]')"
case "$STORAGE_MODE" in
  cow)
    STORAGE_MODE="cow"
    ;;
  fork-db|fork_db|forkdb)
    STORAGE_MODE="fork-db"
    ;;
  *)
    echo "[verify] unsupported OCEANFS_STORAGE_MODE='$RAW_STORAGE_MODE' (expected 'cow' or 'fork-db')" >&2
    exit 2
    ;;
esac
export OCEANFS_STORAGE_MODE="$STORAGE_MODE"

if [[ -n "${OCEANFS_BIN:-}" ]]; then
  VERIFY_BIN="$OCEANFS_BIN"
  if [[ ! -x "$VERIFY_BIN" ]]; then
    echo "[verify] OCEANFS_BIN is not executable: $VERIFY_BIN" >&2
    exit 1
  fi
else
  VERIFY_BIN="$SCRIPT_DIR/oceanfs"
  TARGET_BIN="$OCEANFS_DIR/target/release/oceanfs"
  if [[ ! -x "$TARGET_BIN" ]]; then
    if ! command -v cargo >/dev/null 2>&1; then
      echo "[verify] release binary missing at $TARGET_BIN and cargo is not installed" >&2
      exit 1
    fi
    echo "[verify] building release binary in $OCEANFS_DIR ..." >&2
    (cd "$OCEANFS_DIR" && cargo build --release) >&2
  fi
fi

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/oceanfs-verify.XXXXXX")"
WORKSPACE="$TMP_ROOT/workspace"
STATE_DIR="$TMP_ROOT/state"
CLEANUP_FILE="$TMP_ROOT/cleanup.tsv"
PY_SCRIPT="$TMP_ROOT/verify.py"
mkdir -p "$WORKSPACE" "$STATE_DIR"
: > "$CLEANUP_FILE"

RAND_HEX="$(od -An -N4 -tx1 /dev/urandom 2>/dev/null | tr -d ' \n' || true)"
if [[ -z "$RAND_HEX" ]]; then
  RAND_HEX="$(printf '%04x%04x' "$RANDOM" "$RANDOM")"
fi
PREFIX="ofs_eval_${RAND_HEX}"

export OCEANFS_DB_PREFIX="$PREFIX"
export OCEANFS_STATE_DIR="$STATE_DIR"
export OCEANFS_VERIFY_BIN="$VERIFY_BIN"
export OCEANFS_VERIFY_WORKSPACE="$WORKSPACE"
export OCEANFS_VERIFY_TMP_ROOT="$TMP_ROOT"
export OCEANFS_VERIFY_CLEANUP_FILE="$CLEANUP_FILE"
export OCEANFS_VERIFY_STORAGE_MODE="$STORAGE_MODE"
export OCEANFS_VERIFY_DATABASE=""
export OCEANFS_VERIFY_DB_OWNED=0

timeout_cmd() {
  local secs="$1"
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$secs" "$@"
  else
    "$@"
  fi
}

path_is_mounted() {
  local path="$1"
  if command -v mountpoint >/dev/null 2>&1; then
    mountpoint -q "$path" 2>/dev/null
    return $?
  fi
  if [[ -r /proc/mounts ]]; then
    awk -v p="$path" '$2 == p { found = 1 } END { exit !found }' /proc/mounts
    return $?
  fi
  return 1
}

cleanup() {
  local rc=$?
  set +e
  trap - EXIT INT TERM

  if [[ -n "${CLEANUP_FILE:-}" && -f "$CLEANUP_FILE" ]]; then
    local -a lines=()
    mapfile -t lines < "$CLEANUP_FILE" || true
    local i kind value line
    # Unmount first, in reverse registration order.
    for ((i=${#lines[@]}-1; i>=0; i--)); do
      line="${lines[$i]}"
      IFS=$'\t' read -r kind value <<< "$line"
      [[ "$kind" == "M" && -n "${value:-}" ]] || continue
      # Always try the OceanFS unmount path first when the directory still
      # exists; this also works if the `mountpoint` utility is unavailable.
      if [[ -d "$value" && -x "${VERIFY_BIN:-}" ]]; then
        timeout_cmd 15 "$VERIFY_BIN" unmount "$value" >/dev/null 2>&1 || true
      fi
      if path_is_mounted "$value"; then
        command -v fusermount3 >/dev/null 2>&1 && timeout_cmd 10 fusermount3 -u "$value" >/dev/null 2>&1 || true
      fi
      if path_is_mounted "$value"; then
        command -v fusermount >/dev/null 2>&1 && timeout_cmd 10 fusermount -u "$value" >/dev/null 2>&1 || true
      fi
      if path_is_mounted "$value"; then
        command -v fusermount3 >/dev/null 2>&1 && timeout_cmd 10 fusermount3 -uz "$value" >/dev/null 2>&1 || true
        command -v fusermount >/dev/null 2>&1 && timeout_cmd 10 fusermount -uz "$value" >/dev/null 2>&1 || true
      fi
    done
    # Then drop branches, in reverse registration order.
    for ((i=${#lines[@]}-1; i>=0; i--)); do
      line="${lines[$i]}"
      IFS=$'\t' read -r kind value <<< "$line"
      [[ "$kind" == "B" && -n "${value:-}" ]] || continue
      if [[ -x "${VERIFY_BIN:-}" ]]; then
        timeout_cmd 20 "$VERIFY_BIN" drop "$value" >/dev/null 2>&1 || true
      fi
    done
  fi

  # Last-resort lazy unmount of anything still mounted directly under workspace.
  if [[ -n "${WORKSPACE:-}" && -d "$WORKSPACE" ]]; then
    while IFS= read -r mp; do
      [[ -n "$mp" ]] || continue
      if path_is_mounted "$mp"; then
        command -v fusermount3 >/dev/null 2>&1 && timeout_cmd 10 fusermount3 -uz "$mp" >/dev/null 2>&1 || true
        command -v fusermount >/dev/null 2>&1 && timeout_cmd 10 fusermount -uz "$mp" >/dev/null 2>&1 || true
      fi
    done < <(find "$WORKSPACE" -mindepth 1 -maxdepth 1 -type d 2>/dev/null)
  fi

  # Finally clean up the test database/tables (cow mode) or any remaining
  # prefix databases (fork-db mode). In cow mode with a caller-provided
  # OCEANFS_DATABASE this drops only the OceanFS tables, never the database.
  if [[ -n "${PY_SCRIPT:-}" && -f "$PY_SCRIPT" ]]; then
    timeout_cmd 60 python3 "$PY_SCRIPT" --cleanup-db \
      "${OCEANFS_VERIFY_STORAGE_MODE:-cow}" \
      "${OCEANFS_VERIFY_DATABASE:-}" \
      "${OCEANFS_VERIFY_DB_OWNED:-0}" \
      "${PREFIX:-}" >/dev/null 2>&1 || true
  fi

  if [[ -n "${TMP_ROOT:-}" && "$TMP_ROOT" == */oceanfs-verify.* ]]; then
    rm -rf -- "$TMP_ROOT" >/dev/null 2>&1 || true
  fi
  exit "$rc"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cat > "$PY_SCRIPT" <<'PY'
import errno
import hashlib
import json
import os
import random
import re
import shutil
import socket
import ssl
import stat
import statistics
import struct
import subprocess
import sys
import time
import traceback

# ---------------------------------------------------------------------------
# Configuration / paths
# ---------------------------------------------------------------------------

HELPER_ARGS = sys.argv[1:]
HELPER_MODE = bool(HELPER_ARGS) and HELPER_ARGS[0] in ("--create-db", "--cleanup-db")

if HELPER_MODE:
    # Helper subcommands run before/after the main suite and only need the
    # connection settings plus a few optional paths.
    WORKSPACE = os.environ.get("OCEANFS_VERIFY_WORKSPACE", "")
    TMP_ROOT = os.environ.get("OCEANFS_VERIFY_TMP_ROOT", "")
    STATE_DIR = os.environ.get("OCEANFS_STATE_DIR", "")
    CLEANUP_FILE = os.environ.get("OCEANFS_VERIFY_CLEANUP_FILE", "")
    CLI_PATH = os.environ.get("OCEANFS_VERIFY_BIN", "")
    PREFIX = os.environ.get("OCEANFS_DB_PREFIX", "")
else:
    WORKSPACE = os.environ["OCEANFS_VERIFY_WORKSPACE"]
    TMP_ROOT = os.environ["OCEANFS_VERIFY_TMP_ROOT"]
    STATE_DIR = os.environ["OCEANFS_STATE_DIR"]
    CLEANUP_FILE = os.environ["OCEANFS_VERIFY_CLEANUP_FILE"]
    CLI_PATH = os.environ["OCEANFS_VERIFY_BIN"]
    PREFIX = os.environ["OCEANFS_DB_PREFIX"]

HOST = os.environ.get("OCEANFS_HOST", "127.0.0.1")
PORT = int(os.environ.get("OCEANFS_PORT", "2881"))
USER = os.environ.get("OCEANFS_USER", "root")
PASSWORD = os.environ.get("OCEANFS_PASSWORD", "")

RAW_STORAGE_MODE = (
    os.environ.get("OCEANFS_VERIFY_STORAGE_MODE")
    or os.environ.get("OCEANFS_STORAGE_MODE")
    or "cow"
).strip().lower()
if RAW_STORAGE_MODE in ("fork-db", "fork_db", "forkdb"):
    STORAGE_MODE = "fork-db"
elif RAW_STORAGE_MODE == "cow":
    STORAGE_MODE = "cow"
else:
    raise SystemExit(
        f"unsupported OCEANFS_STORAGE_MODE={RAW_STORAGE_MODE!r} (expected 'cow' or 'fork-db')"
    )

DATABASE = (
    os.environ.get("OCEANFS_VERIFY_DATABASE")
    or os.environ.get("OCEANFS_DATABASE")
    or ""
).strip()
DB_OWNED = os.environ.get("OCEANFS_VERIFY_DB_OWNED", "0").strip().lower() in (
    "1",
    "true",
    "yes",
)

CMD_TIMEOUT = float(os.environ.get("OCEANFS_CMD_TIMEOUT", "120"))
IMPORT_TIMEOUT = float(os.environ.get("OCEANFS_IMPORT_TIMEOUT", "600"))
MOUNT_WAIT = float(os.environ.get("OCEANFS_MOUNT_WAIT", "8"))
UNMOUNT_WAIT = float(os.environ.get("OCEANFS_UNMOUNT_WAIT", "8"))
BENCH_FILE = os.environ.get("OCEANFS_BENCH_FILE", "data/medium.bin")
VERBOSE = os.environ.get("OCEANFS_VERBOSE", "") not in ("", "0", "false", "no")

ENV = os.environ.copy()
ENV["OCEANFS_STORAGE_MODE"] = STORAGE_MODE
if STORAGE_MODE == "cow" and DATABASE:
    ENV["OCEANFS_DATABASE"] = DATABASE
elif STORAGE_MODE == "fork-db":
    ENV.pop("OCEANFS_DATABASE", None)


def wpath(*parts):
    return os.path.join(WORKSPACE, *parts)


def register_cleanup(kind, value):
    with open(CLEANUP_FILE, "a", encoding="utf-8") as fh:
        fh.write(f"{kind}\t{value}\n")
        fh.flush()


# ---------------------------------------------------------------------------
# CLI execution helpers
# ---------------------------------------------------------------------------

def run_cli(args, timeout=None, check=True):
    timeout = CMD_TIMEOUT if timeout is None else timeout
    cmd = [CLI_PATH] + list(args)
    t0 = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd,
            cwd=WORKSPACE,
            env=ENV,
            text=True,
            capture_output=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError(
            f"command timed out after {timeout:g}s: {' '.join(str(a) for a in args)}"
        )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed (exit {proc.returncode}): {' '.join(str(a) for a in args)}\n"
            f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
        )
    return proc, elapsed_ms


def wait_until(predicate, timeout, message, interval=0.02):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return
        if time.monotonic() >= deadline:
            raise AssertionError(message)
        time.sleep(interval)


def mount_branch(branch, rel_mountpoint):
    abs_mp = wpath(rel_mountpoint.lstrip("./")) if not os.path.isabs(rel_mountpoint) else rel_mountpoint
    os.makedirs(abs_mp, exist_ok=True)
    register_cleanup("M", abs_mp)
    run_cli(["mount", branch, rel_mountpoint], timeout=CMD_TIMEOUT)
    wait_until(
        lambda: os.path.ismount(abs_mp),
        MOUNT_WAIT,
        f"mount {branch!r} at {rel_mountpoint!r} did not become ready within {MOUNT_WAIT:g}s",
    )
    return abs_mp


def unmount_path(rel_mountpoint):
    abs_mp = wpath(rel_mountpoint.lstrip("./")) if not os.path.isabs(rel_mountpoint) else rel_mountpoint
    run_cli(["unmount", rel_mountpoint], timeout=CMD_TIMEOUT)
    wait_until(
        lambda: not os.path.ismount(abs_mp),
        UNMOUNT_WAIT,
        f"unmount {rel_mountpoint!r}: path is still mounted after {UNMOUNT_WAIT:g}s",
    )


def import_branch(src, branch):
    register_cleanup("B", branch)
    proc, elapsed_ms = run_cli(["import", src, branch], timeout=IMPORT_TIMEOUT)
    return proc, elapsed_ms


def fork_branch(src, dst):
    register_cleanup("B", dst)
    run_cli(["fork", src, dst], timeout=CMD_TIMEOUT)


def drop_branch(branch):
    run_cli(["drop", branch], timeout=CMD_TIMEOUT)


# ---------------------------------------------------------------------------
# `oceanfs list` output parsing (tolerant of common text/table/JSON formats)
# ---------------------------------------------------------------------------

ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
STATUS_RE = re.compile(r"(?i)(?<![a-z])(unmounted|mounted)(?![a-z])")


def parse_status_value(value):
    if isinstance(value, bool):
        return "mounted" if value else "unmounted"
    if value is None:
        return None
    s = str(value).strip().lower()
    if s in ("true", "yes", "1", "on", "mounted", "active"):
        return "mounted"
    if s in ("false", "no", "0", "off", "unmounted", "inactive"):
        return "unmounted"
    if "unmount" in s:
        return "unmounted"
    if "mount" in s:
        return "mounted"
    return None


def normalize_branch_name(raw):
    name = str(raw).strip().strip("`\"'[](),;:|")
    if name.startswith(PREFIX):
        rest = name[len(PREFIX):].lstrip("_-:")
        if rest:
            return rest
    return name


def split_table_line(line):
    if "|" in line:
        return [p.strip() for p in line.strip().strip("|").split("|")]
    return line.split()


def extract_mountpoint(line):
    m = re.search(r"(?i)(?:mountpoint|mount_point|mounted\s+at|at)\s*[:=]?\s*(\(?)(/[^\s,;)\]|]+)", line)
    if m:
        return m.group(2)
    m = re.search(r"(?<![A-Za-z0-9_])(/[^\s,;)\]|]+)", line)
    return m.group(1) if m else None


def _add_entry(entries, raw_name, status, mountpoint=None):
    if not raw_name or not status:
        return
    name = normalize_branch_name(raw_name)
    if not name:
        return
    entries[name] = {
        "name": name,
        "status": status,
        "mountpoint": mountpoint,
        "raw_name": str(raw_name).strip(),
    }


def _json_entries(obj):
    entries = {}
    if isinstance(obj, dict):
        lower = {str(k).lower(): v for k, v in obj.items()}
        name = None
        for key in ("name", "branch", "branch_name", "database", "db"):
            if isinstance(lower.get(key), str) and lower[key].strip():
                name = lower[key].strip()
                break
        if name:
            status = None
            for key in ("status", "state"):
                if key in lower and lower[key] is not None:
                    status = parse_status_value(lower[key])
                    if status:
                        break
            if status is None:
                for key in ("mounted", "is_mounted", "active"):
                    if key in lower and lower[key] is not None:
                        status = parse_status_value(lower[key])
                        if status:
                            break
            if status:
                mp = None
                for key in ("mountpoint", "mount_point", "mount_path", "path", "mount"):
                    val = lower.get(key)
                    if val:
                        mp = str(val)
                        break
                _add_entry(entries, name, status, mp)
                return entries
        # Mapping style: {"main": "mounted"} or {"main": {"mounted": true}}
        handled_values = set()
        for key, val in obj.items():
            if str(key).lower() in ("branches", "data", "items", "result", "results", "list"):
                continue
            if isinstance(val, (str, bool)):
                status = parse_status_value(val)
                if status:
                    _add_entry(entries, str(key), status)
                    handled_values.add(id(val))
                    continue
            if isinstance(val, dict):
                vlow = {str(k).lower(): v for k, v in val.items()}
                status = None
                for skey in ("status", "state", "mounted", "is_mounted"):
                    if skey in vlow:
                        status = parse_status_value(vlow[skey])
                        if status:
                            break
                if status:
                    mp = None
                    for mkey in ("mountpoint", "mount_point", "path", "mount"):
                        if vlow.get(mkey):
                            mp = str(vlow[mkey])
                            break
                    _add_entry(entries, str(key), status, mp)
                    handled_values.add(id(val))
                    continue
        for val in obj.values():
            if isinstance(val, (dict, list)) and id(val) not in handled_values:
                sub = _json_entries(val)
                if sub:
                    entries.update(sub)
    elif isinstance(obj, list):
        for item in obj:
            sub = _json_entries(item)
            if sub:
                entries.update(sub)
    return entries


def _try_json_parse(text):
    stripped = text.strip()
    if not stripped:
        return None
    candidates = []
    if stripped[0] in "[{":
        candidates.append(stripped)
    for idx, ch in enumerate(stripped):
        if ch in "[{":
            candidates.append(stripped[idx:])
            break
    decoder = json.JSONDecoder()
    for cand in candidates:
        try:
            obj, _ = decoder.raw_decode(cand)
        except Exception:
            continue
        entries = _json_entries(obj)
        if entries:
            return entries
    return None


def _extract_branch_from_text_line(line, tokens, header):
    if header:
        parts = split_table_line(line)
        for idx, col in enumerate(header):
            if col in ("name", "branch", "database", "db") and idx < len(parts):
                cand = parts[idx].strip("`\"'[](),;:|")
                if cand and cand.lower() not in ("name", "branch", "database", "db"):
                    return cand
    s = re.sub(r"^\s*[-*•>]\s*", "", line)
    toks = [t.strip("`\"'[](),;:|") for t in re.split(r"[\s|]+", s) if t.strip()]
    skip = {
        "mounted", "unmounted", "status", "state", "branch", "name", "database", "db",
        "at", "on", "mountpoint", "mount_point", "mount", "path", "mounted=true",
        "mounted=false", "true", "false", "-", "none", "n/a", "branches", "total",
    }
    for tok in toks:
        low = tok.lower()
        if low in skip:
            continue
        if tok.startswith(("/", "./", "../", "~")):
            continue
        if "=" in tok:
            continue
        if not re.search(r"[A-Za-z_]", tok):
            continue
        return tok
    return None


def parse_list_output(raw):
    text = ANSI_RE.sub("", raw or "")
    entries = _try_json_parse(text)
    if entries:
        return entries

    entries = {}
    header = None
    for rawline in text.splitlines():
        line = rawline.strip()
        if not line:
            continue
        if set(line) <= set("-=+|_ "):
            continue

        # Key=value / Label: value style.
        m_name = re.search(r"(?i)\b(?:name|branch|database|db)\s*[:=]\s*([^\s,|]+)", line)
        m_status = re.search(r"(?i)\b(?:status|state)\s*[:=]\s*([A-Za-z_]+)", line)
        m_mounted = re.search(r"(?i)\bmounted\s*[:=]\s*(true|false|yes|no|1|0)\b", line)
        if m_name:
            name = m_name.group(1).strip("`\"'[](),;:|")
            status = None
            if m_mounted:
                status = parse_status_value(m_mounted.group(1))
            elif m_status:
                status = parse_status_value(m_status.group(1))
            else:
                sm = STATUS_RE.search(line)
                if sm:
                    status = sm.group(1).lower()
            if status:
                _add_entry(entries, name, status, extract_mountpoint(line))
                continue

        tokens = split_table_line(line)
        lower_tokens = [t.lower().strip(":|`\"'") for t in tokens]
        if (
            any(t in ("name", "branch", "database", "db") for t in lower_tokens)
            and any(t in ("status", "state", "mounted", "mountpoint", "mount_point", "mount") for t in lower_tokens)
        ):
            header = lower_tokens
            continue

        status = None
        if header:
            parts = split_table_line(line)
            for idx, col in enumerate(header):
                if idx >= len(parts):
                    continue
                if col in ("status", "state", "mounted"):
                    candidate = parts[idx].strip("`\"'[](),;:|")
                    status = parse_status_value(candidate)
                    if status:
                        break
        if not status:
            sm = STATUS_RE.search(line)
            if sm:
                status = sm.group(1).lower()
            else:
                mm = re.search(r"(?i)\bmounted\s*[:=]\s*(true|false|yes|no|1|0)\b", line)
                if mm:
                    status = parse_status_value(mm.group(1))
        if not status:
            continue
        name = _extract_branch_from_text_line(line, tokens, header)
        if not name:
            continue
        _add_entry(entries, name, status, extract_mountpoint(line))
    return entries


def list_branches():
    proc, _ = run_cli(["list"], timeout=CMD_TIMEOUT)
    raw = proc.stdout or ""
    parsed = parse_list_output(raw)
    if not parsed:
        raise AssertionError(
            "could not parse any branch entries from `oceanfs list` output:\n"
            f"stdout:\n{raw}\nstderr:\n{proc.stderr}"
        )
    return parsed, raw


def find_branch(parsed, name):
    if name in parsed:
        return parsed[name]
    for key, entry in parsed.items():
        if key == name or key.endswith("_" + name) or key.endswith("-" + name):
            return entry
    return None


def status_of(parsed, name, raw=""):
    entry = find_branch(parsed, name)
    if entry is None:
        raise AssertionError(
            f"branch {name!r} is not listed by `oceanfs list`:\n{raw or json.dumps(parsed, ensure_ascii=False)}"
        )
    return entry


# ---------------------------------------------------------------------------
# Hashing / synthetic project / manifest / tree snapshots
# ---------------------------------------------------------------------------

def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path, chunk_size=1024 * 1024):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def read_file_bytes(path):
    with open(path, "rb") as fh:
        return fh.read()


def make_binary(size, seed):
    rng = random.Random(seed)
    data = bytearray(rng.randbytes(size))
    if size >= 4:
        data[0:2] = b"\x00\xff"
        data[-2:] = b"\xff\x00"
    elif size >= 1:
        data[0] = 0
    return bytes(data)


def _write_file(path, data, mode):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(data)
    os.chmod(path, mode)


def build_project(input_dir):
    os.makedirs(input_dir, exist_ok=True)
    os.chmod(input_dir, 0o755)

    empty_dirs = [
        "empty_dir",
        "nested/empty/deep",
        "unicode/空目录",
    ]
    for rel in empty_dirs:
        os.makedirs(os.path.join(input_dir, rel), exist_ok=True)

    def txt(s):
        return s.encode("utf-8")

    text_files = [
        ("README.md", 0o644, txt(
            "# OceanFS Synthetic Project\n\n"
            "This deterministic project exercises nested directories, empty directories,\n"
            "UTF-8 names, executable scripts, symlinks, empty files and multi-chunk binaries.\n\n"
            "## Layout\n"
            "- docs/ and docs/guides/ contain documentation\n"
            "- src/ contains a tiny Python package\n"
            "- data/ contains binary payloads up to 2.75 MiB\n"
            "- scripts/ and tools/ contain executable files (0755)\n"
            "- links/ contains relative symlinks\n"
            "- unicode/ contains UTF-8 filenames\n"
        )),
        (".gitignore", 0o644, txt("*.tmp\n__pycache__/\n")),
        (".hidden/config.ini", 0o644, txt("[app]\nmode = synthetic\nretries = 3\n")),
        ("docs/overview.md", 0o644, txt(
            "# Overview\n\nOceanFS stores this project as a forkable file-system tree.\n"
        )),
        ("docs/guides/getting-started.md", 0o644, txt(
            "# Getting Started\n\n1. Import the project.\n2. Mount the main branch.\n3. Fork a trial branch.\n"
        )),
        ("docs/guides/advanced/tuning.md", 0o644, txt(
            "# Tuning\n\nSmall files use inline storage; larger files use tiered LOB chunks.\n"
        )),
        ("docs/user guide.md", 0o644, txt(
            "# User Guide\n\nFilename contains a space.\n"
        )),
        ("src/main.py", 0o644, txt(
            "#!/usr/bin/env python3\n"
            "from lib.utils import helper\n\n"
            "def main():\n"
            "    print(helper('oceanfs'))\n\n"
            "if __name__ == '__main__':\n"
            "    main()\n"
        )),
        ("src/lib/utils.py", 0o644, txt(
            "def helper(name):\n"
            "    return f'hello from {name}'\n"
        )),
        ("src/lib/models.py", 0o644, txt(
            "from dataclasses import dataclass\n\n"
            "@dataclass\n"
            "class Road:\n"
            "    name: str\n"
            "    length: float\n"
        )),
        ("config/app.conf", 0o644, txt(
            "[server]\nhost = 127.0.0.1\nport = 8080\nworkers = 4\n"
        )),
        ("scripts/run.sh", 0o755, txt(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"oceanfs synthetic script\"\n"
        )),
        ("tools/exec.py", 0o755, txt(
            "#!/usr/bin/env python3\nprint('oceanfs executable tool')\n"
        )),
        ("unicode/你好世界.txt", 0o644, txt("你好，世界！OceanFS UTF-8 文件名测试。\n")),
        ("unicode/café-résumé.md", 0o644, txt("# Café résumé\n\nAccented UTF-8 filename.\n")),
        ("unicode/emoji-🚀.txt", 0o644, txt("Rocket emoji filename 🚀\n")),
        ("unicode/日本語/ファイル.txt", 0o644, txt("日本語のファイル名テスト。\n")),
    ]
    for rel, mode, data in text_files:
        _write_file(os.path.join(input_dir, rel), data, mode)

    binary_files = [
        ("data/medium.bin", 0o644, 128 * 1024, 104),
        ("data/large.bin", 0o644, int(2.75 * 1024 * 1024), 101),
        ("data/nested/archive.bin", 0o644, int(2.25 * 1024 * 1024), 102),
        ("data/nested/empty.bin", 0o644, 0, 103),
        ("empty-file.txt", 0o644, 0, 105),
    ]
    for rel, mode, size, seed in binary_files:
        _write_file(os.path.join(input_dir, rel), make_binary(size, seed), mode)

    symlinks = [
        ("links/readme-link", "../README.md"),
        ("links/guides-link", "../docs/guides"),
        ("links/unicode-link", "../unicode/你好世界.txt"),
    ]
    for rel, target in symlinks:
        path = os.path.join(input_dir, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        os.symlink(target, path)

    # Normalize directory modes (including empty directories) to 0755.
    for dirpath, _dirnames, _filenames in os.walk(input_dir):
        os.chmod(dirpath, 0o755)


def entry_metadata(path, rel):
    st = os.lstat(path)
    mode = stat.S_IMODE(st.st_mode)
    if stat.S_ISLNK(st.st_mode):
        target = os.readlink(path)
        return {
            "path": rel,
            "type": "symlink",
            "mode": mode,
            "size": len(target.encode("utf-8")),
            "sha256": None,
            "target": target,
        }
    if stat.S_ISDIR(st.st_mode):
        return {
            "path": rel,
            "type": "dir",
            "mode": mode,
            "size": 0,
            "sha256": None,
            "target": None,
        }
    if stat.S_ISREG(st.st_mode):
        return {
            "path": rel,
            "type": "file",
            "mode": mode,
            "size": st.st_size,
            "sha256": sha256_file(path),
            "target": None,
        }
    return {
        "path": rel,
        "type": "other",
        "mode": mode,
        "size": st.st_size,
        "sha256": None,
        "target": None,
    }


def build_manifest(root):
    entries = []

    def walk(abs_dir, rel_dir):
        with os.scandir(abs_dir) as it:
            items = sorted(it, key=lambda e: e.name)
            for entry in items:
                rel = os.path.join(rel_dir, entry.name) if rel_dir else entry.name
                rel_posix = rel.replace(os.sep, "/")
                meta = entry_metadata(entry.path, rel_posix)
                entries.append(meta)
                if meta["type"] == "dir":
                    walk(entry.path, rel)

    walk(root, "")
    entries.sort(key=lambda e: e["path"])
    return entries


def snapshot_tree(root):
    result = {}

    def walk(abs_dir, rel_dir):
        try:
            with os.scandir(abs_dir) as it:
                items = sorted(it, key=lambda e: e.name)
                for entry in items:
                    rel = os.path.join(rel_dir, entry.name) if rel_dir else entry.name
                    rel_posix = rel.replace(os.sep, "/")
                    meta = entry_metadata(entry.path, rel_posix)
                    meta.pop("path", None)
                    result[rel_posix] = meta
                    if meta["type"] == "dir":
                        walk(entry.path, rel)
        except OSError as exc:
            raise AssertionError(f"cannot list directory {abs_dir!r}: {exc}")

    walk(root, "")
    return result


def manifest_map(manifest):
    out = {}
    for entry in manifest:
        out[entry["path"]] = {
            "type": entry["type"],
            "mode": entry["mode"],
            "size": entry["size"],
            "sha256": entry["sha256"],
            "target": entry["target"],
        }
    return out


FIELDS = ("type", "mode", "size", "sha256", "target")


def assert_trees_equal(expected, actual, label):
    diffs = []
    for path in sorted(set(expected) | set(actual)):
        if path not in expected:
            diffs.append(f"extra entry: {path} ({actual[path].get('type')})")
            continue
        if path not in actual:
            diffs.append(f"missing entry: {path} ({expected[path].get('type')})")
            continue
        for key in FIELDS:
            ev = expected[path].get(key)
            av = actual[path].get(key)
            if ev != av:
                if key == "mode" and isinstance(ev, int) and isinstance(av, int):
                    diffs.append(
                        f"mismatch {path}.mode: expected {oct(ev)}, actual {oct(av)}"
                    )
                elif key == "sha256" and isinstance(ev, str) and isinstance(av, str):
                    diffs.append(
                        f"mismatch {path}.sha256: expected {ev[:16]}..., actual {av[:16]}..."
                    )
                else:
                    diffs.append(
                        f"mismatch {path}.{key}: expected {ev!r}, actual {av!r}"
                    )
    if diffs:
        shown = "\n".join(diffs[:30])
        if len(diffs) > 30:
            shown += f"\n... and {len(diffs) - 30} more difference(s)"
        raise AssertionError(f"{label}: {len(diffs)} difference(s):\n{shown}")


def assert_file_content(root, rel, data, mode=None):
    path = os.path.join(root, rel)
    st = os.lstat(path)
    if not stat.S_ISREG(st.st_mode):
        raise AssertionError(f"{rel!r} is not a regular file")
    if st.st_size != len(data):
        raise AssertionError(f"{rel!r} size mismatch: expected {len(data)}, actual {st.st_size}")
    actual_hash = sha256_file(path)
    expected_hash = sha256_bytes(data)
    if actual_hash != expected_hash:
        raise AssertionError(
            f"{rel!r} SHA-256 mismatch: expected {expected_hash}, actual {actual_hash}"
        )
    if mode is not None and stat.S_IMODE(st.st_mode) != mode:
        raise AssertionError(
            f"{rel!r} mode mismatch: expected {oct(mode)}, actual {oct(stat.S_IMODE(st.st_mode))}"
        )


# ---------------------------------------------------------------------------
# Minimal MySQL wire-protocol client (stdlib only, with optional cryptography)
# ---------------------------------------------------------------------------

CLIENT_LONG_PASSWORD = 0x00000001
CLIENT_LONG_FLAG = 0x00000004
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SSL = 0x00000800
CLIENT_TRANSACTIONS = 0x00002000
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_MULTI_RESULTS = 0x00020000
CLIENT_PLUGIN_AUTH = 0x00080000
CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 0x00200000


class MySQLProtocolError(RuntimeError):
    pass


def _recv_exact(sock, n):
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise MySQLProtocolError("unexpected EOF from MySQL server")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_packet(sock):
    header = _recv_exact(sock, 4)
    length = header[0] | (header[1] << 8) | (header[2] << 16)
    seq = header[3]
    payload = b""
    while True:
        payload += _recv_exact(sock, length)
        if length < 0xFFFFFF:
            break
        header = _recv_exact(sock, 4)
        length = header[0] | (header[1] << 8) | (header[2] << 16)
        seq = header[3]
    return payload, seq


def _send_packet(sock, payload, seq):
    header = len(payload).to_bytes(3, "little") + bytes([seq & 0xFF])
    sock.sendall(header + payload)


def _lenenc_int(data, pos):
    if pos >= len(data):
        raise MySQLProtocolError("truncated length-encoded integer")
    first = data[pos]
    if first < 0xFB:
        return first, pos + 1
    if first == 0xFC:
        return int.from_bytes(data[pos + 1:pos + 3], "little"), pos + 3
    if first == 0xFD:
        return int.from_bytes(data[pos + 1:pos + 4], "little"), pos + 4
    if first == 0xFE:
        return int.from_bytes(data[pos + 1:pos + 9], "little"), pos + 9
    raise MySQLProtocolError(f"invalid length-encoded integer prefix 0x{first:02x}")


def _lenenc_bytes(data, pos):
    if pos >= len(data):
        raise MySQLProtocolError("truncated length-encoded string")
    if data[pos] == 0xFB:
        return None, pos + 1
    n, pos = _lenenc_int(data, pos)
    end = pos + n
    if end > len(data):
        raise MySQLProtocolError("length-encoded string exceeds packet")
    return data[pos:end], end


def _parse_handshake(payload):
    if not payload:
        raise MySQLProtocolError("empty MySQL handshake packet")
    if payload[0] == 0xFF:
        code = int.from_bytes(payload[1:3], "little") if len(payload) >= 3 else 0
        msg = payload[3:].decode("utf-8", "replace") if len(payload) > 3 else ""
        raise MySQLProtocolError(f"MySQL server refused connection ({code}): {msg}")
    pos = 0
    protocol = payload[pos]
    pos += 1
    if protocol != 10:
        raise MySQLProtocolError(f"unsupported MySQL protocol version {protocol}")
    end = payload.find(b"\x00", pos)
    if end < 0:
        raise MySQLProtocolError("malformed MySQL handshake (server version)")
    server_version = payload[pos:end].decode("utf-8", "replace")
    pos = end + 1
    if pos + 4 > len(payload):
        raise MySQLProtocolError("malformed MySQL handshake (connection id)")
    pos += 4  # connection id
    auth1 = payload[pos:pos + 8]
    pos += 8
    pos += 1  # filler
    cap_low = int.from_bytes(payload[pos:pos + 2], "little")
    pos += 2
    if pos >= len(payload):
        return {
            "server_version": server_version,
            "caps": cap_low,
            "scramble": auth1,
            "plugin": b"mysql_native_password",
        }
    charset = payload[pos]
    pos += 1
    pos += 2  # status flags
    cap_high = int.from_bytes(payload[pos:pos + 2], "little")
    pos += 2
    caps = cap_low | (cap_high << 16)
    auth_len = payload[pos] if pos < len(payload) else 0
    pos += 1
    pos += 10  # reserved
    if caps & (CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH) or auth_len:
        part2_len = max(13, auth_len - 8)
    else:
        part2_len = 0
    auth2 = payload[pos:pos + part2_len]
    pos += part2_len
    plugin = b""
    if (caps & CLIENT_PLUGIN_AUTH) and pos < len(payload):
        end = payload.find(b"\x00", pos)
        if end < 0:
            plugin = payload[pos:]
        else:
            plugin = payload[pos:end]
    scramble = (auth1 + auth2)[:20]
    return {
        "server_version": server_version,
        "caps": caps,
        "scramble": scramble,
        "plugin": plugin or b"mysql_native_password",
        "charset": charset,
    }


def _auth_response(plugin_name, password_bytes, scramble):
    plugin = (plugin_name or b"").decode("utf-8", "replace").lower()
    if plugin in ("", "mysql_native_password"):
        if not password_bytes:
            return b""
        if not scramble:
            return b""
        stage1 = hashlib.sha1(password_bytes).digest()
        stage2 = hashlib.sha1(stage1).digest()
        mixed = hashlib.sha1(scramble + stage2).digest()
        return bytes(a ^ b for a, b in zip(stage1, mixed))
    if plugin == "caching_sha2_password":
        if not password_bytes:
            return b""
        if not scramble:
            return b""
        p1 = hashlib.sha256(password_bytes).digest()
        p3 = hashlib.sha256(hashlib.sha256(p1).digest()).digest()
        mixed = hashlib.sha256(p3 + scramble).digest()
        return bytes(a ^ b for a, b in zip(p1, mixed))
    if plugin == "mysql_clear_password":
        return password_bytes + b"\x00"
    if plugin == "sha256_password":
        return b"\x01"
    raise MySQLProtocolError(f"unsupported MySQL auth plugin {plugin!r}")


def _rsa_encrypt_password(pem_bytes, password_bytes):
    try:
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
    except Exception as exc:
        raise MySQLProtocolError(
            "caching_sha2_password/sha256_password full auth needs TLS or the "
            f"Python 'cryptography' package (RSA key exchange failed: {exc})"
        )
    public_key = serialization.load_pem_public_key(pem_bytes)
    return public_key.encrypt(
        password_bytes + b"\x00",
        padding.OAEP(
            mgf=padding.MGF1(algorithm=hashes.SHA1()),
            algorithm=hashes.SHA1(),
            label=None,
        ),
    )


def _authenticate(sock, user, password_bytes, handshake, use_ssl):
    server_caps = handshake["caps"]
    caps = (
        CLIENT_LONG_PASSWORD
        | CLIENT_LONG_FLAG
        | CLIENT_PROTOCOL_41
        | CLIENT_TRANSACTIONS
        | CLIENT_SECURE_CONNECTION
        | CLIENT_MULTI_RESULTS
    )
    if server_caps & CLIENT_PLUGIN_AUTH:
        caps |= CLIENT_PLUGIN_AUTH
    if use_ssl:
        if not (server_caps & CLIENT_SSL):
            raise MySQLProtocolError("MySQL server does not advertise TLS support")
        caps |= CLIENT_SSL
        ssl_req = struct.pack("<IIB", caps, 16 * 1024 * 1024, 45) + b"\x00" * 23
        _send_packet(sock, ssl_req, 1)
        ctx = ssl._create_unverified_context()
        sock = ctx.wrap_socket(sock, server_hostname=HOST)
        send_seq = 2
    else:
        send_seq = 1

    plugin_name = handshake["plugin"] or b"mysql_native_password"
    scramble = handshake["scramble"]
    plugin_lower = plugin_name.decode("utf-8", "replace").lower()
    if plugin_lower == "sha256_password":
        token = (password_bytes + b"\x00") if use_ssl else b"\x01"
    else:
        token = _auth_response(plugin_name, password_bytes, scramble)

    payload = struct.pack("<IIB", caps, 16 * 1024 * 1024, 45) + b"\x00" * 23
    payload += user.encode("utf-8") + b"\x00"
    if caps & CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA:
        if len(token) < 0xFB:
            payload += bytes([len(token)]) + token
        else:
            payload += b"\xfc" + len(token).to_bytes(2, "little") + token
    elif caps & CLIENT_SECURE_CONNECTION:
        payload += bytes([len(token)]) + token
    else:
        payload += token + b"\x00"
    if caps & CLIENT_PLUGIN_AUTH:
        payload += plugin_name + b"\x00"
    _send_packet(sock, payload, send_seq)

    while True:
        pkt, seq = _read_packet(sock)
        if not pkt:
            raise MySQLProtocolError("empty packet during MySQL authentication")
        first = pkt[0]
        if first == 0x00:
            return sock
        if first == 0xFF:
            code = int.from_bytes(pkt[1:3], "little") if len(pkt) >= 3 else 0
            msg = pkt[3:].decode("utf-8", "replace") if len(pkt) > 3 else ""
            raise MySQLProtocolError(f"MySQL authentication failed ({code}): {msg}")
        if first == 0xFE and len(pkt) > 1:
            rest = pkt[1:]
            nul = rest.find(b"\x00")
            if nul < 0:
                raise MySQLProtocolError("malformed auth switch request")
            plugin_name = rest[:nul]
            auth_data = rest[nul + 1:]
            plugin_lower = plugin_name.decode("utf-8", "replace").lower()
            scramble = auth_data[:20]
            if plugin_lower == "sha256_password":
                token = (password_bytes + b"\x00") if use_ssl else b"\x01"
            elif plugin_lower == "mysql_clear_password" and not use_ssl:
                # Sending cleartext without TLS is intentionally refused.
                raise MySQLProtocolError("mysql_clear_password requires TLS")
            else:
                token = _auth_response(plugin_name, password_bytes, scramble)
            _send_packet(sock, token, (seq + 1) & 0xFF)
            continue
        if first == 0x01:
            data = pkt[1:]
            if plugin_lower == "caching_sha2_password":
                if data == b"\x03":
                    continue
                if data == b"\x04":
                    if use_ssl:
                        _send_packet(sock, password_bytes + b"\x00", (seq + 1) & 0xFF)
                        continue
                    _send_packet(sock, b"\x02", (seq + 1) & 0xFF)
                    key_pkt, key_seq = _read_packet(sock)
                    if not key_pkt or key_pkt[0] != 0x01:
                        if key_pkt and key_pkt[0] == 0xFF:
                            msg = key_pkt[3:].decode("utf-8", "replace") if len(key_pkt) > 3 else ""
                            raise MySQLProtocolError(f"public key request failed: {msg}")
                        raise MySQLProtocolError("unexpected response to MySQL public key request")
                    encrypted = _rsa_encrypt_password(key_pkt[1:], password_bytes)
                    _send_packet(sock, encrypted, (key_seq + 1) & 0xFF)
                    continue
                raise MySQLProtocolError(f"unexpected caching_sha2 auth data: {data[:16]!r}")
            if plugin_lower == "sha256_password" and data.startswith(b"-----BEGIN"):
                if use_ssl:
                    raise MySQLProtocolError("unexpected RSA key over TLS")
                encrypted = _rsa_encrypt_password(data, password_bytes)
                _send_packet(sock, encrypted, (seq + 1) & 0xFF)
                continue
            raise MySQLProtocolError(f"unsupported auth more data: {data[:24]!r}")
        raise MySQLProtocolError(f"unexpected MySQL auth packet 0x{first:02x}")


def _raw_connect(host, port, user, password_bytes, use_ssl):
    sock = socket.create_connection((host, port), timeout=10)
    sock.settimeout(30)
    try:
        pkt, _seq = _read_packet(sock)
        handshake = _parse_handshake(pkt)
        sock = _authenticate(sock, user, password_bytes, handshake, use_ssl)
        return sock
    except Exception:
        try:
            sock.close()
        except Exception:
            pass
        raise


def _query_on_socket(sock, sql):
    _send_packet(sock, b"\x03" + sql.encode("utf-8"), 0)
    pkt, _seq = _read_packet(sock)
    if not pkt:
        raise MySQLProtocolError("empty response to SQL query")
    if pkt[0] == 0xFF:
        code = int.from_bytes(pkt[1:3], "little") if len(pkt) >= 3 else 0
        msg = pkt[3:].decode("utf-8", "replace") if len(pkt) > 3 else ""
        raise MySQLProtocolError(f"SQL error ({code}): {msg}")
    if pkt[0] == 0x00:
        return []
    if pkt[0] == 0xFB:
        raise MySQLProtocolError("LOAD DATA LOCAL INFILE is not supported")
    ncols, _ = _lenenc_int(pkt, 0)
    for _ in range(ncols):
        col_pkt, _seq = _read_packet(sock)
        if col_pkt and col_pkt[0] == 0xFF:
            msg = col_pkt[3:].decode("utf-8", "replace") if len(col_pkt) > 3 else ""
            raise MySQLProtocolError(f"SQL column error: {msg}")
    eof_pkt, _seq = _read_packet(sock)
    if not eof_pkt or not (eof_pkt[0] == 0xFE and len(eof_pkt) < 9):
        raise MySQLProtocolError(
            f"unexpected packet after column definitions: {eof_pkt[:8]!r}"
        )
    rows = []
    while True:
        row_pkt, _seq = _read_packet(sock)
        if not row_pkt:
            raise MySQLProtocolError("unexpected EOF while reading result rows")
        if row_pkt[0] == 0xFF:
            code = int.from_bytes(row_pkt[1:3], "little") if len(row_pkt) >= 3 else 0
            msg = row_pkt[3:].decode("utf-8", "replace") if len(row_pkt) > 3 else ""
            raise MySQLProtocolError(f"SQL row error ({code}): {msg}")
        if row_pkt[0] == 0xFE and len(row_pkt) < 9:
            break
        values = []
        pos = 0
        for _ in range(ncols):
            raw_val, pos = _lenenc_bytes(row_pkt, pos)
            if raw_val is None:
                values.append(None)
            else:
                values.append(raw_val.decode("utf-8", "replace"))
        rows.append(tuple(values))
    return rows


def _sql_via_raw(sql):
    password_bytes = PASSWORD.encode("utf-8")
    errors = []
    for use_ssl in (False, True):
        sock = None
        try:
            sock = _raw_connect(HOST, PORT, USER, password_bytes, use_ssl)
            rows = _query_on_socket(sock, sql)
            try:
                _send_packet(sock, b"\x01", 0)  # COM_QUIT
            except Exception:
                pass
            sock.close()
            return rows
        except Exception as exc:
            errors.append(f"{'TLS' if use_ssl else 'plain'}: {type(exc).__name__}: {exc}")
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
    raise MySQLProtocolError("; ".join(errors))


def _sql_via_cli(cli, sql):
    env = os.environ.copy()
    if PASSWORD:
        env["MYSQL_PWD"] = PASSWORD
    else:
        env.pop("MYSQL_PWD", None)
    cmd = [
        cli,
        "--protocol=TCP",
        "-h", HOST,
        "-P", str(PORT),
        "-u", USER,
        "-N",
        "-B",
        "-e", sql,
    ]
    proc = subprocess.run(
        cmd,
        env=env,
        text=True,
        capture_output=True,
        timeout=30,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise MySQLProtocolError(f"{os.path.basename(cli)} failed: {err[:500]}")
    rows = []
    for line in proc.stdout.splitlines():
        if line == "":
            continue
        fields = line.split("\t")
        vals = []
        for field in fields:
            if field in ("NULL", "\\N"):
                vals.append(None)
            else:
                vals.append(field)
        rows.append(tuple(vals))
    return rows


def _sql_via_python_driver(sql):
    errors = []
    # PyMySQL
    try:
        import pymysql  # type: ignore
        conn = pymysql.connect(
            host=HOST, port=PORT, user=USER, password=PASSWORD,
            connect_timeout=10, read_timeout=30, write_timeout=30,
            charset="utf8mb4",
        )
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                return [tuple(r) for r in cur.fetchall()]
        finally:
            conn.close()
    except ImportError:
        pass
    except Exception as exc:
        errors.append(f"pymysql: {exc}")
    # mysqlclient / MySQLdb
    try:
        import MySQLdb  # type: ignore
        conn = MySQLdb.connect(
            host=HOST, port=PORT, user=USER, passwd=PASSWORD, connect_timeout=10,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()]
            cur.close()
            return rows
        finally:
            conn.close()
    except ImportError:
        pass
    except Exception as exc:
        errors.append(f"MySQLdb: {exc}")
    # mysql-connector-python
    try:
        import mysql.connector  # type: ignore
        conn = mysql.connector.connect(
            host=HOST, port=PORT, user=USER, password=PASSWORD,
            connection_timeout=10,
        )
        try:
            cur = conn.cursor()
            cur.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()]
            cur.close()
            return rows
        finally:
            conn.close()
    except ImportError:
        pass
    except Exception as exc:
        errors.append(f"mysql.connector: {exc}")
    if errors:
        raise MySQLProtocolError("; ".join(errors))
    raise ImportError("no Python MySQL driver installed")


def run_sql(sql):
    errors = []
    try:
        return _sql_via_python_driver(sql)
    except ImportError:
        pass
    except Exception as exc:
        errors.append(f"python-driver: {exc}")
    cli = shutil.which("mysql") or shutil.which("mariadb")
    if cli:
        try:
            return _sql_via_cli(cli, sql)
        except Exception as exc:
            errors.append(f"cli: {exc}")
    try:
        return _sql_via_raw(sql)
    except Exception as exc:
        errors.append(f"raw-tcp: {exc}")
    raise MySQLProtocolError(" | ".join(errors[-3:]))


def _to_int(value):
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    s = str(value).strip()
    if not s or s.upper() in ("NULL", "\\N", "NONE"):
        return 0
    try:
        return int(s)
    except ValueError:
        try:
            return int(float(s))
        except ValueError:
            return 0


COW_TABLES = (
    "ofs_branches",
    "ofs_inodes",
    "ofs_dentries",
    "ofs_chunk_map",
    "ofs_chunks",
)
FORK_DB_TABLES = ("inodes", "dentries", "file_chunks")


def quote_ident(name):
    return "`" + str(name).replace("`", "``") + "`"


def sql_literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def _query_schema_tables(schema, wanted=None):
    rows = run_sql(
        f"SELECT TABLE_NAME FROM information_schema.TABLES "
        f"WHERE TABLE_SCHEMA = {sql_literal(schema)}"
    )
    names = []
    for row in rows:
        if row and row[0] is not None:
            name = str(row[0])
            if wanted is None or name in wanted:
                names.append(name)
    return names


def _fork_db_schemas():
    esc = sql_literal(PREFIX)
    n = len(PREFIX)
    errors = []
    empty_result = []
    for sql in (
        f"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA "
        f"WHERE LEFT(SCHEMA_NAME, {n}) = {esc}",
        f"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA "
        f"WHERE SCHEMA_NAME LIKE {sql_literal(PREFIX + '%')}",
        f"SELECT DISTINCT TABLE_SCHEMA FROM information_schema.TABLES "
        f"WHERE LEFT(TABLE_SCHEMA, {n}) = {esc}",
    ):
        try:
            rows = run_sql(sql)
            schemas = sorted({str(r[0]) for r in rows if r and r[0] is not None})
            if schemas:
                return schemas
            empty_result = []
        except Exception as exc:
            errors.append(str(exc))
    if not errors:
        return empty_result
    raise MySQLProtocolError("; ".join(errors[-2:]))


def analyze_storage_tables():
    """Best-effort ANALYZE TABLE so storage statistics are fresh."""
    result = {
        "ok": False,
        "mode": STORAGE_MODE,
        "statements": [],
        "warnings": [],
    }
    try:
        if STORAGE_MODE == "cow":
            if not DATABASE:
                result["warnings"].append("no OCEANFS_DATABASE configured")
                return result
            try:
                names = _query_schema_tables(DATABASE, set(COW_TABLES))
            except Exception as exc:
                result["warnings"].append(f"table discovery failed: {exc}")
                names = list(COW_TABLES)
            if not names:
                result["warnings"].append("no OceanFS CoW tables found")
                return result
            table_list = ", ".join(
                f"{quote_ident(DATABASE)}.{quote_ident(name)}" for name in names
            )
            stmt = f"ANALYZE TABLE {table_list}"
            try:
                run_sql(stmt)
                result["statements"].append(stmt)
                result["ok"] = True
            except Exception as exc:
                result["warnings"].append(f"{stmt}: {exc}")
                for name in names:
                    single = f"ANALYZE TABLE {quote_ident(DATABASE)}.{quote_ident(name)}"
                    try:
                        run_sql(single)
                        result["statements"].append(single)
                        result["ok"] = True
                    except Exception as exc2:
                        result["warnings"].append(f"{single}: {exc2}")
        else:
            try:
                schemas = _fork_db_schemas()
            except Exception as exc:
                result["warnings"].append(f"schema discovery failed: {exc}")
                schemas = []
            for schema in schemas:
                try:
                    names = _query_schema_tables(schema, set(FORK_DB_TABLES))
                except Exception as exc:
                    result["warnings"].append(f"{schema}: table discovery failed: {exc}")
                    names = []
                if not names:
                    continue
                table_list = ", ".join(
                    f"{quote_ident(schema)}.{quote_ident(name)}" for name in names
                )
                stmt = f"ANALYZE TABLE {table_list}"
                try:
                    run_sql(stmt)
                    result["statements"].append(stmt)
                    result["ok"] = True
                except Exception as exc:
                    result["warnings"].append(f"{stmt}: {exc}")
                    for name in names:
                        single = f"ANALYZE TABLE {quote_ident(schema)}.{quote_ident(name)}"
                        try:
                            run_sql(single)
                            result["statements"].append(single)
                            result["ok"] = True
                        except Exception as exc2:
                            result["warnings"].append(f"{single}: {exc2}")
    except Exception as exc:
        result["warnings"].append(str(exc))
    return result


def query_db_storage():
    """Physical table+index bytes from information_schema.TABLES."""
    base = {
        "mode": STORAGE_MODE,
        "database": DATABASE if STORAGE_MODE == "cow" else None,
    }
    if STORAGE_MODE == "cow":
        if not DATABASE:
            return {
                "available": False,
                "error": "no OCEANFS_DATABASE configured for cow mode",
                **base,
            }
        esc = sql_literal(DATABASE)
        where = f"TABLE_SCHEMA = {esc}"
        total_queries = [
            f"SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
            f"SELECT COALESCE(SUM(DATA_LENGTH), 0) + COALESCE(SUM(INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
            f"SELECT COALESCE(SUM(DATA_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
        ]
        count_sql = f"SELECT COUNT(*) FROM information_schema.TABLES WHERE {where}"
        per_db_sql = (
            f"SELECT TABLE_SCHEMA, COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where} "
            f"GROUP BY TABLE_SCHEMA ORDER BY TABLE_SCHEMA"
        )
        per_table_sql = (
            f"SELECT TABLE_NAME, COALESCE(DATA_LENGTH + INDEX_LENGTH, 0) "
            f"FROM information_schema.TABLES WHERE {where} ORDER BY TABLE_NAME"
        )
        scope_desc = f"database {DATABASE!r}"
    else:
        esc = sql_literal(PREFIX)
        n = len(PREFIX)
        where = f"LEFT(TABLE_SCHEMA, {n}) = {esc}"
        total_queries = [
            f"SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
            f"SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES "
            f"WHERE TABLE_SCHEMA LIKE {sql_literal(PREFIX + '%')}",
            f"SELECT COALESCE(SUM(DATA_LENGTH), 0) + COALESCE(SUM(INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
            f"SELECT COALESCE(SUM(DATA_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where}",
        ]
        count_sql = f"SELECT COUNT(*) FROM information_schema.TABLES WHERE {where}"
        per_db_sql = (
            f"SELECT TABLE_SCHEMA, COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
            f"FROM information_schema.TABLES WHERE {where} "
            f"GROUP BY TABLE_SCHEMA ORDER BY TABLE_SCHEMA"
        )
        per_table_sql = (
            f"SELECT CONCAT(TABLE_SCHEMA, '.', TABLE_NAME), "
            f"COALESCE(DATA_LENGTH + INDEX_LENGTH, 0) "
            f"FROM information_schema.TABLES WHERE {where} "
            f"ORDER BY TABLE_SCHEMA, TABLE_NAME"
        )
        scope_desc = f"prefix {PREFIX!r}"

    errors = []
    total = None
    used_query = None
    for sql in total_queries:
        try:
            rows = run_sql(sql)
            total = _to_int(rows[0][0]) if rows and rows[0] else 0
            used_query = sql
            break
        except Exception as exc:
            errors.append(str(exc))
    if total is None:
        return {
            "available": False,
            "error": "all storage queries failed: " + " | ".join(errors[-2:]),
            **base,
        }

    count = None
    try:
        rows = run_sql(count_sql)
        count = _to_int(rows[0][0]) if rows and rows[0] else 0
    except Exception:
        count = None

    if count == 0:
        return {
            "available": False,
            "error": f"no tables found in information_schema.TABLES for {scope_desc}",
            "total_bytes": 0,
            **base,
        }

    per_db = {}
    try:
        rows = run_sql(per_db_sql)
        for row in rows:
            if row and row[0] is not None:
                per_db[str(row[0])] = _to_int(row[1] if len(row) > 1 else 0)
    except Exception as exc:
        per_db = {"_warning": f"per-db breakdown unavailable: {exc}"}

    per_table = {}
    try:
        rows = run_sql(per_table_sql)
        for row in rows:
            if row and row[0] is not None:
                per_table[str(row[0])] = _to_int(row[1] if len(row) > 1 else 0)
    except Exception as exc:
        per_table = {"_warning": f"per-table breakdown unavailable: {exc}"}

    return {
        "available": True,
        "total_bytes": total,
        "table_count": count,
        "per_db": per_db,
        "per_table": per_table,
        "query": used_query,
        **base,
    }


def query_logical_payload():
    """Logical payload bytes: SUM(OCTET_LENGTH(data)) from chunk tables."""
    result = {
        "available": False,
        "mode": STORAGE_MODE,
        "table": "ofs_chunks" if STORAGE_MODE == "cow" else "file_chunks",
        "total_bytes": None,
        "total_rows": None,
        "per_db": {},
        "error": None,
    }
    if STORAGE_MODE == "cow":
        if not DATABASE:
            result["error"] = "no OCEANFS_DATABASE configured for cow mode"
            return result
        sql = (
            f"SELECT COALESCE(SUM(OCTET_LENGTH(`data`)), 0), COUNT(*) "
            f"FROM {quote_ident(DATABASE)}.{quote_ident('ofs_chunks')}"
        )
        try:
            rows = run_sql(sql)
            if rows and rows[0]:
                result["total_bytes"] = _to_int(rows[0][0])
                result["total_rows"] = (
                    _to_int(rows[0][1]) if len(rows[0]) > 1 else None
                )
                result["per_db"] = {DATABASE: result["total_bytes"]}
                result["query"] = sql
                result["available"] = True
            else:
                result["error"] = "empty result from ofs_chunks payload query"
        except Exception as exc:
            result["error"] = str(exc)
        return result

    # fork-db mode: sum file_chunks payload over every branch database.
    esc = sql_literal(PREFIX)
    n = len(PREFIX)
    try:
        rows = run_sql(
            f"SELECT DISTINCT TABLE_SCHEMA FROM information_schema.TABLES "
            f"WHERE TABLE_NAME = 'file_chunks' AND LEFT(TABLE_SCHEMA, {n}) = {esc}"
        )
        schemas = sorted({str(r[0]) for r in rows if r and r[0] is not None})
    except Exception as exc:
        result["error"] = str(exc)
        return result
    if not schemas:
        result.update(
            {
                "available": True,
                "total_bytes": 0,
                "total_rows": 0,
                "per_db": {},
                "query": "SUM(OCTET_LENGTH(data)) over file_chunks (no tables yet)",
            }
        )
        return result

    total = 0
    total_rows = 0
    per_db = {}
    for schema in schemas:
        sql = (
            f"SELECT COALESCE(SUM(OCTET_LENGTH(`data`)), 0), COUNT(*) "
            f"FROM {quote_ident(schema)}.{quote_ident('file_chunks')}"
        )
        try:
            rows = run_sql(sql)
            value = _to_int(rows[0][0]) if rows and rows[0] else 0
            count = _to_int(rows[0][1]) if rows and rows[0] and len(rows[0]) > 1 else 0
            per_db[schema] = value
            total += value
            total_rows += count
        except Exception as exc:
            result["error"] = f"{schema}: {exc}"
            return result
    result.update(
        {
            "available": True,
            "total_bytes": total,
            "total_rows": total_rows,
            "per_db": per_db,
            "query": "SUM(OCTET_LENGTH(data)) over file_chunks in prefix databases",
        }
    )
    return result


def storage_snapshot(label):
    analyze = analyze_storage_tables()
    physical = query_db_storage()
    logical = query_logical_payload()
    return {
        "label": label,
        "analyze": analyze,
        "physical": physical,
        "logical": logical,
    }


def helper_create_db(db_name):
    if not db_name:
        print("empty database name", file=sys.stderr)
        return 2
    sql = f"CREATE DATABASE IF NOT EXISTS {quote_ident(db_name)}"
    try:
        run_sql(sql)
    except Exception as exc:
        print(f"CREATE DATABASE failed for {db_name!r}: {exc}", file=sys.stderr)
        return 1
    return 0


def helper_cleanup_db(mode, database, owned, prefix):
    errors = []
    owned_flag = str(owned).strip().lower() in ("1", "true", "yes")
    if mode == "cow":
        if not database:
            return 0
        if owned_flag:
            statements = [f"DROP DATABASE IF EXISTS {quote_ident(database)}"]
        else:
            # Caller-provided pre-created database: never DROP DATABASE.
            # Only drop the OceanFS tables created inside it.
            statements = [
                f"DROP TABLE IF EXISTS {quote_ident(database)}.{quote_ident(table)}"
                for table in COW_TABLES
            ]
        for sql in statements:
            try:
                run_sql(sql)
            except Exception as exc:
                errors.append(f"{sql}: {exc}")
    elif mode == "fork-db":
        if not prefix:
            return 0
        esc = sql_literal(prefix)
        n = len(prefix)
        schemas = []
        for sql in (
            f"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA "
            f"WHERE LEFT(SCHEMA_NAME, {n}) = {esc}",
            f"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA "
            f"WHERE SCHEMA_NAME LIKE {sql_literal(prefix + '%')}",
            f"SELECT DISTINCT TABLE_SCHEMA FROM information_schema.TABLES "
            f"WHERE LEFT(TABLE_SCHEMA, {n}) = {esc}",
        ):
            try:
                rows = run_sql(sql)
                schemas = sorted({str(r[0]) for r in rows if r and r[0] is not None})
                if schemas:
                    break
            except Exception as exc:
                errors.append(str(exc))
        for schema in schemas:
            try:
                run_sql(f"DROP DATABASE IF EXISTS {quote_ident(schema)}")
            except Exception as exc:
                errors.append(f"DROP DATABASE {schema}: {exc}")
    else:
        errors.append(f"unknown storage mode {mode!r}")
    if errors:
        print("; ".join(errors[-3:]), file=sys.stderr)
    return 0


# ---------------------------------------------------------------------------
# Functional tests
# ---------------------------------------------------------------------------

manifest = []
manifest_initial = {}
import_ms = None
test1_passed = False


def test_import_integrity():
    global import_ms, test1_passed
    register_cleanup("B", "main")
    t0 = time.perf_counter()
    try:
        proc, _ = run_cli(["import", "./input", "main"], timeout=IMPORT_TIMEOUT)
    finally:
        import_ms = (time.perf_counter() - t0) * 1000.0
    mount_branch("main", "./work")

    moved = os.path.join(TMP_ROOT, "input.moved")
    if os.path.lexists(moved):
        shutil.rmtree(moved, ignore_errors=True)
    os.rename(wpath("input"), moved)
    if os.path.exists(wpath("input")):
        raise AssertionError("./input still exists after moving it away")

    parsed, raw = list_branches()
    entry = status_of(parsed, "main", raw)
    if entry["status"] != "mounted":
        raise AssertionError(
            f"`oceanfs list` should report main as mounted; got {entry!r}\n{raw}"
        )
    actual = snapshot_tree(wpath("work"))
    assert_trees_equal(manifest_initial, actual, "imported main vs manifest")
    test1_passed = True
    return f"import={import_ms:.2f} ms; verified {len(manifest)} manifest entries after moving ./input away"


def test_persistence():
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    new_data = b"persisted across unmount/restart and remount\n" + bytes(range(256))
    path = os.path.join(work, "persist_new.txt")
    with open(path, "wb") as fh:
        fh.write(new_data)
    st = os.stat(path)
    expected = dict(manifest_initial)
    expected["persist_new.txt"] = {
        "type": "file",
        "mode": stat.S_IMODE(st.st_mode),
        "size": len(new_data),
        "sha256": sha256_bytes(new_data),
        "target": None,
    }
    if read_file_bytes(path) != new_data:
        raise AssertionError("persist_new.txt immediate read-back mismatch")

    unmount_path("./work")
    shutil.rmtree(STATE_DIR, ignore_errors=True)
    os.makedirs(STATE_DIR, exist_ok=True)
    restarted = mount_branch("main", "./work_restarted")
    assert_trees_equal(expected, snapshot_tree(restarted), "main after restart at ./work_restarted")
    if read_file_bytes(os.path.join(restarted, "persist_new.txt")) != new_data:
        raise AssertionError("persist_new.txt missing/changed after restart")
    if sha256_file(os.path.join(restarted, "data/large.bin")) != manifest_initial["data/large.bin"]["sha256"]:
        raise AssertionError("data/large.bin changed after restart")
    unmount_path("./work_restarted")
    mount_branch("main", "./work")
    return "persisted new file + original files after state-dir wipe and remount at ./work_restarted"


def test_binary_overwrite():
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    subdir = "binary_tests/new_subdir"
    os.makedirs(os.path.join(work, subdir), exist_ok=True)
    rel = subdir + "/payload.bin"
    path = os.path.join(work, rel)
    stages = [
        ("2.5 MiB", 2 * 1024 * 1024 + 512 * 1024, 301),
        ("17 KiB", 17 * 1024, 302),
        ("37 bytes", 37, 303),
    ]
    hashes = []
    for label, size, seed in stages:
        data = make_binary(size, seed)
        with open(path, "wb") as fh:
            fh.write(data)
        st = os.stat(path)
        if st.st_size != len(data):
            raise AssertionError(
                f"{label} overwrite: expected size {len(data)}, actual {st.st_size}"
            )
        actual_hash = sha256_file(path)
        expected_hash = sha256_bytes(data)
        if actual_hash != expected_hash:
            raise AssertionError(
                f"{label} overwrite: SHA-256 mismatch (expected {expected_hash}, actual {actual_hash})"
            )
        hashes.append(f"{label}={expected_hash[:12]}...")
    return "verified binary overwrite stages: " + ", ".join(hashes)


def test_empty_files():
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    rel = "zero_created.txt"
    path = os.path.join(work, rel)
    with open(path, "wb"):
        pass
    if rel not in os.listdir(work):
        raise AssertionError(f"{rel} not listed after creation")
    st = os.stat(path)
    if st.st_size != 0:
        raise AssertionError(f"{rel} size should be 0, got {st.st_size}")
    if read_file_bytes(path) != b"":
        raise AssertionError(f"{rel} should read as empty")
    os.unlink(path)
    if rel in os.listdir(work):
        raise AssertionError(f"{rel} still listed after deletion")
    try:
        with open(path, "rb") as fh:
            fh.read()
    except FileNotFoundError as exc:
        if exc.errno != errno.ENOENT:
            raise AssertionError(f"expected ENOENT, got errno {exc.errno}")
    except OSError as exc:
        raise AssertionError(f"expected ENOENT, got {exc!r}")
    else:
        raise AssertionError(f"{rel} still readable after deletion")

    orig_empty = os.path.join(work, "empty-file.txt")
    if os.stat(orig_empty).st_size != 0 or read_file_bytes(orig_empty) != b"":
        raise AssertionError("original empty-file.txt is not a 0-byte file")
    return "zero-byte file listed/read as empty; deletion removes it from listdir and open() raises ENOENT"


def test_initial_fork_state():
    fork_branch("main", "trial")
    parsed, raw = list_branches()
    trial_entry = status_of(parsed, "trial", raw)
    main_entry = status_of(parsed, "main", raw)
    if trial_entry["status"] != "unmounted":
        raise AssertionError(
            f"trial should be unmounted immediately after fork; got {trial_entry!r}\n{raw}"
        )
    if main_entry["status"] != "mounted":
        raise AssertionError(f"main should remain mounted; got {main_entry!r}\n{raw}")
    mp = mount_branch("trial", "./test")
    expected = snapshot_tree(wpath("work"))
    actual = snapshot_tree(mp)
    assert_trees_equal(expected, actual, "initial trial snapshot vs main")
    unmount_path("./test")
    return f"trial listed unmounted while main mounted; mounted trial matches main ({len(expected)} entries)"


def test_changes_before_fork():
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    added_data = b"added before fork\n"
    with open(os.path.join(work, "before_fork_added.txt"), "wb") as fh:
        fh.write(added_data)
    readme_path = os.path.join(work, "README.md")
    old_readme = read_file_bytes(readme_path)
    new_readme = old_readme + b"\nmodified before fork\n"
    with open(readme_path, "wb") as fh:
        fh.write(new_readme)
    deleted_rel = "docs/guides/getting-started.md"
    os.unlink(os.path.join(work, deleted_rel))

    expected = snapshot_tree(work)
    fork_branch("main", "before_fork_branch")
    mp = mount_branch("before_fork_branch", "./before_fork_mp")
    actual = snapshot_tree(mp)
    assert_trees_equal(expected, actual, "before_fork_branch vs main changes")
    if read_file_bytes(os.path.join(mp, "before_fork_added.txt")) != added_data:
        raise AssertionError("added file missing/wrong in before_fork_branch")
    if read_file_bytes(os.path.join(mp, "README.md")) != new_readme:
        raise AssertionError("modified README.md missing/wrong in before_fork_branch")
    if os.path.lexists(os.path.join(mp, deleted_rel)):
        raise AssertionError(f"deleted {deleted_rel} still present in before_fork_branch")
    unmount_path("./before_fork_mp")
    return "add, modify and delete before fork all present in before_fork_branch"


def test_snapshot_timing():
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    pre_snap = snapshot_tree(work)
    old_main_py = read_file_bytes(os.path.join(work, "src/main.py"))
    new_main_py = old_main_py + b"\n# modified after fork\n"

    fork_branch("main", "snap_timing")
    # Mutate main immediately after fork returns, BEFORE mounting the branch.
    with open(os.path.join(work, "after_fork_added.txt"), "wb") as fh:
        fh.write(b"added after fork\n")
    with open(os.path.join(work, "src/main.py"), "wb") as fh:
        fh.write(new_main_py)
    os.unlink(os.path.join(work, "src/lib/utils.py"))

    mp = mount_branch("snap_timing", "./snap_mp")
    actual = snapshot_tree(mp)
    assert_trees_equal(pre_snap, actual, "snap_timing vs main snapshot at fork time")
    if os.path.lexists(os.path.join(mp, "after_fork_added.txt")):
        raise AssertionError("post-fork added file leaked into snap_timing")
    if read_file_bytes(os.path.join(mp, "src/main.py")) != old_main_py:
        raise AssertionError("post-fork modified src/main.py leaked into snap_timing")
    if not os.path.exists(os.path.join(mp, "src/lib/utils.py")):
        raise AssertionError("post-fork deleted src/lib/utils.py missing from snap_timing")
    return "snap_timing excluded all post-fork add/modify/delete mutations made before first mount"


def test_branch_isolation():
    work = wpath("work")
    snap = wpath("snap_mp")
    if not os.path.ismount(snap):
        raise AssertionError("snap_timing is not mounted at ./snap_mp")
    main_before = snapshot_tree(work)

    added_data = b"branch only\n"
    with open(os.path.join(snap, "branch_added.txt"), "wb") as fh:
        fh.write(added_data)
    cfg_path = os.path.join(snap, "config/app.conf")
    new_cfg = read_file_bytes(cfg_path) + b"\n# branch edit\n"
    with open(cfg_path, "wb") as fh:
        fh.write(new_cfg)
    deleted_rel = "docs/user guide.md"
    os.unlink(os.path.join(snap, deleted_rel))

    if read_file_bytes(os.path.join(snap, "branch_added.txt")) != added_data:
        raise AssertionError("branch_added.txt not visible in branch")
    if read_file_bytes(cfg_path) != new_cfg:
        raise AssertionError("modified config/app.conf not visible in branch")
    if os.path.lexists(os.path.join(snap, deleted_rel)):
        raise AssertionError(f"deleted {deleted_rel} still present in branch")

    main_after = snapshot_tree(work)
    assert_trees_equal(main_before, main_after, "main changed by branch mutations")
    return "branch add/modify/delete isolated from main"


def test_original_isolation():
    work = wpath("work")
    snap = wpath("snap_mp")
    if not os.path.ismount(snap):
        raise AssertionError("snap_timing is not mounted at ./snap_mp")
    branch_before = snapshot_tree(snap)

    added_data = b"main added during isolation test\n"
    with open(os.path.join(work, "main_after_branch_added.txt"), "wb") as fh:
        fh.write(added_data)
    main_py_path = os.path.join(work, "src/main.py")
    new_main_py = read_file_bytes(main_py_path) + b"\n# main edit during isolation test\n"
    with open(main_py_path, "wb") as fh:
        fh.write(new_main_py)
    deleted_rel = "config/app.conf"
    os.unlink(os.path.join(work, deleted_rel))

    if read_file_bytes(os.path.join(work, "main_after_branch_added.txt")) != added_data:
        raise AssertionError("main_after_branch_added.txt not visible in main")
    if read_file_bytes(main_py_path) != new_main_py:
        raise AssertionError("modified src/main.py not visible in main")
    if os.path.lexists(os.path.join(work, deleted_rel)):
        raise AssertionError(f"deleted {deleted_rel} still present in main")

    branch_after = snapshot_tree(snap)
    assert_trees_equal(branch_before, branch_after, "branch changed by main mutations")
    return "main add/modify/delete isolated from mounted branch"


def test_branch_lifecycle():
    work = wpath("work")
    unmount_path("./snap_mp")
    parsed, raw = list_branches()
    entry = status_of(parsed, "snap_timing", raw)
    if entry["status"] != "unmounted":
        raise AssertionError(f"unmounted snap_timing should remain listed as unmounted; got {entry!r}\n{raw}")
    main_entry = status_of(parsed, "main", raw)
    if main_entry["status"] != "mounted":
        raise AssertionError(f"main should still be mounted; got {main_entry!r}\n{raw}")

    drop_branch("snap_timing")
    parsed, raw = list_branches()
    if find_branch(parsed, "snap_timing") is not None:
        raise AssertionError(f"snap_timing still listed after drop:\n{raw}")

    latest_main = snapshot_tree(work)
    fork_branch("main", "snap_timing")
    mp = mount_branch("snap_timing", "./snap_mp_new")
    actual = snapshot_tree(mp)
    assert_trees_equal(latest_main, actual, "re-forked snap_timing vs latest main")
    if not os.path.exists(os.path.join(mp, "main_after_branch_added.txt")):
        raise AssertionError("re-forked snap_timing missing latest main added file")
    if os.path.lexists(os.path.join(mp, "config/app.conf")):
        raise AssertionError("re-forked snap_timing has deleted config/app.conf")
    if read_file_bytes(os.path.join(mp, "src/main.py")) != read_file_bytes(os.path.join(work, "src/main.py")):
        raise AssertionError("re-forked snap_timing has stale src/main.py")
    unmount_path("./snap_mp_new")
    return "unmount preserves branch; drop removes it from list; re-fork captures latest main state"


def extended_nested_fork():
    """Bonus check: nested fork + dropping intermediate branch safely."""
    work = wpath("work")
    if not os.path.ismount(work):
        raise AssertionError("main is not mounted at ./work")
    main_before = snapshot_tree(work)

    fork_branch("main", "nested_a")
    mp_a = mount_branch("nested_a", "./nested_a_mp")
    a_data = b"nested_a only payload\n"
    with open(os.path.join(mp_a, "nested_a_only.txt"), "wb") as fh:
        fh.write(a_data)
    overview_path = os.path.join(mp_a, "docs/overview.md")
    a_overview = read_file_bytes(overview_path) + b"\n# nested_a edit\n"
    with open(overview_path, "wb") as fh:
        fh.write(a_overview)
    snapshot_a = snapshot_tree(mp_a)
    unmount_path("./nested_a_mp")

    fork_branch("nested_a", "nested_b")
    parsed, raw = list_branches()
    nested_b_entry = status_of(parsed, "nested_b", raw)
    if nested_b_entry["status"] != "unmounted":
        raise AssertionError(
            f"nested_b should be unmounted immediately after fork; got {nested_b_entry!r}\n{raw}"
        )
    mp_b = mount_branch("nested_b", "./nested_b_mp")
    assert_trees_equal(snapshot_a, snapshot_tree(mp_b), "nested_b vs nested_a snapshot")
    b_data = b"nested_b only payload\n"
    with open(os.path.join(mp_b, "nested_b_only.txt"), "wb") as fh:
        fh.write(b_data)
    snapshot_b = snapshot_tree(mp_b)
    unmount_path("./nested_b_mp")

    # Drop the intermediate branch while its child stays alive.
    drop_branch("nested_a")
    parsed, raw = list_branches()
    if find_branch(parsed, "nested_a") is not None:
        raise AssertionError(f"nested_a still listed after drop:\n{raw}")
    nested_b_entry = status_of(parsed, "nested_b", raw)
    if nested_b_entry["status"] != "unmounted":
        raise AssertionError(
            f"nested_b should remain listed unmounted after dropping nested_a; got {nested_b_entry!r}\n{raw}"
        )

    mp_b2 = mount_branch("nested_b", "./nested_b_after_drop_mp")
    actual_b = snapshot_tree(mp_b2)
    assert_trees_equal(snapshot_b, actual_b, "nested_b after dropping intermediate nested_a")
    if read_file_bytes(os.path.join(mp_b2, "nested_a_only.txt")) != a_data:
        raise AssertionError("nested_b lost nested_a_only.txt after nested_a was dropped")
    if read_file_bytes(os.path.join(mp_b2, "nested_b_only.txt")) != b_data:
        raise AssertionError("nested_b lost nested_b_only.txt after nested_a was dropped")
    if read_file_bytes(os.path.join(mp_b2, "docs/overview.md")) != a_overview:
        raise AssertionError("nested_b lost its inherited docs/overview.md edit after nested_a was dropped")
    assert_trees_equal(main_before, snapshot_tree(work), "main changed by nested fork/drop")
    unmount_path("./nested_b_after_drop_mp")
    drop_branch("nested_b")
    return (
        "nested fork main -> nested_a -> nested_b; dropping intermediate nested_a "
        "left nested_b and main intact"
    )


# ---------------------------------------------------------------------------
# Performance metrics
# ---------------------------------------------------------------------------

def measure_storage():
    result = {
        "available": False,
        "mode": STORAGE_MODE,
        "database": DATABASE if STORAGE_MODE == "cow" else None,
        "physical_metric": "information_schema.TABLES SUM(DATA_LENGTH + INDEX_LENGTH)",
        "logical_metric": (
            "SUM(OCTET_LENGTH(data)) from ofs_chunks"
            if STORAGE_MODE == "cow"
            else "SUM(OCTET_LENGTH(data)) from file_chunks"
        ),
        "before_bytes": None,
        "after_fork_bytes": None,
        "after_mutations_bytes": None,
        "fork_increase_bytes": None,
        "mutation_increase_bytes": None,
        "sum_increases_bytes": None,
        "total_increase_bytes": None,
        "logical_available": False,
        "before_logical_bytes": None,
        "after_fork_logical_bytes": None,
        "after_mutations_logical_bytes": None,
        "fork_logical_increase_bytes": None,
        "mutation_logical_increase_bytes": None,
        "sum_logical_increases_bytes": None,
        "total_logical_increase_bytes": None,
        "error": None,
    }
    branch = "storage_bench"
    created = False
    mounted = False
    try:
        snap0 = storage_snapshot("before_fork")
        s0 = snap0["physical"]
        if not s0["available"]:
            result["error"] = s0["error"]
            result["analyze"] = [snap0["analyze"]]
            return result
        s0_bytes = s0["total_bytes"]
        l0 = snap0["logical"]
        s0_logical = l0["total_bytes"] if l0["available"] else None

        register_cleanup("B", branch)
        run_cli(["fork", "main", branch], timeout=CMD_TIMEOUT)
        created = True
        snap1 = storage_snapshot("after_fork")
        s1 = snap1["physical"]
        if not s1["available"]:
            raise RuntimeError(f"storage query after fork failed: {s1['error']}")
        s1_bytes = s1["total_bytes"]
        l1 = snap1["logical"]
        s1_logical = l1["total_bytes"] if l1["available"] else None

        mp = mount_branch(branch, "./storage_mp")
        mounted = True
        os.makedirs(os.path.join(mp, "storage"), exist_ok=True)
        with open(os.path.join(mp, "storage/new_payload.bin"), "wb") as fh:
            fh.write(make_binary(512 * 1024, 901))
        medium_path = os.path.join(mp, "data/medium.bin")
        if not os.path.exists(medium_path):
            raise AssertionError("data/medium.bin missing in storage_bench branch")
        with open(medium_path, "wb") as fh:
            fh.write(make_binary(128 * 1024, 902))
        deleted_path = os.path.join(mp, "docs/user guide.md")
        if not os.path.exists(deleted_path):
            raise AssertionError("docs/user guide.md missing in storage_bench branch")
        os.unlink(deleted_path)
        unmount_path("./storage_mp")
        mounted = False

        snap2 = storage_snapshot("after_mutations")
        s2 = snap2["physical"]
        if not s2["available"]:
            raise RuntimeError(f"storage query after mutations failed: {s2['error']}")
        s2_bytes = s2["total_bytes"]
        l2 = snap2["logical"]
        s2_logical = l2["total_bytes"] if l2["available"] else None
        fork_delta = s1_bytes - s0_bytes
        mutation_delta = s2_bytes - s1_bytes
        total_delta = s2_bytes - s0_bytes
        logical_ok = all(
            value is not None for value in (s0_logical, s1_logical, s2_logical)
        )
        if logical_ok:
            fork_logical_delta = s1_logical - s0_logical
            mutation_logical_delta = s2_logical - s1_logical
            total_logical_delta = s2_logical - s0_logical
            sum_logical_increases = max(0, fork_logical_delta) + max(
                0, mutation_logical_delta
            )
        else:
            fork_logical_delta = None
            mutation_logical_delta = None
            total_logical_delta = None
            sum_logical_increases = None
        logical_errors = [
            item["error"]
            for item in (l0, l1, l2)
            if not item.get("available") and item.get("error")
        ]
        result.update({
            "available": True,
            "before_bytes": s0_bytes,
            "after_fork_bytes": s1_bytes,
            "after_mutations_bytes": s2_bytes,
            "fork_increase_bytes": fork_delta,
            "mutation_increase_bytes": mutation_delta,
            "sum_increases_bytes": max(0, fork_delta) + max(0, mutation_delta),
            "total_increase_bytes": total_delta,
            "before_per_db": s0.get("per_db", {}),
            "after_fork_per_db": s1.get("per_db", {}),
            "after_mutations_per_db": s2.get("per_db", {}),
            "before_per_table": s0.get("per_table", {}),
            "after_fork_per_table": s1.get("per_table", {}),
            "after_mutations_per_table": s2.get("per_table", {}),
            "table_count_before": s0.get("table_count"),
            "query": s0.get("query"),
            "logical_available": logical_ok,
            "logical_table": l0.get("table"),
            "before_logical_bytes": s0_logical,
            "after_fork_logical_bytes": s1_logical,
            "after_mutations_logical_bytes": s2_logical,
            "fork_logical_increase_bytes": fork_logical_delta,
            "mutation_logical_increase_bytes": mutation_logical_delta,
            "sum_logical_increases_bytes": sum_logical_increases,
            "total_logical_increase_bytes": total_logical_delta,
            "before_logical_per_db": l0.get("per_db", {}),
            "after_fork_logical_per_db": l1.get("per_db", {}),
            "after_mutations_logical_per_db": l2.get("per_db", {}),
            "logical_error": "; ".join(logical_errors) if logical_errors else None,
            "analyze": [snap0["analyze"], snap1["analyze"], snap2["analyze"]],
        })
    except Exception as exc:
        result["available"] = False
        result["error"] = str(exc)
    finally:
        if mounted:
            try:
                unmount_path("./storage_mp")
            except Exception:
                pass
        if created:
            try:
                run_cli(["drop", branch], timeout=CMD_TIMEOUT)
            except Exception as exc:
                result["drop_warning"] = str(exc)
    return result


def measure_time_to_branch():
    result = {
        "designated_file": BENCH_FILE,
        "trials": [],
        "median_ms": None,
        "valid": False,
        "error": None,
    }
    expected = manifest_initial.get(BENCH_FILE)
    if expected is None or expected.get("type") != "file":
        result["error"] = f"designated file {BENCH_FILE!r} is not a regular file in the manifest"
        return result
    if not os.path.ismount(wpath("work")):
        result["error"] = "main is not mounted at ./work"
        return result

    for i in (1, 2, 3):
        branch = f"bench_{i}"
        rel_mp = f"./bench_mp_{i}"
        abs_mp = wpath(f"bench_mp_{i}")
        trial = {"branch": branch, "passed": False, "ms": None, "error": None}
        os.makedirs(abs_mp, exist_ok=True)
        register_cleanup("M", abs_mp)
        register_cleanup("B", branch)
        try:
            t0 = time.perf_counter()
            run_cli(["fork", "main", branch], timeout=CMD_TIMEOUT)
            run_cli(["mount", branch, rel_mp], timeout=CMD_TIMEOUT)
            wait_until(
                lambda: os.path.ismount(abs_mp),
                MOUNT_WAIT,
                f"mount {branch!r} did not become ready within {MOUNT_WAIT:g}s",
            )
            path = os.path.join(abs_mp, BENCH_FILE)
            actual_hash = sha256_file(path)
            if actual_hash != expected["sha256"]:
                raise AssertionError(
                    f"designated file {BENCH_FILE!r} hash mismatch: "
                    f"expected {expected['sha256']}, actual {actual_hash}"
                )
            t1 = time.perf_counter()
            trial["ms"] = (t1 - t0) * 1000.0
            trial["passed"] = True
        except Exception as exc:
            trial["error"] = str(exc)

        # Unmounting and cleanup happen outside the timed region.
        try:
            if os.path.ismount(abs_mp):
                unmount_path(rel_mp)
            elif trial["passed"]:
                raise AssertionError("mountpoint disappeared immediately after successful read")
        except Exception as exc:
            if trial["passed"]:
                trial["passed"] = False
                trial["error"] = f"unmount failed: {exc}"
            else:
                trial["unmount_error"] = str(exc)
        try:
            run_cli(["drop", branch], timeout=CMD_TIMEOUT)
        except Exception as exc:
            trial["drop_warning"] = str(exc)
        result["trials"].append(trial)

    all_ok = len(result["trials"]) == 3 and all(
        t["passed"] and t["ms"] is not None for t in result["trials"]
    )
    result["valid"] = all_ok
    if all_ok:
        result["median_ms"] = statistics.median([t["ms"] for t in result["trials"]])
    else:
        errors = [t["error"] for t in result["trials"] if t.get("error")]
        if errors:
            result["error"] = errors[0]
    return result


def measure_performance():
    storage = measure_storage()
    time_to_branch = measure_time_to_branch()
    init = {
        "import_ms": import_ms,
        "valid": bool(test1_passed and import_ms is not None),
        "reason": (
            "import succeeded and test 1 validation passed"
            if test1_passed
            else "import timing counts only after moving ./input away and validation passes (test 1 failed)"
        ),
    }
    return {
        "time_to_usable_branch": time_to_branch,
        "initialization_time": init,
        "additional_storage": storage,
    }


# ---------------------------------------------------------------------------
# Reporting / main
# ---------------------------------------------------------------------------

def fmt_ms(value):
    return "N/A" if value is None else f"{value:.2f} ms"


def fmt_bytes(value):
    if value is None:
        return "N/A"
    sign = "-" if value < 0 else ""
    absval = abs(value)
    if absval >= 1024 * 1024:
        human = f"{absval / (1024 * 1024):.3f} MiB"
    elif absval >= 1024:
        human = f"{absval / 1024:.2f} KiB"
    else:
        human = f"{absval} B"
    return f"{sign}{absval} B ({sign}{human})"


def print_performance(perf):
    print("\n" + "=" * 74)
    print("Performance Ranking Metrics")
    print("=" * 74)

    tb = perf["time_to_usable_branch"]
    print(f"1. Time to a usable branch (designated file: {tb['designated_file']})")
    for trial in tb["trials"]:
        status = "PASS" if trial["passed"] else "FAIL"
        print(f"   - {trial['branch']}: {fmt_ms(trial['ms'])}  [{status}]")
        if trial.get("error"):
            print(f"     error: {trial['error']}")
    if tb["valid"]:
        print(f"   median (all 3 trials passed): {fmt_ms(tb['median_ms'])}")
    else:
        print("   median: N/A (all three trials must pass)")
        if tb.get("error"):
            print(f"   error: {tb['error']}")

    init = perf["initialization_time"]
    print("2. Initialization time")
    print(f"   import ./input main: {fmt_ms(init['import_ms'])}  "
          f"[{'VALID' if init['valid'] else 'INVALID'}]")
    if not init["valid"]:
        print(f"   reason: {init['reason']}")

    st = perf["additional_storage"]
    mode = st.get("mode", STORAGE_MODE)
    print(
        f"3. Additional storage ({mode} mode; physical table+index bytes + "
        "logical payload bytes)"
    )
    if st.get("available"):
        print("   physical (information_schema.TABLES, DATA_LENGTH + INDEX_LENGTH):")
        print(f"     before fork:        {fmt_bytes(st['before_bytes'])}")
        print(f"     after fork:         {fmt_bytes(st['after_fork_bytes'])}  "
              f"(increase: {fmt_bytes(st['fork_increase_bytes'])})")
        print(f"     after mutations:    {fmt_bytes(st['after_mutations_bytes'])}  "
              f"(increase: {fmt_bytes(st['mutation_increase_bytes'])})")
        print(f"     sum of increases:   {fmt_bytes(st['sum_increases_bytes'])}")
        print(f"     total delta:        {fmt_bytes(st['total_increase_bytes'])}")
        if st.get("logical_available"):
            label = st.get("logical_table") or (
                "ofs_chunks" if mode == "cow" else "file_chunks"
            )
            print(f"   logical payload (SUM(OCTET_LENGTH(data)) from {label}):")
            print(f"     before fork:        {fmt_bytes(st['before_logical_bytes'])}")
            print(f"     after fork:         {fmt_bytes(st['after_fork_logical_bytes'])}  "
                  f"(increase: {fmt_bytes(st['fork_logical_increase_bytes'])})")
            print(f"     after mutations:    {fmt_bytes(st['after_mutations_logical_bytes'])}  "
                  f"(increase: {fmt_bytes(st['mutation_logical_increase_bytes'])})")
            print(f"     sum of increases:   {fmt_bytes(st['sum_logical_increases_bytes'])}")
            print(f"     total delta:        {fmt_bytes(st['total_logical_increase_bytes'])}")
        else:
            print(
                "   logical payload: N/A "
                f"({st.get('logical_error') or 'query unavailable'})"
            )
        analyze_items = st.get("analyze") or []
        analyze_warnings = []
        analyze_ok = False
        for item in analyze_items:
            if isinstance(item, dict):
                analyze_warnings.extend(item.get("warnings") or [])
                if item.get("ok"):
                    analyze_ok = True
        if analyze_warnings:
            print(
                "   ANALYZE TABLE: best-effort warnings "
                f"({len(analyze_warnings)}; first: {analyze_warnings[0][:180]})"
            )
        elif analyze_ok:
            print(
                "   ANALYZE TABLE: refreshed before before-fork / after-fork / "
                "after-mutations snapshots"
            )
        elif analyze_items:
            print("   ANALYZE TABLE: best-effort (no tables analyzed / unavailable)")
    else:
        print(f"   N/A ({st.get('error') or 'storage query unavailable'})")


def print_report_summary(report):
    print("\n" + "=" * 74)
    print("Functional Test Summary")
    print("=" * 74)
    for test in report["functional"]["tests"]:
        status = "PASS" if test["passed"] else "FAIL"
        print(f"  {test['id']:2d}. {test['name']:<28} {status}  {test['score']:2d}/10")
        if test.get("error"):
            first_lines = test["error"].splitlines()
            for line in first_lines[:6]:
                print(f"      {line}")
            if len(first_lines) > 6:
                print("      ...")
    print("-" * 74)
    print(f"Functional score: {report['functional']['score']}/{report['functional']['max_score']}")
    perf = report["performance"]
    tb = perf["time_to_usable_branch"]
    init = perf["initialization_time"]
    st = perf["additional_storage"]
    print("Performance summary:")
    print(f"  storage_mode = {report.get('environment', {}).get('storage_mode', STORAGE_MODE)}")
    print(f"  time_to_usable_branch_median_ms = {tb['median_ms']} (valid={tb['valid']})")
    print(f"  initialization_time_ms = {init['import_ms']} (valid={init['valid']})")
    if st.get("available"):
        print(
            "  additional_storage: "
            f"before={st['before_bytes']} B, after_fork={st['after_fork_bytes']} B, "
            f"after_mutations={st['after_mutations_bytes']} B, "
            f"fork_increase={st['fork_increase_bytes']} B, "
            f"mutation_increase={st['mutation_increase_bytes']} B, "
            f"sum_increases={st['sum_increases_bytes']} B"
        )
        if st.get("logical_available"):
            print(
                "  additional_storage_logical: "
                f"before={st['before_logical_bytes']} B, "
                f"after_fork={st['after_fork_logical_bytes']} B, "
                f"after_mutations={st['after_mutations_logical_bytes']} B, "
                f"fork_increase={st['fork_logical_increase_bytes']} B, "
                f"mutation_increase={st['mutation_logical_increase_bytes']} B, "
                f"sum_increases={st['sum_logical_increases_bytes']} B"
            )
        else:
            print(
                "  additional_storage_logical = N/A "
                f"({st.get('logical_error') or 'logical payload query unavailable'})"
            )
    else:
        print(f"  additional_storage = N/A ({st.get('error')})")
    extended = report.get("extended") or {}
    for check in extended.get("checks") or []:
        status = "PASS" if check.get("passed") else "FAIL"
        print(f"  extended_bonus (not scored): {check.get('name')} = {status}")
        if not check.get("passed") and check.get("error"):
            print(f"    error: {check['error']}")


def main():
    global manifest, manifest_initial
    print("=" * 74)
    print("OceanFS Verification Suite")
    print("=" * 74)
    print(f"server:       {HOST}:{PORT} (user={USER})")
    server_version = None
    try:
        rows = run_sql("SELECT VERSION()")
        if rows and rows[0]:
            server_version = str(rows[0][0])
    except Exception:
        server_version = None
    if server_version:
        print(f"server ver:   {server_version}")
    print(f"storage mode: {STORAGE_MODE}")
    if STORAGE_MODE == "cow":
        ownership = "owned by this run" if DB_OWNED else "caller-provided, not dropped"
        print(f"database:     {DATABASE} ({ownership})")
    print(f"db_prefix:    {PREFIX}")
    print(f"state_dir:    {STATE_DIR}")
    print(f"workspace:    {WORKSPACE}")
    print(f"cli:          {CLI_PATH}")
    print(f"bench file:   {BENCH_FILE}")

    input_dir = wpath("input")
    print("\n[setup] generating deterministic synthetic project at ./input ...")
    build_project(input_dir)
    manifest = build_manifest(input_dir)
    manifest_initial = manifest_map(manifest)
    manifest_path = wpath("manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    large_count = sum(1 for e in manifest if e["type"] == "file" and e["size"] > 2 * 1024 * 1024)
    empty_count = sum(1 for e in manifest if e["type"] == "file" and e["size"] == 0)
    print(
        f"[setup] generated {len(manifest)} manifest entries "
        f"({large_count} files > 2 MiB, {empty_count} zero-byte files, "
        f"{sum(1 for e in manifest if e['type'] == 'symlink')} symlinks, "
        f"{sum(1 for e in manifest if e['type'] == 'dir')} directories)"
    )

    tests = [
        (1, "Import integrity", test_import_integrity),
        (2, "Persistence", test_persistence),
        (3, "Binary overwrite", test_binary_overwrite),
        (4, "Empty files", test_empty_files),
        (5, "Initial fork state", test_initial_fork_state),
        (6, "Changes before the fork", test_changes_before_fork),
        (7, "Snapshot timing", test_snapshot_timing),
        (8, "Branch isolation", test_branch_isolation),
        (9, "Original project isolation", test_original_isolation),
        (10, "Branch lifecycle", test_branch_lifecycle),
    ]

    report = {
        "functional": {"tests": [], "score": 0, "max_score": 100},
        "performance": None,
        "environment": {
            "host": HOST,
            "port": PORT,
            "user": USER,
            "server_version": server_version,
            "storage_mode": STORAGE_MODE,
            "database": DATABASE if STORAGE_MODE == "cow" else None,
            "database_owned": DB_OWNED if STORAGE_MODE == "cow" else None,
            "db_prefix": PREFIX,
            "bench_file": BENCH_FILE,
            "workspace": WORKSPACE,
        },
        "extended": {"bonus": True, "checks": []},
        "manifest_path": manifest_path,
        "manifest": manifest,
    }

    for test_id, test_name, test_func in tests:
        t0 = time.perf_counter()
        passed = False
        error = None
        detail = ""
        try:
            detail = test_func() or ""
            passed = True
        except Exception as exc:
            error = str(exc) or repr(exc)
            if VERBOSE:
                traceback.print_exc()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        score = 10 if passed else 0
        report["functional"]["tests"].append({
            "id": test_id,
            "name": test_name,
            "passed": passed,
            "score": score,
            "detail": detail,
            "error": error,
            "elapsed_ms": round(elapsed_ms, 2),
        })
        status = "PASS" if passed else "FAIL"
        suffix = f" - {detail}" if passed and detail else ""
        print(f"\n[{test_id:2d}/10] {test_name} ... {status} (+{score}){suffix}")
        if not passed:
            print(f"  ERROR: {error}")
        sys.stdout.flush()

        if test_id == 1:
            print("\n[perf] measuring all 3 performance ranking metrics ...")
            sys.stdout.flush()
            try:
                report["performance"] = measure_performance()
            except Exception as exc:
                if VERBOSE:
                    traceback.print_exc()
                report["performance"] = {
                    "time_to_usable_branch": {
                        "designated_file": BENCH_FILE, "trials": [],
                        "median_ms": None, "valid": False, "error": str(exc),
                    },
                    "initialization_time": {
                        "import_ms": import_ms, "valid": False, "reason": str(exc),
                    },
                    "additional_storage": {"available": False, "error": str(exc)},
                }

    score = sum(t["score"] for t in report["functional"]["tests"])
    report["functional"]["score"] = score
    if report["performance"] is None:
        report["performance"] = measure_performance()

    print("\n" + "=" * 74)
    print("Extended Bonus Check (not part of the official 100/100 scorecard)")
    print("=" * 74)
    t0 = time.perf_counter()
    extended_passed = False
    extended_detail = ""
    extended_error = None
    try:
        extended_detail = extended_nested_fork() or ""
        extended_passed = True
    except Exception as exc:
        extended_error = str(exc) or repr(exc)
        if VERBOSE:
            traceback.print_exc()
    extended_elapsed_ms = (time.perf_counter() - t0) * 1000.0
    report["extended"] = {
        "bonus": True,
        "description": (
            "Nested fork main -> nested_a -> nested_b; drop intermediate "
            "nested_a while nested_b remains intact"
        ),
        "checks": [
            {
                "name": "Nested fork + intermediate drop",
                "passed": extended_passed,
                "detail": extended_detail,
                "error": extended_error,
                "elapsed_ms": round(extended_elapsed_ms, 2),
            }
        ],
    }
    print(
        "[extended/bonus] Nested fork + intermediate drop ... "
        f"{'PASS' if extended_passed else 'FAIL'}"
    )
    if extended_passed and extended_detail:
        print(f"  {extended_detail}")
    if not extended_passed:
        print(f"  ERROR: {extended_error}")
    sys.stdout.flush()

    print_performance(report["performance"])
    print_report_summary(report)

    report_path = os.environ.get("OCEANFS_VERIFY_REPORT")
    if report_path:
        report_path = os.path.abspath(report_path)
        parent = os.path.dirname(report_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
        print(f"\n[report] wrote JSON report to {report_path}")

    perf_ok = bool(report["performance"]["time_to_usable_branch"]["valid"])
    extended_checks = (report.get("extended") or {}).get("checks") or []
    extended_ok = bool(extended_checks and extended_checks[0].get("passed"))
    print(
        f"\nRESULT: functional={score}/100, "
        f"storage_mode={STORAGE_MODE}, "
        f"time_to_usable_branch_valid={perf_ok}, "
        f"initialization_valid={report['performance']['initialization_time']['valid']}, "
        f"storage_available={report['performance']['additional_storage'].get('available')}, "
        f"extended_bonus={extended_ok}"
    )
    return 0 if (score == 100 and perf_ok) else 1


if __name__ == "__main__":
    if HELPER_ARGS:
        if HELPER_ARGS[0] == "--create-db" and len(HELPER_ARGS) >= 2:
            sys.exit(helper_create_db(HELPER_ARGS[1]))
        if HELPER_ARGS[0] == "--cleanup-db":
            args = (HELPER_ARGS[1:] + ["", "", "", ""])[:4]
            sys.exit(helper_cleanup_db(args[0], args[1], args[2], args[3]))
    sys.exit(main())
PY

if [[ "$STORAGE_MODE" == "cow" ]]; then
  if [[ -n "${OCEANFS_DATABASE:-}" ]]; then
    export OCEANFS_DATABASE
    export OCEANFS_VERIFY_DATABASE="$OCEANFS_DATABASE"
    export OCEANFS_VERIFY_DB_OWNED=0
    echo "[verify] storage mode: cow; using caller-provided OCEANFS_DATABASE=$OCEANFS_DATABASE (no CREATE/DROP DATABASE)" >&2
  else
    DB_NAME="${PREFIX}_cow"
    if ! timeout_cmd 60 python3 "$PY_SCRIPT" --create-db "$DB_NAME"; then
      echo "[verify] failed to create isolated cow database '$DB_NAME' (need CREATE DATABASE privilege or pass pre-created OCEANFS_DATABASE)" >&2
      exit 1
    fi
    export OCEANFS_DATABASE="$DB_NAME"
    export OCEANFS_VERIFY_DATABASE="$DB_NAME"
    export OCEANFS_VERIFY_DB_OWNED=1
    echo "[verify] storage mode: cow; created isolated database $DB_NAME" >&2
  fi
else
  export OCEANFS_VERIFY_DATABASE=""
  export OCEANFS_VERIFY_DB_OWNED=0
  unset OCEANFS_DATABASE
  echo "[verify] storage mode: fork-db (one database per branch under prefix $PREFIX)" >&2
fi

python3 "$PY_SCRIPT"
