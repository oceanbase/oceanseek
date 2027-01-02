#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Linux 上的单机 OceanSeek 分支挂载工具。"""

import argparse
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager

import pymysql

from store import Store, settings


def branch(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}", value):
        raise argparse.ArgumentTypeError("Invalid branch name")
    return value


def prefix():
    cfg = settings()
    scope = json.dumps([cfg[key] for key in ("host", "port", "database")])
    return "oceanfs-" + hashlib.sha256(scope.encode()).hexdigest()[:20] + "-"


def mounted():
    result = {}
    marker = prefix()
    with open("/proc/self/mountinfo", encoding="utf-8", errors="surrogateescape") as rows:
        for row in rows:
            left, right = row.rstrip().split(" - ", 1)
            kind, source = right.split()[:2]
            if kind.startswith("fuse") and source.startswith(marker):
                point = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), left.split()[4])
                result[source[len(marker):]] = point
    return result


@contextmanager
def exclusive(name=None, *, path=None):
    # 同一用户、同一数据库内每个分支只能有一个写挂载。
    directory = Path(tempfile.gettempdir()) / f"oceanfs-{os.getuid()}"
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    if directory.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("Unsafe lock directory")
    key = prefix() + name if name else "path-" + hashlib.sha256(os.fsencode(path)).hexdigest()
    with (directory / key).open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if name and name in mounted():
            raise OSError(errno.EBUSY, "Branch is mounted")
        yield


def serve(name, point):
    from fuse import FUSE
    from filesystem import OceanFS

    with exclusive(name), exclusive(path=point):
        if os.path.ismount(point) or any(point.iterdir()):
            raise OSError(errno.EBUSY, "Expected an empty mountpoint")
        fs = OceanFS(Store(), name)
        FUSE(fs, str(point), foreground=True, nothreads=True, fsname=prefix() + name,
             default_permissions=True, direct_io=True, attr_timeout=0, entry_timeout=0,
             negative_timeout=0)


def mount(name, point):
    point.mkdir(parents=True, exist_ok=True)
    if os.path.ismount(point) or any(point.iterdir()) or name in mounted():
        raise OSError(errno.EBUSY, "Mountpoint or branch is in use")
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen([sys.executable, __file__, "_serve", name, point],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=log, start_new_session=True)
        for _ in range(500):
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read(2048).decode(errors="replace") or "Mount failed")
            if mounted().get(name) == str(point) and os.path.ismount(point):
                return
            time.sleep(0.02)
        proc.terminate()
        proc.wait(timeout=5)
        raise TimeoutError("Timed out waiting for FUSE")


def unmount(point):
    name = next((n for n, p in mounted().items() if p == str(point)), None)
    if name is None:
        raise ValueError("Not an OceanFS mount for this database")
    subprocess.run(["fusermount", "-u", "--", str(point)], check=True)
    for _ in range(250):
        try:
            with exclusive(name):
                return
        except BlockingIOError:
            time.sleep(0.02)
    raise TimeoutError("Mount process has not exited")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("import")
    load.add_argument("path", type=Path)
    load.add_argument("name", type=branch)
    for command in ("mount", "_serve"):
        cmd = commands.add_parser(command)
        cmd.add_argument("name", type=branch)
        cmd.add_argument("path", type=Path)
    fork = commands.add_parser("fork")
    fork.add_argument("source", type=branch)
    fork.add_argument("name", type=branch)
    commands.add_parser("unmount").add_argument("path", type=Path)
    commands.add_parser("drop").add_argument("name", type=branch)
    commands.add_parser("list")
    commands.add_parser("stats")
    args = parser.parse_args()
    if args.command == "mount":
        return mount(args.name, args.path.resolve())
    if args.command == "_serve":
        return serve(args.name, args.path.resolve())
    if args.command == "unmount":
        return unmount(args.path.resolve())
    store = Store()
    if args.command == "import":
        store.initialize()
        store.import_tree(args.path, args.name)
    elif args.command == "fork":
        store.fork(args.source, args.name)
    elif args.command == "drop":
        with exclusive(args.name):
            store.drop(args.name)
    elif args.command == "list":
        points = mounted()
        print(json.dumps([dict(name=n, mountpoint=points.get(n)) for n in store.names()]))
    elif args.command == "stats":
        print(json.dumps(store.stats()))


if __name__ == "__main__":
    try:
        main()
    except pymysql.err.IntegrityError:
        sys.exit("Branch already exists")
    except pymysql.MySQLError as exc:
        sys.exit(f"Database operation failed (code {exc.args[0] if exc.args else 'unknown'})")
    except KeyError as exc:
        sys.exit(f"Missing configuration or metadata field: {exc}")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
