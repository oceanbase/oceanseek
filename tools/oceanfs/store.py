# SPDX-License-Identifier: Apache-2.0
"""不可变文件块与目录对象。只有分支表中的根指针可修改。"""

import errno
import hashlib
import json
import os
import stat
import time
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path

import pymysql

BLOCK = 256 * 1024


def settings():
    values = {k: os.environ["OCEANSEEK_" + k.upper()]
              for k in ("host", "port", "user", "password", "database")}
    values["port"] = int(values["port"])
    return values


def make_node(mode, **extra):
    return dict(mode=mode, ns=time.time_ns(), size=0, **extra)


def encode(node):
    return json.dumps(node, sort_keys=True, separators=(",", ":")).encode("ascii")


class Store:
    def __init__(self):
        self.db = pymysql.connect(**settings(), charset="utf8mb4", autocommit=True,
                                  connect_timeout=5, binary_prefix=True)
        self.pending = {}
        self.size = 0

    def initialize(self):
        with self.db.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS ofs_objects (
                digest BINARY(32) PRIMARY KEY, payload LONGBLOB NOT NULL)""")
            cur.execute("""CREATE TABLE IF NOT EXISTS ofs_branches (
                name VARBINARY(96) PRIMARY KEY, root_id BINARY(32) NOT NULL)""")

    def put(self, data):
        key = hashlib.sha256(data).digest()
        if key not in self.pending:
            self.pending[key] = data
            self.size += len(data)
        if self.size >= 2 * 1024 * 1024 or len(self.pending) >= 512:
            self.flush()
        return key.hex()

    def flush(self):
        if self.pending:
            with self.db.cursor() as cur:
                cur.executemany(
                    "INSERT INTO ofs_objects(digest,payload) VALUES (%s,%s) "
                    "ON DUPLICATE KEY UPDATE digest=VALUES(digest)",
                    list(self.pending.items()))
            self.pending.clear()
            self.size = 0

    @lru_cache(maxsize=256)
    def _fetch(self, key):
        with self.db.cursor() as cur:
            cur.execute("SELECT payload FROM ofs_objects WHERE digest=%s", (key,))
            row = cur.fetchone()
        if not row or hashlib.sha256(row[0]).digest() != key:
            raise OSError(errno.EIO, "Missing or corrupt object")
        return row[0]

    def get(self, ref):
        key = bytes.fromhex(ref)
        if key in self.pending:
            return self.pending[key]
        return self._fetch(key)

    def node(self, ref):
        return json.loads(self.get(ref))

    def root(self, name, lock=False):
        with self.db.cursor() as cur:
            cur.execute("SELECT root_id FROM ofs_branches WHERE name=%s" +
                        (" FOR UPDATE" if lock else ""), (name,))
            row = cur.fetchone()
            if not row:
                raise FileNotFoundError(errno.ENOENT, "Unknown branch")
            return row[0].hex()

    @contextmanager
    def edit(self, name):
        self.db.begin()
        try:
            root = self.node(self.root(name, lock=True))
            yield root
            key = bytes.fromhex(self.put(encode(root)))
            self.flush()
            with self.db.cursor() as cur:
                cur.execute("UPDATE ofs_branches SET root_id=%s WHERE name=%s", (key, name))
            self.db.commit()
        except BaseException:
            self.pending.clear()
            self.size = 0
            self._fetch.cache_clear()
            self.db.rollback()
            raise

    def import_tree(self, source, name):
        def visit(path):
            meta = path.lstat()
            mode = meta.st_mode
            obj = make_node(stat.S_IFMT(mode) | (mode & 0o777))
            obj["ns"] = meta.st_mtime_ns
            # 项目源可以是只读的，导入后的副本和所有分支均由挂载用户写入。
            if stat.S_ISDIR(mode):
                obj["mode"] |= 0o700
                obj["entries"] = {p.name: visit(p) for p in path.iterdir()}
            elif stat.S_ISREG(mode):
                obj["mode"] |= 0o600
                with path.open("rb") as stream:
                    obj["blocks"] = [self.put(data) for data in iter(lambda: stream.read(BLOCK), b"")]
                obj["size"] = meta.st_size
                if (meta.st_size, meta.st_mtime_ns) != (path.stat().st_size, path.stat().st_mtime_ns):
                    raise OSError(errno.EBUSY, "File changed during import")
            elif stat.S_ISLNK(mode):
                obj["target"] = os.readlink(path)
                obj["size"] = meta.st_size
            else:
                raise OSError(errno.ENOTSUP, "Unsupported input type")
            return self.put(encode(obj))

        source = Path(source)
        if not source.is_dir() or source.is_symlink():
            raise NotADirectoryError(errno.ENOTDIR, "Expected an input directory")
        with self.db.cursor() as cur:
            if cur.execute("SELECT 1 FROM ofs_branches WHERE name=%s", (name,)):
                raise FileExistsError(errno.EEXIST, "Branch already exists")
        key = bytes.fromhex(visit(source))
        self.flush()
        with self.db.cursor() as cur:
            cur.execute("INSERT INTO ofs_branches(name,root_id) VALUES (%s,%s)", (name, key))

    def fork(self, source, dest):
        # 一条语句确定快照。无需读取目录或复制任何文件对象。
        with self.db.cursor() as cur:
            if not cur.execute("INSERT INTO ofs_branches(name,root_id) "
                               "SELECT %s,root_id FROM ofs_branches WHERE name=%s", (dest, source)):
                raise FileNotFoundError(errno.ENOENT, "Unknown source branch")

    def drop(self, name):
        with self.db.cursor() as cur:
            if not cur.execute("DELETE FROM ofs_branches WHERE name=%s", (name,)):
                raise FileNotFoundError(errno.ENOENT, "Unknown branch")

    def names(self):
        with self.db.cursor() as cur:
            try:
                cur.execute("SELECT name FROM ofs_branches ORDER BY name")
            except pymysql.err.ProgrammingError as exc:
                if exc.args[0] == 1146:
                    return []
                raise
            return [row[0].decode() for row in cur]

    def stats(self):
        with self.db.cursor() as cur:
            cur.execute("SELECT COUNT(*),COALESCE(SUM(OCTET_LENGTH(payload)),0) FROM ofs_objects")
            count, size = cur.fetchone()
            return dict(objects=count, bytes=int(size), branches=len(self.names()))
