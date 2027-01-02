# SPDX-License-Identifier: Apache-2.0
"""目录按路径写时复制，文件按块更新。"""

import errno
import itertools
import os
import stat
import time
from contextlib import contextmanager

from fuse import FuseOSError, Operations

from store import BLOCK, encode, make_node


class OceanFS(Operations):
    def __init__(self, store, name):
        self.store = store
        self.name = name
        self.handles = {}
        self.ids = itertools.count(1)
        self.root = store.node(store.root(name))

    @staticmethod
    def entries(node):
        if not stat.S_ISDIR(node["mode"]):
            raise FuseOSError(errno.ENOTDIR)
        return node["entries"]

    def lookup(self, root, path):
        node = root
        for part in path.strip("/").split("/") if path != "/" else ():
            key = self.entries(node).get(part)
            if key is None:
                raise FuseOSError(errno.ENOENT)
            node = self.store.node(key)
        return node

    @contextmanager
    def change(self):
        with self.store.edit(self.name) as root:
            yield root
        self.root = root

    def replace(self, root, path, data, *, timestamp=True):
        # 只新建从被修改节点到根的路径，兄弟节点仍引用旧对象。
        current = root
        chain = []
        parts = path.strip("/").split("/")
        for part in parts[:-1]:
            chain.append((current, part))
            current = self.lookup(current, "/" + part)
        children = self.entries(current)
        if data is None:
            del children[parts[-1]]
        else:
            children[parts[-1]] = self.store.put(encode(data))
        if timestamp:
            current["ns"] = time.time_ns()
        for parent, name in reversed(chain):
            parent["entries"][name] = self.store.put(encode(current))
            current = parent

    def getattr(self, path, fh=None):
        node = self.file(path, fh)
        seconds = node["ns"] / 1e9
        return dict(st_mode=node["mode"], st_nlink=2 if "entries" in node else 1,
                    st_uid=os.getuid(), st_gid=os.getgid(), st_size=node["size"],
                    st_mtime=seconds, st_atime=seconds, st_ctime=seconds)

    def readdir(self, path, fh):
        return [".", "..", *sorted(self.entries(self.lookup(self.root, path)))]

    def add(self, path, node):
        parent, name = os.path.split(path)
        with self.change() as root:
            if name in self.entries(self.lookup(root, parent)):
                raise FuseOSError(errno.EEXIST)
            self.replace(root, path, node)
        return 0

    def mkdir(self, path, mode):
        return self.add(path, make_node(stat.S_IFDIR | (mode & 0o777), entries={}))

    def create(self, path, mode, fi=None):
        self.add(path, make_node(stat.S_IFREG | (mode & 0o777), blocks=[]))
        return self.open(path, 0)

    def symlink(self, target, source):
        node = make_node(stat.S_IFLNK | 0o777, target=source)
        node["size"] = len(os.fsencode(source))
        return self.add(target, node)

    def readlink(self, path):
        return self.lookup(self.root, path)["target"]

    def open(self, path, flags):
        obj = self.lookup(self.root, path)
        if "blocks" not in obj:
            raise FuseOSError(errno.EISDIR)
        handle = next(self.ids)
        self.handles[handle] = [path, None]
        return handle

    def release(self, path, fh):
        self.handles.pop(fh, None)
        return 0

    def file(self, path, fh):
        if fh in self.handles:
            path, detached = self.handles[fh]
            if detached is not None:
                return detached
        return self.lookup(self.root, path)

    def read(self, path, size, offset, fh):
        node = self.file(path, fh)
        end = min(offset + size, node["size"])
        result = bytearray()
        while offset < end:
            index, start = divmod(offset, BLOCK)
            count = min(end - offset, BLOCK - start)
            key = node["blocks"][index]
            payload = self.store.get(key) if key else b""
            result.extend(payload[start:start + count].ljust(count, b"\0"))
            offset += count
        return bytes(result)

    @contextmanager
    def mutate(self, path, fh=None):
        if fh in self.handles:
            path, detached = self.handles[fh]
            if detached is not None:
                yield detached
                self.store.flush()
                return
        with self.change() as root:
            node = self.lookup(root, path)
            yield node
            if path != "/":
                self.replace(root, path, node, timestamp=False)

    def write(self, path, data, offset, fh):
        if not data:
            return 0
        with self.mutate(path, fh) as node:
            blocks = node["blocks"]
            end = offset + len(data)
            blocks.extend([None] * max(0, (end + BLOCK - 1) // BLOCK - len(blocks)))
            pos = 0
            while pos < len(data):
                index, start = divmod(offset + pos, BLOCK)
                count = min(BLOCK - start, len(data) - pos)
                ref = blocks[index]
                old = self.store.get(ref) if ref and count != BLOCK else b""
                new = old[:start].ljust(start, b"\0") + data[pos:pos + count] + old[start + count:]
                blocks[index] = self.store.put(new)
                pos += count
            node.update(size=max(node["size"], end), ns=time.time_ns())
        return len(data)

    def truncate(self, path, length, fh=None):
        with self.mutate(path, fh) as node:
            blocks = node["blocks"]
            count = (length + BLOCK - 1) // BLOCK
            del blocks[count:]
            blocks.extend([None] * (count - len(blocks)))
            if length < node["size"] and length % BLOCK and blocks[-1]:
                blocks[-1] = self.store.put(self.store.get(blocks[-1])[:length % BLOCK])
            node.update(size=length, ns=time.time_ns())
        return 0

    def chmod(self, path, mode):
        with self.mutate(path) as node:
            node["mode"] = stat.S_IFMT(node["mode"]) | (mode & 0o777)
        return 0

    def utimens(self, path, times=None):
        with self.mutate(path) as node:
            node["ns"] = int(times[1] * 1e9) if times else time.time_ns()
        return 0

    def detach(self, path, node):
        for handle in self.handles.values():
            if handle[0] == path:
                handle[:] = [None, node]

    def remove(self, path, directory):
        with self.change() as root:
            node = self.lookup(root, path)
            if directory and self.entries(node):
                raise FuseOSError(errno.ENOTEMPTY)
            if not directory and "entries" in node:
                raise FuseOSError(errno.EISDIR)
            self.replace(root, path, None)
        self.detach(path, node)
        return 0

    def rmdir(self, path):
        return self.remove(path, True)

    def unlink(self, path):
        return self.remove(path, False)

    def rename(self, old, new):
        if old == new:
            return 0
        if new.startswith(old + "/"):
            raise FuseOSError(errno.EINVAL)
        with self.change() as root:
            node = self.lookup(root, old)
            parent, name = os.path.split(new)
            dest = self.entries(self.lookup(root, parent)).get(name)
            if dest:
                target = self.store.node(dest)
                if ("entries" in target) != ("entries" in node):
                    raise FuseOSError(errno.EISDIR if "entries" in target else errno.ENOTDIR)
                if target.get("entries"):
                    raise FuseOSError(errno.ENOTEMPTY)
            self.replace(root, old, None)
            self.replace(root, new, node)
        if dest:
            self.detach(new, target)
        for handle in self.handles.values():
            path = handle[0]
            if path and (path == old or path.startswith(old + "/")):
                handle[0] = new + path[len(old):]
        return 0
