# SPDX-License-Identifier: Apache-2.0
"""单连接创建 100 个快照，检查根指针、覆盖隔离和事务回滚。"""

import json
from pathlib import Path
import secrets
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from store import Store


def main():
    store = Store()
    name = "fanout_" + secrets.token_hex(10)
    owned = []
    try:
        with tempfile.TemporaryDirectory() as source:
            (Path(source) / "road.bin").write_bytes(bytes(range(256)) * 4096)
            store.initialize()
            store.import_tree(source, name)
            owned.append(name)
        root_id = store.root(name)
        before = store.stats()
        targets = [f"{name}_{i}" for i in range(100)]
        start = time.perf_counter_ns()
        for branch in targets:
            store.fork(name, branch)
            owned.append(branch)
        elapsed = time.perf_counter_ns() - start
        after = store.stats()
        assert after["branches"] == before["branches"] + 100
        assert (before["objects"], before["bytes"]) == (after["objects"], after["bytes"])
        assert all(store.root(branch) == root_id for branch in targets)

        # 回滚一笔已经写入对象表但尚未修改根指针的事务。
        try:
            with store.edit(name) as root:
                root["entries"].clear()
                store.put(secrets.token_bytes(32))
                store.flush()
                raise InterruptedError()
        except InterruptedError:
            pass
        assert store.stats() == after and store.root(name) == root_id
        with store.edit(targets[0]) as root:
            del root["entries"]["road.bin"]
        assert store.root(targets[0]) != root_id
        assert store.root(name) == root_id
        assert all(store.root(branch) == root_id for branch in targets[1:])
        print(json.dumps(dict(forks=len(targets), elapsed_ns=elapsed,
                              additional_objects=after["objects"] - before["objects"],
                              rollback=True, isolated=True)))
    finally:
        for branch in reversed(owned):
            store.drop(branch)


if __name__ == "__main__":
    main()
