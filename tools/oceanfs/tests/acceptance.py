#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""在 Linux 上运行 OceanFS 的端到端验收。请使用独立、空闲的测试库。"""

import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import stat
import statistics
import subprocess
import sys
import tempfile
import time


CLI = Path(__file__).resolve().parents[1] / "oceanfs.py"
PROBE = "network/route.bin"


class Failure(Exception):
    pass


def check(ok, message):
    if not ok:
        raise Failure(message)


def cli(action, *args):
    # 只解析这两个命令的标准输出，避免输出连接信息或继承后台挂载进程的管道。
    capture = action in ("list", "stats")
    try:
        result = subprocess.run(
            [sys.executable, str(CLI), action, *map(str, args)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=180, check=False,
        )
    except subprocess.TimeoutExpired:
        raise Failure(f"{action} 超时") from None
    check(result.returncode == 0, f"{action} 退出码 {result.returncode}")
    if capture:
        try:
            return json.loads(result.stdout)
        except (UnicodeError, ValueError):
            raise Failure(f"{action} 未返回有效 JSON") from None


def branches():
    data = cli("list")
    check(isinstance(data, list), "list 应返回数组")
    result = {}
    for row in data:
        check(isinstance(row, dict) and isinstance(row.get("name"), str)
              and "mountpoint" in row, "list 缺少分支名或挂载点")
        name, point = row["name"], row["mountpoint"]
        check(name not in result, "list 中有重复分支")
        check(point is None or (isinstance(point, str) and os.path.isabs(point)),
              "list 中挂载点应为绝对路径或 null")
        result[name] = point
    return result


def stats():
    data = cli("stats")
    fields = ("objects", "bytes", "branches")
    check(isinstance(data, dict) and all(type(data.get(k)) is int and data[k] >= 0
                                        for k in fields), "stats 缺少非负整数统计")
    return {k: data[k] for k in fields}


def fixture(source):
    # 路径清单保留空目录，文件载荷覆盖零字节、非文本、大文件和相同内容。
    payload = bytes(range(256)) * 4097
    files = {
        "network": None, "network/empty": None, "区域 甲": None,
        PROBE: b"\x00route\xff\x10", "network/tile.bin": payload, "route-link": PROBE,
        "network/copy.bin": payload, ".config": b"main\n", "zero": b"",
        "区域 甲/路口.txt": "双向通行\n".encode(), "obsolete.txt": b"old\n",
        "original.txt": b"original\n", "branch.txt": b"branch\n",
    }
    # 可选扩展负载，避免用同一段内容重复填充掩盖存储或遍历问题。
    extra = os.environ.get("OCEANFS_EXTRA_FILES", "0")
    check(extra.isascii() and extra.isdigit() and len(extra) <= 4 and int(extra) <= 4096,
          "OCEANFS_EXTRA_FILES 需为 0 到 4096 的整数")
    for i in range(int(extra)):
        folder = f"shard-{i // 64:02d}"
        files[folder] = None
        key = f"{folder}/record-{i:04d}.bin"
        files[key] = hashlib.shake_256(key.encode()).digest(4096)
    source.mkdir()
    for name, data in files.items():
        if data is None:
            (source / name).mkdir()
        elif isinstance(data, str):
            (source / name).symlink_to(data)
        else:
            (source / name).write_bytes(data)
    return files


def validate(root, expected):
    def visit(path):
        for item in path.iterdir():
            key = item.relative_to(root).as_posix()
            info = item.lstat()
            check(key in expected and key not in seen, f"多余或重复路径 {key}")
            seen.add(key)
            data = expected[key]
            if data is None:
                check(stat.S_ISDIR(info.st_mode), f"目录类型不符 {key}")
                visit(item)
            elif isinstance(data, str):
                check(stat.S_ISLNK(info.st_mode) and os.readlink(item) == data
                      and info.st_size == len(os.fsencode(data)), f"符号链接不符 {key}")
            else:
                check(stat.S_ISREG(info.st_mode), f"文件类型不符 {key}")
                check(info.st_size == len(data), f"文件长度不符 {key}")
                check(hashlib.sha256(item.read_bytes()).digest() == hashlib.sha256(data).digest(),
                      f"内容摘要不符 {key}")

    seen = set()
    visit(root)
    missing = set(expected).difference(seen)
    check(not missing, f"缺失路径 {sorted(missing)}")


def change(root, expected, label, removed):
    # 在同一副本中分别增加、覆盖和删除，返回独立的预期清单。
    updated = expected.copy()
    for name, data in [(label + ".new", label.encode()), (".config", (label + "\n").encode())]:
        (root / name).write_bytes(data)
        updated[name] = data
    (root / removed).unlink()
    del updated[removed]
    validate(root, updated)
    return updated


class Run:
    def __init__(self, root):
        self.root = root
        self.prefix = "ofs_" + secrets.token_hex(8)
        self.main = self.prefix + "_main"
        self.owned = {}
        self.passed = []

    def fork(self, name):
        cli("fork", self.main, name)
        self.owned[name] = None

    def mount(self, name, path):
        # 先登记路径。若 CLI 在挂载成功后意外退出，清理阶段仍能识别它。
        self.owned[name] = path
        cli("mount", name, path)

    def mounted(self, name):
        path = self.owned[name]
        check(os.path.ismount(path), f"{path.name} 不是内核挂载点")
        check(branches().get(name) == str(path), "list 挂载点与实际路径不一致")

    def unmount(self, name):
        path = self.owned[name]
        cli("unmount", path)
        check(not os.path.ismount(path), f"{path.name} 仍处于挂载状态")
        self.owned[name] = None
        check(branches().get(name, False) is None, "卸载后分支未保留")

    def drop(self, name):
        check(self.owned[name] is None, "拒绝删除挂载中的分支")
        cli("drop", name)
        del self.owned[name]
        check(name not in branches(), "删除后分支仍在列表中")

    def cleanup(self):
        # 仅处理本次成功创建的分支。绝不递归清理可能仍挂载的目录。
        failed = []
        for name in reversed(list(self.owned)):
            path = self.owned[name]
            try:
                if path is not None and os.path.ismount(path):
                    self.mounted(name)
                    self.unmount(name)
                check(branches().get(name, False) is None, "分支状态未知")
                self.owned[name] = None
                self.drop(name)
            except (Failure, OSError):
                failed.append(name)
        check(not failed, f"清理未完成，保留临时目录 {self.root}，请检查 {failed}")
        check(not any(os.path.ismount(p) for p in self.root.iterdir()),
              f"临时目录仍有挂载点，保留 {self.root}")
        shutil.rmtree(self.root)

    def benchmark(self, files):
        timings = []
        for index in range(3):
            branch = f"{self.prefix}_t{index}"
            path = self.root / f"trial-{index}"
            path.mkdir()
            start = time.perf_counter_ns()
            self.fork(branch)
            self.mount(branch, path)
            check((path / PROBE).read_bytes() == files[PROBE], "计时分支首次读取错误")
            elapsed = time.perf_counter_ns() - start
            self.mounted(branch)
            validate(path, files)
            self.unmount(branch)
            self.drop(branch)
            timings.append(elapsed)
        return {"probe": PROBE, "fork_mount_read_ns": timings,
                "median_ns": statistics.median(timings)}

    def run(self):
        check(not any(n.startswith(self.prefix) for n in branches()), "测试分支重名")
        source, backup = self.root / "input", self.root / "moved"
        initial = fixture(source)
        source.chmod(0o555)
        (source / ".config").chmod(0o444)
        start = time.perf_counter_ns()
        try:
            cli("import", source, self.main)
            elapsed = time.perf_counter_ns() - start
            self.owned[self.main] = None
        finally:
            source.chmod(0o755)
        source.rename(backup)
        first, work, test = (self.root / name for name in ("first", "work", "test"))
        for path in (first, work, test):
            path.mkdir()
        self.mount(self.main, first)
        self.mounted(self.main)
        validate(first, initial)
        self.passed.append("import_integrity")

        timings = self.benchmark(initial)
        note = b"persisted\n"
        (first / "note").write_bytes(note)
        files = dict(initial, note=note)
        self.unmount(self.main)
        # 每个命令启动独立进程。重新启动挂载服务，并使用不同的挂载目录。
        self.mount(self.main, work)
        self.mounted(self.main)
        validate(work, files)
        self.passed.append("persistence")

        (work / "output").mkdir()
        files["output"] = None
        binary = work / "output/result.bin"
        for data in (bytes(range(256)) * 1025, b"\x00\xfe"):
            binary.write_bytes(data)
            check(binary.read_bytes() == data and binary.stat().st_size == len(data),
                  "二进制覆盖结果错误")
        files["output/result.bin"] = data
        # 跨块写入空洞、截断再扩展，确认被截断的尾部不会重新出现。
        scratch = work / "scratch"
        with scratch.open("w+b", buffering=0) as stream:
            stream.seek(262143)
            stream.write(b"abc")
            stream.truncate(262144)
            stream.truncate(262146)
            stream.seek(262142)
            check(stream.read() == bytes([0, 97, 0, 0]), "文件截断后残留旧内容")
        scratch.rename(work / "output/moved")
        (work / "output/moved").unlink()
        self.passed.append("binary_overwrite")

        empty = work / "temp.empty"
        empty.touch()
        check(empty.stat().st_size == 0 and empty.read_bytes() == b"", "空文件内容错误")
        empty.unlink()
        check(empty.name not in os.listdir(work), "已删除的文件仍在目录中")
        try:
            empty.read_bytes()
        except FileNotFoundError:
            pass
        else:
            raise Failure("已删除的文件仍可读取")
        self.passed.append("empty_files")

        branch = self.prefix + "_branch"
        snapshot = change(work, files, "before", "obsolete.txt")
        self.fork(branch)
        check(branches().get(branch, False) is None, "新分支未列为未挂载")
        self.mounted(self.main)
        files = change(work, snapshot, "between", "original.txt")
        self.mount(branch, test)
        self.mounted(branch)
        validate(test, snapshot)
        self.passed.extend(["initial_fork_state", "before_fork", "snapshot_timing"])

        private = change(test, snapshot, "child", "branch.txt")
        validate(work, files)
        self.passed.append("branch_isolation")
        files = change(work, files, "parent", "note")
        validate(test, private)
        self.passed.append("original_isolation")

        self.unmount(branch)
        self.mount(branch, test)
        self.mounted(branch)
        validate(test, private)
        self.unmount(branch)
        self.drop(branch)
        # 独立测量一次纯 fork 和固定的增改删，不让主分支写入影响增量。
        before = stats()
        check(before["objects"] > 0 and before["bytes"] > 0 and before["branches"] > 0,
              "stats 未反映已有数据")
        self.fork(branch)
        forked = stats()
        check(forked["branches"] == before["branches"] + 1, "分支数增量错误")
        self.mount(branch, test)
        self.mounted(branch)
        validate(test, files)
        self.passed.append("branch_lifecycle")
        change(test, files, "storage", "branch.txt")
        validate(work, files)
        changed = stats()
        check(changed["branches"] == forked["branches"], "测量期间分支数改变")
        self.unmount(branch)
        self.drop(branch)
        validate(backup, initial)
        check(forked["objects"] == before["objects"] and forked["bytes"] == before["bytes"],
              "fork 不应复制目录或数据块")
        added = forked["bytes"] - before["bytes"]
        edited = changed["bytes"] - forked["bytes"]
        return {
            "passed": self.passed, "import_ns": elapsed, **timings,
            "manifest_entries": len(initial),
            "storage": {"before": before, "after_fork": forked, "after_changes": changed,
                        "fork_delta_bytes": added, "change_delta_bytes": edited,
                        "total_delta_bytes": added + edited},
        }


def main():
    check(sys.platform.startswith("linux") and CLI.is_file(), "需要 Linux 和 oceanfs.py")
    run = Run(Path(tempfile.mkdtemp(prefix="oceanfs-")).resolve())
    try:
        report = run.run()
    finally:
        run.cleanup()
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Failure as exc:
        sys.exit(str(exc))
    except OSError as exc:
        sys.exit(f"文件系统操作失败，errno={exc.errno}")
