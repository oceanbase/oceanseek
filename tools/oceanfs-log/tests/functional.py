#!/usr/bin/env python3
# Copyright (c) 2026 OceanBase.
# SPDX-License-Identifier: Apache-2.0
"""Functional tests with real mounts. Needs Linux, FUSE and the OCEANFS_* variables.

usage: functional.py [test ...]     OCEANFS_BIN names the program to test.
"""
import errno
import hashlib
import json
import mmap
import os
import random
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback

BIN = os.path.abspath(os.environ.get("OCEANFS_BIN", "target/release/oceanfs"))


def run(*args, ok=True):
    done = subprocess.run([BIN, *map(str, args)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
    if ok:
        assert done.returncode == 0, f"{args}: {done.stderr}"
        return done.stdout
    assert done.returncode != 0, f"{args} should fail"
    return done.stderr


def status():
    return {row["name"]: row for row in json.loads(run("list", "--json"))}


def write(path, data):
    with open(path, "wb") as f:
        f.write(data)


def read(path):
    with open(path, "rb") as f:
        return f.read()


def manifest(root):
    """Path -> type, size and content hash."""
    out = {}
    for base, dirs, files in os.walk(root):
        for name in dirs + files:
            path = os.path.join(base, name)
            key = os.path.relpath(path, root)
            if os.path.islink(path):
                out[key] = ("link", os.readlink(path))
            elif os.path.isdir(path):
                out[key] = ("dir",)
            else:
                out[key] = ("file", os.stat(path).st_size, hashlib.sha256(read(path)).hexdigest())
    return out


def project(root, files=200):
    rng = random.Random(5)
    for i in range(files):
        folder = os.path.join(root, f"pkg{i % 9}", *["sub"] * (i % 4))
        os.makedirs(folder, exist_ok=True)
        body = rng.randbytes(rng.randrange(3000)) + b"some repeated text\n" * rng.randrange(900)
        write(os.path.join(folder, f"file{i}.dat"), body)
    os.makedirs(os.path.join(root, "empty-dir"))
    write(os.path.join(root, "empty-file"), b"")
    write(os.path.join(root, "large.bin"), rng.randbytes(3_000_001))
    write(os.path.join(root, "config.json"), b'{"route": "north"}')
    write(os.path.join(root, "obsolete.txt"), b"delete me")
    os.symlink("config.json", os.path.join(root, "link"))


class Case:
    """A temporary directory with one imported project. The source is moved away."""

    def __enter__(self):
        self.dir = tempfile.mkdtemp(prefix="oceanfs-")
        self.names, self.points = [], []
        source = self.path("input")
        os.mkdir(source)
        project(source)
        self.manifest = manifest(source)
        self.main = f"main-{os.path.basename(self.dir)}"
        # Import from read-only directories, as an evaluator may provide them.
        for base, _, _ in os.walk(source):
            os.chmod(base, 0o555)
        run("import", source, self.main)
        self.names.append(self.main)
        os.chmod(source, 0o755)
        os.rename(source, self.path("moved"))
        self.work = self.mount(self.main, "work")
        return self

    def path(self, *parts):
        return os.path.join(self.dir, *parts)

    def mount(self, name, point):
        path = self.path(point)
        run("mount", name, path)
        self.points.append(path)
        return path

    def unmount(self, path):
        run("unmount", path)
        self.points.remove(path)

    def fork(self, suffix):
        name = f"{suffix}-{self.main}"
        run("fork", self.main, name)
        self.names.append(name)
        return name

    def drop(self, name):
        run("drop", name)
        self.names.remove(name)

    def __exit__(self, *_):
        for path in self.points:
            subprocess.run([BIN, "unmount", path], capture_output=True)
        for name in self.names:
            subprocess.run([BIN, "drop", name], capture_output=True)
        for base, _, _ in os.walk(self.path("moved")):
            os.chmod(base, 0o755)
        shutil.rmtree(self.dir, ignore_errors=True)


def edit(root, tag):
    """Add, modify and delete."""
    write(f"{root}/added-{tag}", tag.encode())
    os.mkdir(f"{root}/dir-{tag}")
    write(f"{root}/dir-{tag}/inner", b"inner " + tag.encode())
    with open(f"{root}/pkg0/file0.dat", "r+b") as f:
        f.write(tag.encode())
    with open(f"{root}/config.json", "ab") as f:
        f.write(tag.encode())
    os.remove(f"{root}/obsolete.txt")
    shutil.rmtree(f"{root}/pkg3")


# The ten tests of the challenge.


def import_integrity(c):
    assert status()[c.main]["status"] == "mounted"
    assert os.path.ismount(c.work)
    assert manifest(c.work) == c.manifest


def persistence(c):
    write(f"{c.work}/note", b"kept")
    c.unmount(c.work)
    assert status()[c.main]["status"] == "unmounted"
    run("stop")
    again = c.mount(c.main, "elsewhere")
    assert read(f"{again}/note") == b"kept"
    os.remove(f"{again}/note")
    assert manifest(again) == c.manifest


def binary_overwrite(c):
    os.makedirs(f"{c.work}/a/b")
    for size in (300_000, 1000, 70_000, 1):
        data = os.urandom(size)
        write(f"{c.work}/a/b/blob", data)
        assert read(f"{c.work}/a/b/blob") == data
        assert os.stat(f"{c.work}/a/b/blob").st_size == size


def empty_files(c):
    path = f"{c.work}/nothing"
    write(path, b"")
    assert os.stat(path).st_size == 0 and read(path) == b"" and "nothing" in os.listdir(c.work)
    os.remove(path)
    assert "nothing" not in os.listdir(c.work)
    try:
        read(path)
        raise AssertionError("a deleted file can be read")
    except FileNotFoundError:
        pass


def initial_fork_state(c):
    trial = c.fork("trial")
    row = status()[trial]
    assert row["status"] == "unmounted" and row["mountpoint"] is None and row["parent"] == c.main
    assert manifest(c.mount(trial, "test")) == c.manifest


def changes_before_the_fork(c):
    edit(c.work, "before")
    expected = manifest(c.work)
    assert expected != c.manifest
    assert manifest(c.mount(c.fork("trial"), "test")) == expected


def snapshot_timing(c):
    trial = c.fork("trial")
    edit(c.work, "late")
    assert manifest(c.mount(trial, "test")) == c.manifest


def branch_isolation(c):
    test = c.mount(c.fork("trial"), "test")
    edit(test, "branch")
    assert manifest(test) != c.manifest
    assert manifest(c.work) == c.manifest


def original_isolation(c):
    test = c.mount(c.fork("trial"), "test")
    edit(c.work, "original")
    assert manifest(test) == c.manifest


def branch_lifecycle(c):
    trial = c.fork("trial")
    test = c.mount(trial, "test")
    write(f"{test}/mine", b"mine")
    c.unmount(test)
    assert status()[trial]["status"] == "unmounted"
    test = c.mount(trial, "test")
    assert read(f"{test}/mine") == b"mine"
    assert "mounted" in run("drop", trial, ok=False)
    c.unmount(test)
    c.drop(trial)
    assert trial not in status()
    write(f"{c.work}/latest", b"latest")
    assert c.fork("trial") == trial
    assert manifest(c.mount(trial, "test")) == manifest(c.work)


# Further behaviour that the challenge does not list.


def posix_details(c):
    w = c.work
    with open(f"{w}/open", "w+b") as f:
        f.write(b"still here")
        f.flush()
        os.remove(f"{w}/open")
        f.seek(0)
        assert f.read() == b"still here"
    os.link(f"{w}/config.json", f"{w}/hard")
    assert os.stat(f"{w}/hard").st_nlink == 2 and os.path.samefile(f"{w}/hard", f"{w}/config.json")
    os.chmod(f"{w}/hard", 0o600)
    assert os.stat(f"{w}/config.json").st_mode & 0o777 == 0o600
    os.utime(f"{w}/hard", ns=(1, 1_234_567_890_123_456_789))
    assert os.stat(f"{w}/hard").st_mtime_ns == 1_234_567_890_123_456_789
    os.rename(f"{w}/pkg1", f"{w}/pkg2/moved")
    assert os.path.isdir(f"{w}/pkg2/moved")
    os.mkfifo(f"{w}/fifo")
    os.replace(f"{w}/hard", f"{w}/config2")
    for call, code in (
        (lambda: os.rmdir(f"{w}/pkg2"), errno.ENOTEMPTY),
        (lambda: os.mkdir(f"{w}/pkg2"), errno.EEXIST),
        (lambda: open(f"{w}/pkg2/none/x"), errno.ENOENT),
        (lambda: open(f"{w}/{'n' * 256}", "w"), errno.ENAMETOOLONG),
    ):
        try:
            call()
        except OSError as e:
            assert e.errno == code, e
        else:
            raise AssertionError(errno.errorcode[code])
    with open(f"{w}/mapped", "w+b") as f:
        f.truncate(200_000)
        with mmap.mmap(f.fileno(), 0) as m:
            m[70_000:70_005] = b"hello"
            m.flush()
    assert read(f"{w}/mapped")[69_999:70_006] == b"\0hello\0"
    with open(f"{w}/appended", "ab") as f, open(f"{w}/appended", "ab") as g:
        for i in range(50):
            (f if i % 2 else g).write(b"%02d" % i)
            (f if i % 2 else g).flush()
    assert read(f"{w}/appended") == b"".join(b"%02d" % i for i in range(50))
    names = {f"many-{i}" for i in range(3000)}
    os.mkdir(f"{w}/many")
    for name in names:
        write(f"{w}/many/{name}", b"")
    assert set(os.listdir(f"{w}/many")) == names
    shutil.rmtree(f"{w}/many")
    assert stat.S_ISFIFO(os.stat(f"{w}/fifo").st_mode)
    os.remove(f"{w}/fifo")
    expected = manifest(w)
    c.unmount(w)
    assert manifest(c.mount(c.main, "again")) == expected


def crash_keeps_synced_data(c):
    run("fork", c.main, f"other-{c.main}")
    c.names.append(f"other-{c.main}")
    with open(f"{c.work}/synced", "wb") as f:
        f.write(b"synced")
        f.flush()
        os.fsync(f.fileno())
    pids = subprocess.run(["pgrep", "-f", f"{BIN} daemon"], capture_output=True, text=True).stdout.split()
    assert pids, "no daemon found"
    for pid in pids:
        os.kill(int(pid), signal.SIGKILL)
    time.sleep(0.2)
    # The dead mount is replaced in place.
    run("mount", c.main, c.work)
    assert read(f"{c.work}/synced") == b"synced"
    os.remove(f"{c.work}/synced")
    assert manifest(c.work) == c.manifest


def commands_while_stopping(c):
    """Commands issued around the end of a daemon wait for the next one."""
    for _ in range(20):
        run("stop")
        assert c.main in status()
    errors = []

    def ask():
        for _ in range(30):
            try:
                assert c.main in status()
            except AssertionError as e:
                errors.append(e)

    threads = [threading.Thread(target=ask) for _ in range(4)]
    [t.start() for t in threads]
    for _ in range(20):
        run("stop")
        time.sleep(0.02)
    [t.join() for t in threads]
    assert not errors, errors[0]
    assert manifest(c.mount(c.main, "again")) == c.manifest


def fork_during_writes(c):
    """A fork taken while a sequence is written holds a prefix of that sequence."""
    done = threading.Event()

    def writer():
        i = 0
        while not done.is_set():
            write(f"{c.work}/seq-{i:05}", b"%05d" % i)
            i += 1

    thread = threading.Thread(target=writer)
    thread.start()
    forks = [c.fork(f"f{i}") for i in range(10)]
    done.set()
    thread.join()
    for i, name in enumerate(forks):
        point = c.mount(name, f"p{i}")
        found = sorted(n for n in os.listdir(point) if n.startswith("seq-"))
        assert found == [f"seq-{i:05}" for i in range(len(found))]
        assert all(read(f"{point}/{n}") == n[4:].encode() for n in found[:-1])


def hundred_agents(c):
    start = time.time()
    names = [c.fork(f"agent{i}") for i in range(100)]
    print(f"    100 forks: {time.time() - start:.2f} s")
    errors = []

    def agent(i):
        try:
            point = c.mount(names[i], f"agent{i}")
            write(f"{point}/plan", b"%d" % i)
            assert read(f"{point}/config.json") == b'{"route": "north"}'
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=agent, args=(i,)) for i in range(100)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    print(f"    all mounted and written: {time.time() - start:.2f} s")
    assert not errors, errors[0]
    assert all(read(c.path(f"agent{i}", "plan")) == b"%d" % i for i in range(100))
    assert manifest(c.work) == c.manifest


def random_operations(c):
    """The same operations on a mount and on a local directory give the same result."""
    rng = random.Random(int(os.environ.get("SEED", "1")))
    local = c.path("local")
    shutil.copytree(c.work, local, symlinks=True)
    # The project comes from read-only directories. A local directory enforces that.
    os.chmod(local, 0o755)
    for round_ in range(4):
        for _ in range(500):
            kind, a, b = rng.randrange(8), f"r{rng.randrange(30)}", f"r{rng.randrange(30)}"
            offset, data = rng.randrange(200_000), rng.randbytes(rng.randrange(1, 100_000))
            results = []
            for root in (c.work, local):
                x, y = f"{root}/{a}", f"{root}/{b}"
                try:
                    if kind <= 1:
                        write(x, data)
                    elif kind == 2:
                        with open(x, "r+b") as f:
                            f.seek(offset)
                            f.write(data)
                    elif kind == 3:
                        os.truncate(x, offset)
                    elif kind == 4:
                        os.rename(x, y)
                    elif kind == 5:
                        os.remove(x)
                    elif kind == 6:
                        os.mkdir(x)
                    else:
                        os.rmdir(x)
                    results.append(None)
                except OSError as e:
                    results.append(e.errno)
            assert results[0] == results[1], (kind, a, b, results)
        assert manifest(c.work) == manifest(local), f"round {round_}"
        c.unmount(c.work)
        if round_ % 2:
            run("stop")
        run("collect")
        c.work = c.mount(c.main, f"work{round_}")
        assert manifest(c.work) == manifest(local), f"round {round_} after mounting again"


def database_outage(c):
    """Writers continue while the database is away, and nothing is lost."""
    command = os.environ.get("OUTAGE_COMMAND")
    if not command:
        return print("    skipped, OUTAGE_COMMAND is not set")
    done = threading.Event()
    written = [{} for _ in range(4)]
    longest = [0.0] * 4

    def writer(n):
        rng = random.Random(n)
        while not done.is_set():
            name, data = f"w{n}-{rng.randrange(300)}", rng.randbytes(rng.randrange(20_000))
            start = time.time()
            write(f"{c.work}/{name}", data)
            longest[n] = max(longest[n], time.time() - start)
            written[n][name] = data
            time.sleep(0.005)

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
    [t.start() for t in threads]
    time.sleep(3)
    start = time.time()
    subprocess.run(command, shell=True, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    after = f"after-{c.main}"
    while subprocess.run([BIN, "fork", c.main, after], capture_output=True).returncode and after not in status():
        assert time.time() - start < 300, "no fork succeeds after the outage"
        time.sleep(1)
    c.names.append(after)
    print(f"    first fork {time.time() - start:.1f} s after the outage began")
    time.sleep(3)
    done.set()
    [t.join() for t in threads]
    assert all(written), "every writer kept working"
    expected = {name: data for part in written for name, data in part.items()}
    print(f"    {len(expected)} files, longest write {max(longest):.2f} s")
    c.unmount(c.work)
    run("stop")
    again = c.mount(c.main, "again")
    assert {n: read(f"{again}/{n}") for n in os.listdir(again) if n.startswith("w")} == expected


def git_workflow(c):
    if not shutil.which("git"):
        return
    git = ["git", "-C", c.work, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "safe.directory=*"]
    for args in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "first"], ["fsck", "--strict"]):
        subprocess.run(git + args, check=True, capture_output=True)
    assert subprocess.run(git + ["status", "--porcelain"], check=True, capture_output=True).stdout == b""


CHALLENGE = [import_integrity, persistence, binary_overwrite, empty_files, initial_fork_state]
CHALLENGE += [changes_before_the_fork, snapshot_timing, branch_isolation, original_isolation, branch_lifecycle]
FURTHER = [posix_details, crash_keeps_synced_data, commands_while_stopping, fork_during_writes]
FURTHER += [hundred_agents, random_operations, git_workflow, database_outage]


def main():
    wanted = sys.argv[1:]
    failed = 0
    for test in CHALLENGE + FURTHER:
        if wanted and test.__name__ not in wanted:
            continue
        start = time.time()
        try:
            with Case() as case:
                test(case)
            print(f"PASS {test.__name__} ({time.time() - start:.1f} s)", flush=True)
        except Exception:
            failed += 1
            print(f"FAIL {test.__name__}", flush=True)
            traceback.print_exc()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
