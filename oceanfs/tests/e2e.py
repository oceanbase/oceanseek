#!/usr/bin/env python3
"""End-to-end tests for OceanFS, driven through the command line and real mounts.

    OCEANFS_BIN=target/release/oceanfs python3 tests/e2e.py [name ...]

Uses the database selected by the OCEANFS_* environment variables. Every test creates
its own branches, so tests are independent and can run in parallel processes.
"""
import errno, hashlib, json, os, random, shutil, signal, stat, subprocess, sys, tempfile, threading, time, traceback

BIN = os.path.abspath(os.environ.get("OCEANFS_BIN", "target/release/oceanfs"))
RUN = f"{os.getpid():x}{int(time.time()) & 0xffff:x}"
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def fs(*args, ok=True):
    r = subprocess.run([BIN, *map(str, args)], capture_output=True, text=True, timeout=120)
    assert (r.returncode == 0) == ok, f"oceanfs {args}: exit {r.returncode}: {r.stderr.strip()}"
    return r.stdout if ok else r.stderr


def status(name):
    return {b["name"]: b for b in json.loads(fs("list", "--json"))}.get(name)


def put(path, data, mode="wb"):
    with open(path, mode) as f:
        f.write(data)


def get(path):
    with open(path, "rb") as f:
        return f.read()


def manifest(root, times=True):
    """Path -> everything about the entry that a user could tell apart."""
    out = {}
    for d, dirs, files in os.walk(root):
        for n in dirs + files:
            p = os.path.join(d, n)
            s = os.lstat(p)
            e = [stat.filemode(s.st_mode), s.st_uid, s.st_gid]
            if stat.S_ISREG(s.st_mode):
                e += [s.st_size, s.st_nlink, hashlib.sha256(get(p)).hexdigest()]
            if stat.S_ISLNK(s.st_mode):
                e += [os.readlink(p)]
            if times and not stat.S_ISDIR(s.st_mode):
                e += [s.st_mtime_ns]
            out[os.path.relpath(p, root)] = e
    return out


def same(a, b):
    diff = {k: (a.get(k), b.get(k)) for k in a.keys() | b.keys() if a.get(k) != b.get(k)}
    assert not diff, f"{len(diff)} entries differ, e.g. {list(diff.items())[:3]}"


def project(root, seed=1, files=200):
    r = random.Random(seed)
    os.makedirs(root)
    for i in range(files):
        d = os.path.join(root, *[f"d{r.randrange(4)}" for _ in range(r.randrange(4))])
        os.makedirs(d, exist_ok=True)
        size = r.choice([0, 1, 100, 3000, 20000, 131072, 131073, 300000])
        body = r.randbytes(size) if i % 3 else (b"line of source text\n" * (size // 20 + 1))[:size]
        put(os.path.join(d, f"f{i}.dat"), body)
    put(f"{root}/config.json", b'{"shared": true}')
    put(f"{root}/large.bin", r.randbytes(5_000_001))
    put(f"{root}/\u6587\u4ef6 with space", b"name")
    put(f"{root}/run.sh", b"#!/bin/sh\necho hi\n")
    os.chmod(f"{root}/run.sh", 0o755)
    os.makedirs(f"{root}/empty-dir")
    os.symlink("config.json", f"{root}/link")
    os.symlink("/no/such/target", f"{root}/dangling")
    os.link(f"{root}/config.json", f"{root}/hardlink")
    os.utime(f"{root}/run.sh", ns=(1, 1_600_000_000_123_456_789))


class Env:
    def __init__(self, name):
        self.dir = tempfile.mkdtemp(prefix=f"ofs-{name}-")
        self.name = f"{name}-{RUN}"
        self.mounts, self.branches = [], []

    def path(self, *p):
        return os.path.join(self.dir, *p)

    def b(self, s):
        return f"{self.name}-{s}"

    def load(self, seed=1, files=200):
        """Import a project, move the source away, and return its manifest."""
        project(self.path("input"), seed, files)
        want = manifest(self.path("input"))
        fs("import", self.path("input"), self.b("main"))
        self.branches.append("main")
        os.rename(self.path("input"), self.path("moved-away"))
        return want

    def mount(self, s, at=None):
        p = self.path(at or f"mnt-{s}")
        fs("mount", self.b(s), p)
        if p not in self.mounts:  # already there if this replaced a dead mount
            self.mounts.append(p)
        return p

    def umount(self, p):
        fs("unmount", p)
        self.mounts.remove(p)

    def fork(self, a, b):
        fs("fork", self.b(a), self.b(b))
        self.branches.append(b)

    def drop(self, s):
        fs("drop", self.b(s))
        self.branches.remove(s)

    def close(self):
        for p in list(self.mounts):
            self.umount(p)
        for s in list(self.branches):
            self.drop(s)
        shutil.rmtree(self.dir)


# ---- the ten functional tests of the challenge ----------------------------------

@test
def import_integrity(e):
    want = e.load()
    m = e.mount("main")
    assert status(e.b("main"))["status"] == "mounted" and status(e.b("main"))["mountpoint"] == m
    assert os.path.ismount(m)
    same(want, manifest(m))


@test
def persistence(e):
    want = e.load()
    m = e.mount("main")
    put(f"{m}/new.txt", b"survives")
    e.umount(m)
    stop_daemon()
    m = e.mount("main", "elsewhere")
    assert get(f"{m}/new.txt") == b"survives"
    os.unlink(f"{m}/new.txt")
    same(want, manifest(m))


@test
def binary_overwrite(e):
    e.load(files=5)
    m = e.mount("main")
    os.makedirs(f"{m}/a/b")
    for data in (random.randbytes(700_003), random.randbytes(1234), b"\0\xff"):
        put(f"{m}/a/b/x.bin", data)
        assert get(f"{m}/a/b/x.bin") == data and os.path.getsize(f"{m}/a/b/x.bin") == len(data)


@test
def empty_files(e):
    e.load(files=5)
    m = e.mount("main")
    put(f"{m}/zero", b"")
    assert get(f"{m}/zero") == b"" and "zero" in os.listdir(m)
    os.unlink(f"{m}/zero")
    assert "zero" not in os.listdir(m) and not os.path.exists(f"{m}/zero")


@test
def initial_fork_state(e):
    want = e.load()
    e.mount("main")
    e.fork("main", "trial")
    s = status(e.b("trial"))
    assert s["status"] == "unmounted" and s["mountpoint"] is None and s["parent"] == e.b("main")
    same(want, manifest(e.mount("trial")))


def edit(m, tag):
    put(f"{m}/added-{tag}", tag.encode())
    put(f"{m}/config.json", f"modified {tag}".encode())
    os.unlink(f"{m}/run.sh")


@test
def changes_before_fork(e):
    e.load()
    m = e.mount("main")
    edit(m, "before")
    e.fork("main", "trial")
    t = e.mount("trial")
    assert get(f"{t}/added-before") == b"before" and get(f"{t}/config.json") == b"modified before"
    assert not os.path.exists(f"{t}/run.sh")
    same(manifest(m), manifest(t))


@test
def snapshot_timing(e):
    e.load()
    m = e.mount("main")
    want = manifest(m)
    e.fork("main", "trial")
    edit(m, "late")
    same(want, manifest(e.mount("trial")))


@test
def branch_isolation(e):
    e.load()
    m = e.mount("main")
    want = manifest(m)
    e.fork("main", "trial")
    edit(e.mount("trial"), "branch")
    same(want, manifest(m))


@test
def original_isolation(e):
    e.load()
    m = e.mount("main")
    want = manifest(m)
    e.fork("main", "trial")
    t = e.mount("trial")
    edit(m, "original")
    same(want, manifest(t))


@test
def branch_lifecycle(e):
    e.load()
    m = e.mount("main")
    e.fork("main", "trial")
    t = e.mount("trial")
    put(f"{t}/kept", b"1")
    e.umount(t)
    assert status(e.b("trial"))["status"] == "unmounted"
    t = e.mount("trial")
    assert get(f"{t}/kept") == b"1"
    fs("drop", e.b("trial"), ok=False)  # still mounted
    e.umount(t)
    e.drop("trial")
    assert status(e.b("trial")) is None
    put(f"{m}/route-note.txt", b"note")
    e.fork("main", "trial")
    t = e.mount("trial")
    assert get(f"{t}/route-note.txt") == b"note" and not os.path.exists(f"{t}/kept")
    same(manifest(m), manifest(t))


# ---- beyond the checklist ----------------------------------------------------------

@test
def cold_fork_chain(e):
    """Images rebuilt from the database match, through several generations."""
    e.load(files=60)
    want = {}
    prev = "main"
    for i in range(4):
        p = e.mount(prev)
        put(f"{p}/gen{i}", str(i).encode() * 200_000)
        with open(f"{p}/large.bin", "r+b") as f:
            f.seek(1_000_000 * i + 7)
            f.write(b"generation %d" % i)
        os.rename(f"{p}/d{i % 4}", f"{p}/moved{i}") if os.path.isdir(f"{p}/d{i % 4}") else None
        want[prev] = manifest(p)
        e.fork(prev, f"g{i}")
        put(f"{p}/after-fork", b"must not leak")
        want[prev] = manifest(p)
        e.umount(p)
        prev = f"g{i}"
    stop_daemon()
    for b, w in want.items():
        same(w, manifest(e.mount(b, "cold-" + b)))


@test
def changes_by_another_host(e):
    """A daemon does not trust its memory: a second one may have changed the branches."""
    e.load(files=20)
    for b in "dropped", "edited", "replaced":
        e.fork("main", b)
    here, os.environ["OCEANFS_STATE_DIR"] = os.environ["OCEANFS_STATE_DIR"], tempfile.mkdtemp(prefix="ofs-state-")
    try:
        e.drop("dropped")
        e.drop("replaced")
        for b in "edited", "main":
            p = e.mount(b)
            put(f"{p}/by-the-other", b.encode())
            e.umount(p)
        e.fork("main", "replaced")
        stop_daemon()
    finally:
        os.environ["OCEANFS_STATE_DIR"] = here
    # A branch forked here is attached before the database has answered, but not served.
    p = e.mount("dropped")
    try:
        assert not os.listdir(p), "contents of a dropped branch"
        raise AssertionError("a dropped branch is served")
    except OSError as err:
        assert err.errno == errno.ENOTCONN, err
    assert "no branch" in fs("mount", e.b("dropped"), p, ok=False)
    e.umount(p)
    assert os.listdir(p) == []
    assert get(e.mount("edited") + "/by-the-other") == b"edited"
    assert get(e.mount("replaced") + "/by-the-other") == b"main"


@test
def drop_parent_keeps_child(e):
    want = e.load(files=60)
    e.fork("main", "child")
    e.drop("main")
    stop_daemon()
    fs("list")  # a new daemon starts by reclaiming dropped branches
    time.sleep(1)
    same(want, manifest(e.mount("child")))


@test
def fork_is_a_point_in_time(e):
    """Forks taken while files are written see a prefix of the writes, none missing."""
    e.load(files=5)
    m = e.mount("main")
    done, stop = [0], threading.Event()

    def writer():
        while not stop.is_set():
            i = done[0]
            put(f"{m}/seq{i:06}", b"%d" % i * 50)
            done[0] = i + 1

    t = threading.Thread(target=writer)
    t.start()
    try:
        bounds = []
        for i in range(8):
            time.sleep(0.05)
            before = done[0]
            e.fork("main", f"s{i}")
            bounds.append((before, done[0] + 1))
    finally:
        stop.set()
        t.join()
    for i, (lo, hi) in enumerate(bounds):
        p = e.mount(f"s{i}")
        names = sorted(n for n in os.listdir(p) if n.startswith("seq"))
        assert names == [f"seq{k:06}" for k in range(len(names))], "a write is missing in the middle"
        assert lo <= len(names) <= hi, (lo, len(names), hi)
        for k, n in enumerate(names[:-1]):
            assert get(f"{p}/{n}") == b"%d" % k * 50


@test
def crash_keeps_synced_data(e):
    """kill -9 loses nothing that was fsynced and leaves a consistent prefix."""
    e.load(files=5)
    m = e.mount("main")
    synced = 0
    for i in range(300):
        with open(f"{m}/c{i:04}", "wb") as f:
            f.write(b"%d" % i * 1000)
            if i % 40 == 39:
                f.flush()
                os.fsync(f.fileno())
                synced = i + 1
    stop_daemon(signal.SIGKILL)
    m = e.mount("main")  # replaces the dead mount
    names = sorted(n for n in os.listdir(m) if n.startswith("c0"))
    assert len(names) >= synced, (len(names), synced)
    assert names == [f"c{i:04}" for i in range(len(names))]
    for i in range(synced):
        assert get(f"{m}/c{i:04}") == b"%d" % i * 1000


@test
def repeated_crashes(e):
    """Kill the daemon at arbitrary moments: each time the branch comes back as a prefix
    of the acknowledged writes, and what survived once is never lost later."""
    e.load(files=5)
    r, kept = random.Random(3), 0
    for round_ in range(8):
        m = e.mount("main")
        names = sorted(n for n in os.listdir(m) if n.startswith("k"))
        assert names == [f"k{i:06}" for i in range(len(names))] and len(names) >= kept, (kept, len(names))
        for i, n in enumerate(names):
            # Only the newest file may have been cut off between its creation and its data.
            assert get(f"{m}/{n}") == b"%d" % i * 3000 or i == len(names) - 1, n
        if names:
            put(f"{m}/{names[-1]}", b"%d" % (len(names) - 1) * 3000)
        kept, i = len(names), len(names)
        killer = threading.Timer(r.uniform(0.02, 0.25), lambda: stop_daemon(signal.SIGKILL))
        killer.start()
        try:
            while True:
                put(f"{m}/k{i:06}", b"%d" % i * 3000)
                i += 1
        except OSError:
            pass
        killer.join()
    e.mount("main")


@test
def commands_right_after_exit(e):
    """A command issued while the previous daemon is still going away is served by the next."""
    e.load(files=5)
    m = e.mount("main")
    put(f"{m}/big", b"0123456789abcdef" * (120 << 16))
    e.umount(m)
    for i in range(12):
        m = e.mount("main")
        assert len(get(f"{m}/big")) == 120 << 20  # a large process takes longer to go away
        for j in range(i):
            got = get(f"{m}/r{j}")
            assert got == b"%d" % j * 100_000, (i, j, len(got))
        with open(f"{m}/r{i}", "wb") as f:
            f.write(b"%d" % i * 100_000)
            f.flush()
            if i % 3 == 0:
                os.fsync(f.fileno())
        if i % 3 == 0:
            os.kill(daemon_pid(), signal.SIGKILL)  # do not wait, and leave the mount behind
        else:
            e.umount(m)
            os.kill(daemon_pid(), signal.SIGKILL) if i % 3 == 1 else stop_daemon()
    e.mount("main")


@test
def random_operations(e):
    """The same random operations on OceanFS and on a local directory stay identical,
    across remounts, and every fork keeps the state it was taken from."""
    r = random.Random(int(os.environ.get("SEED", "7")))
    e.load(files=30)
    ref, m = e.path("moved-away"), e.mount("main")
    snaps = 0

    def pick(kind):
        out = [p for p in (os.path.relpath(os.path.join(d, n), ref) for d, ds, fs_ in os.walk(ref)
               for n in (ds if kind == "d" else fs_)) if kind == "d" or not os.path.islink(f"{ref}/{p}")]
        return r.choice(sorted(out)) if out else None

    def both(f):
        res = []
        for root in (ref, m):
            try:
                res.append(("ok", f(root)))
            except OSError as x:
                res.append(("err", x.errno))
        assert res[0] == res[1], (op, res)

    for step in range(int(os.environ.get("STEPS", "1500"))):
        op = r.choice("write write write append truncate create mkdir unlink rmdir rename rename link chmod read".split())
        f, d = pick("f"), pick("d") or "."
        new = os.path.join(d, f"n{r.randrange(40)}")
        blob, off = r.randbytes(r.choice([1, 500, 5000, 140_000])), r.choice([0, 1, 4096, 131071, 200_000, 400_000])

        def write(root):
            with open(f"{root}/{f}", "r+b") as h:
                h.seek(off)
                h.write(blob)

        def read(root):
            with open(f"{root}/{f}", "rb") as h:
                h.seek(off)
                return h.read(70_000)

        both({
            "write": write, "read": read,
            "append": lambda q: put(f"{q}/{f}", blob, "ab"),
            "truncate": lambda q: os.truncate(f"{q}/{f}", off),
            "create": lambda q: put(f"{q}/{new}", blob),
            "mkdir": lambda q: os.mkdir(f"{q}/{new}"),
            "unlink": lambda q: os.unlink(f"{q}/{f}"),
            "rmdir": lambda q: os.rmdir(f"{q}/{d}"),
            "rename": lambda q: os.rename(f"{q}/{r2}", f"{q}/{new}"),
            "link": lambda q: os.link(f"{q}/{f}", f"{q}/{new}"),
            "chmod": lambda q: os.chmod(f"{q}/{f}", off & 0o777),
        }[op] if (r2 := r.choice([f, d])) or True else None)
        if step % 300 == 299:
            same(manifest(ref, False), manifest(m, False))
            e.fork("main", f"r{snaps}")
            shutil.copytree(ref, e.path(f"ref{snaps}"), symlinks=True, copy_function=shutil.copy2)
            snaps += 1
            if step % 600 == 599:
                e.umount(m)
                stop_daemon()
                m = e.mount("main")
                same(manifest(ref, False), manifest(m, False))

    def flat(x):  # copytree does not reproduce hard links
        return {k: v[:4] + v[5:] if v[0][0] == "-" else v for k, v in x.items()}
    for i in range(snaps):
        same(flat(manifest(e.path(f"ref{i}"), False)), flat(manifest(e.mount(f"r{i}"), False)))


@test
def posix_details(e):
    e.load(files=5)
    m = e.mount("main")
    f = open(f"{m}/open", "w+b")  # unlinked while open
    f.write(b"still here")
    f.flush()
    os.unlink(f"{m}/open")
    f.seek(0)
    assert f.read() == b"still here" and not os.path.exists(f"{m}/open")
    f.close()
    put(f"{m}/sparse", b"")
    os.truncate(f"{m}/sparse", 10_000_000)
    with open(f"{m}/sparse", "r+b") as h:
        h.seek(5_000_000)
        h.write(b"x")
    data = get(f"{m}/sparse")
    assert len(data) == 10_000_000 and data.count(0) == 9_999_999 and data[5_000_000] == ord("x")
    os.makedirs(f"{m}/p/q")
    assert os.stat(f"{m}/p").st_nlink == 3
    for bad in (lambda: os.rmdir(f"{m}/p"), lambda: os.rename(f"{m}/p", f"{m}/p/q/r")):
        try:
            bad()
            raise AssertionError("should have failed")
        except OSError:
            pass
    r = subprocess.run(["sh", "-c", f"cp -a {m} {e.path('copy')} && diff -r --no-dereference {m} {e.path('copy')}"],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr + r.stdout
    os.chdir(m)  # a busy mount is refused and stays usable
    try:
        fs("unmount", m, ok=False)
        put(f"{m}/after-busy", b"ok")
    finally:
        os.chdir("/")


@test
def many_agents(e):
    """100 branches of one workspace, created and mounted concurrently."""
    want = e.load(files=60)
    e.mount("main")
    n, errors = int(os.environ.get("AGENTS", "100")), []
    lat = [0.0] * n

    def agent(i):
        try:
            t = time.perf_counter()
            fs("fork", e.b("main"), e.b(f"a{i}"))
            fs("mount", e.b(f"a{i}"), e.path(f"a{i}"))
            assert get(e.path(f"a{i}/config.json")) == b'{"shared": true}'
            lat[i] = time.perf_counter() - t
            put(e.path(f"a{i}/mine"), b"%d" % i)
        except BaseException as x:
            errors.append(repr(x)[:300])

    ts = [threading.Thread(target=agent, args=(i,)) for i in range(n)]
    t0 = time.perf_counter()
    [t.start() for t in ts]
    [t.join() for t in ts]
    wall = time.perf_counter() - t0
    e.branches += [f"a{i}" for i in range(n)]
    e.mounts += [e.path(f"a{i}") for i in range(n)]
    assert not errors, errors[:3]
    for i in range(0, n, 17):
        assert get(e.path(f"a{i}/mine")) == b"%d" % i
        os.unlink(e.path(f"a{i}/mine"))
        same(want, manifest(e.path(f"a{i}")))
    print(f"    {n} usable branches in {wall:.2f}s, median {sorted(lat)[n // 2] * 1000:.0f} ms each")


@test
def errors_are_reported(e):
    e.load(files=5)
    for args in (("fork", e.b("nope"), e.b("x")), ("fork", e.b("main"), e.b("main")), ("mount", e.b("nope"), e.path("x")),
                 ("drop", e.b("nope")), ("unmount", e.path("x")), ("import", e.path("missing"), e.b("y")),
                 ("import", e.path("moved-away"), e.b("main")), ("fork", e.b("main"), "a/b"), ("bogus",)):
        assert fs(*args, ok=False).startswith("oceanfs: "), args


# ---- runner -------------------------------------------------------------------------

def daemon_pid():
    for p in filter(str.isdigit, os.listdir("/proc")):
        try:
            if get(f"/proc/{p}/cmdline").split(b"\0")[:2] == [BIN.encode(), b"serve"] and \
                    f"OCEANFS_STATE_DIR={os.environ['OCEANFS_STATE_DIR']}".encode() in get(f"/proc/{p}/environ").split(b"\0"):
                return int(p)
        except OSError:
            pass


def stop_daemon(sig=signal.SIGTERM):
    pid = daemon_pid()
    assert pid, "no daemon"
    os.kill(pid, sig)
    for _ in range(2000):
        try:
            if get(f"/proc/{pid}/stat").rsplit(b")", 1)[1].split()[0] == b"Z":
                return
        except OSError:
            return
        time.sleep(0.005)
    raise AssertionError("the daemon did not stop")


def main():
    # A private daemon: some tests kill it.
    os.environ["OCEANFS_STATE_DIR"] = tempfile.mkdtemp(prefix="ofs-state-")
    failed = 0
    todo = [t for t in TESTS if not sys.argv[1:] or t.__name__ in sys.argv[1:]]
    for t in todo:
        e, t0 = Env(t.__name__.replace("_", "-")), time.time()
        try:
            t(e)
            e.close()
            print(f"PASS {t.__name__} ({time.time() - t0:.1f}s)", flush=True)
        except BaseException:
            failed += 1
            print(f"FAIL {t.__name__} ({time.time() - t0:.1f}s)\n{traceback.format_exc()}", flush=True)
            if daemon_pid():
                stop_daemon(signal.SIGKILL)
            subprocess.run(f"grep -o ' {e.dir}[^ ]*' /proc/mounts | xargs -r umount -l", shell=True)
    print(f"{len(todo) - failed}/{len(todo)} passed")
    for f in os.listdir(os.environ["OCEANFS_STATE_DIR"]):
        if failed and f.endswith(".log"):
            print(open(os.path.join(os.environ["OCEANFS_STATE_DIR"], f)).read()[-3000:])
    if daemon_pid():
        stop_daemon()
    sys.exit(failed > 0)


if __name__ == "__main__":
    main()
