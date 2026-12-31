#!/usr/bin/env python3
"""The three ranking metrics of the challenge, for any binary with the same six commands.

    OCEANFS_BIN=... python3 tests/bench.py [files] [result.json]

Set STORAGE_CMD to a shell command that prints the bytes used by the database, and
SETTLE_CMD to one that makes it write buffered data to storage first.
"""
import hashlib, json, os, random, shutil, statistics, subprocess, sys, tempfile, time

BIN = os.path.abspath(os.environ["OCEANFS_BIN"])
FILES = int(sys.argv[1]) if len(sys.argv) > 1 else 2000


def fs(*a):
    r = subprocess.run([BIN, *a], capture_output=True, text=True, timeout=300)
    if r.returncode:
        raise SystemExit(f"{a}: {r.stderr[-600:]}")


def timed(f):
    t = time.perf_counter()
    f()
    return (time.perf_counter() - t) * 1000


def digest(root):
    out = {}
    for d, _, names in os.walk(root):
        for n in names:
            with open(os.path.join(d, n), "rb") as f:
                out[os.path.relpath(os.path.join(d, n), root)] = hashlib.sha256(f.read()).hexdigest()
    return out


def storage():
    """Bytes used once two samples five seconds apart agree within 64 KiB."""
    cmd = os.environ.get("STORAGE_CMD")
    if not cmd:
        return None
    read = lambda: int(subprocess.run(cmd, shell=True, capture_output=True, text=True, check=True).stdout.split()[0])
    if os.environ.get("SETTLE_CMD"):
        subprocess.run(os.environ["SETTLE_CMD"], shell=True, check=True, capture_output=True)
        time.sleep(5)
    last = read()
    for _ in range(24):
        time.sleep(5)
        now = read()
        if abs(now - last) < 65536:
            return now
        last = now
    return None  # never settled: report nothing rather than noise


def main():
    work = tempfile.mkdtemp(prefix="ofs-bench-")
    os.environ.setdefault("OCEANFS_STATE_DIR", f"{work}/state")
    src, r = f"{work}/input", random.Random(2027)
    for i in range(FILES):  # half source-like text, half incompressible
        d = f"{src}/pkg{i % 40}/mod{i % 7}"
        os.makedirs(d, exist_ok=True)
        size = min(int(r.lognormvariate(8.5, 1.6)), 4 << 20)
        with open(f"{d}/f{i}", "wb") as f:
            f.write(r.randbytes(size) if i % 2 else b"".join(b"def f%d(x): return x + %d\n" % (r.randrange(999), k)
                                                              for k in range(size // 28 + 1)))
    want = digest(src)
    res = {"files": len(want), "bytes": sum(os.path.getsize(f"{src}/{p}") for p in want)}
    target = sorted(want)[FILES // 2]

    res["import_ms"] = round(timed(lambda: fs("import", src, "main")), 1)
    os.rename(src, f"{work}/moved")
    fs("mount", "main", f"{work}/main")
    assert digest(f"{work}/main") == want, "import is not intact"

    parts, totals = [], []
    for i in range(3):
        b, m, p = f"trial{i}", f"{work}/trial{i}", {}
        p["fork"] = timed(lambda: fs("fork", "main", b))
        p["mount"] = timed(lambda: fs("mount", b, m))

        def first_read():
            with open(f"{m}/{target}", "rb") as f:
                assert hashlib.sha256(f.read()).hexdigest() == want[target]
        p["read"] = timed(first_read)
        assert digest(m) == want, "fork is not intact"
        p["unmount"] = timed(lambda: fs("unmount", m))
        totals.append(p["fork"] + p["mount"] + p["read"])
        parts.append({k: round(v, 2) for k, v in p.items()})
    res["usable_branch_ms"] = round(statistics.median(totals), 2)
    res["trials"] = parts

    before = storage()
    s0 = storage()  # nothing happened in between: the database's own background noise
    fs("fork", "main", "space")
    fs("mount", "space", f"{work}/space")
    s1 = storage()
    names = sorted(want)
    for i in range(50):
        with open(f"{work}/space/new{i}", "wb") as f:
            f.write(r.randbytes(20_000))
        with open(f"{work}/space/{names[i]}", "r+b") as f:
            f.write(r.randbytes(100))
        os.unlink(f"{work}/space/{names[-1 - i]}")
    os.sync()
    s2 = storage()
    if None not in (before, s0, s1, s2):
        res["storage_bytes"] = {"idle": s0 - before, "fork": s1 - s0, "changes": s2 - s1}
    fs("unmount", f"{work}/space")
    res["drop_ms"] = round(timed(lambda: fs("drop", "space")), 1)
    fs("unmount", f"{work}/main")
    print(json.dumps(res, indent=1))
    if len(sys.argv) > 2:
        json.dump(res, open(sys.argv[2], "w"), indent=1)
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
