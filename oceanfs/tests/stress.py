#!/usr/bin/env python3
"""Long checks that need more than a database: an outage while writing, and large trees.

    OUTAGE_CMD="docker compose restart observer" python3 tests/stress.py outage
    python3 tests/stress.py scale 1000000
"""
import os, random, subprocess, sys, tempfile, threading, time

BIN = os.path.abspath(os.environ.get("OCEANFS_BIN", "target/release/oceanfs"))
os.environ.setdefault("OCEANFS_STATE_DIR", tempfile.mkdtemp(prefix="ofs-stress-"))
WORK = tempfile.mkdtemp(prefix="ofs-stress-", dir=os.environ.get("WORK_DIR"))
T0 = time.time()


def say(*a):
    print(f"[{time.time() - T0:7.1f}s]", *a, flush=True)


def fs(*a):
    t = time.time()
    r = subprocess.run([BIN, *a], capture_output=True, text=True, timeout=1500)
    assert r.returncode == 0, f"{a}: {r.stderr.strip()}"
    return time.time() - t


def daemon():
    for p in filter(str.isdigit, os.listdir("/proc")):
        try:
            if open(f"/proc/{p}/cmdline", "rb").read().split(b"\0")[:2] == [BIN.encode(), b"serve"]:
                return int(p)
        except OSError:
            pass


def rss():
    s = open(f"/proc/{daemon()}/status").read()
    pick = lambda k: int(s.split(k)[1].split()[0]) >> 10
    return f"daemon memory {pick('VmRSS:')} MiB, peak {pick('VmHWM:')} MiB"


def stop():
    p = daemon()
    os.kill(p, 15)
    while os.path.exists(f"/proc/{p}") and open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()[0] != "Z":
        time.sleep(0.05)


def content(w, i):
    return b"%d-%d " % (w, i) * (1 + (i * 37) % 900)


def outage():
    src, m = f"{WORK}/in", f"{WORK}/main"
    os.mkdir(src)
    fs("import", src, "main")
    fs("mount", "main", m)
    done, synced, errors, stall = [0] * 4, [0] * 4, [], [0.0] * 4
    over = threading.Event()

    def writer(w):
        i = 0
        while not over.is_set():
            t = time.time()
            try:
                with open(f"{m}/{w}-{i}", "wb") as f:
                    f.write(content(w, i))
                    if i % 10 == 9:
                        f.flush()
                        os.fsync(f.fileno())
                        synced[w] = i + 1
            except OSError as e:
                errors.append((round(time.time() - T0, 1), e.errno, e.strerror))
                return
            i += 1
            done[w] = i
            stall[w] = max(stall[w], time.time() - t)
            time.sleep(0.005)

    ws = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
    [t.start() for t in ws]
    time.sleep(6)
    say("outage begins; written", sum(done), "synced", sum(synced))
    cmd = subprocess.Popen(os.environ["OUTAGE_CMD"], shell=True)
    time.sleep(3)
    try:
        say(f"a fork requested during the outage took {fs('fork', 'main', 'during'):.1f} s")
    except AssertionError as e:
        say("a fork requested during the outage FAILED:", e)
    cmd.wait()
    say("the outage command returned", cmd.returncode)
    time.sleep(20)
    over.set()
    [t.join() for t in ws]
    say("written", sum(done), "synced", sum(synced), f"longest stall {max(stall):.1f} s", "write errors", errors)

    def check(where, path, counts):
        lost = [(w, i) for w in range(4) for i in range(counts[w])
                if not os.path.exists(f"{path}/{w}-{i}") or open(f"{path}/{w}-{i}", "rb").read() != content(w, i)]
        say(where, "checked", sum(counts), "wrong or missing", len(lost), lost[:5])
        return not lost

    try:
        ok = check("before unmounting:", m, done)
        fs("unmount", m)
    except (AssertionError, OSError) as e:
        ok = False
        say("unmount FAILED:", e)
    stop()
    fs("mount", "main", m)
    ok &= check("after a new daemon mounted it, acknowledged files:", m, done)
    check("after a new daemon mounted it, synced files:", m, synced)
    fs("unmount", m)
    say("PASS" if ok and not errors else "FAIL", "outage")
    return ok and not errors


def scale(n):
    src, m, r = f"{WORK}/in", f"{WORK}/main", random.Random(1)
    path = lambda i: f"d{i // 100_000}/s{i // 200 % 500}/file-{i}.txt"
    body = lambda i: b"file %d\n" % i * (1 + i % 60)
    for i in range(n):
        if i % 200 == 0:
            os.makedirs(os.path.dirname(f"{src}/{path(i)}"), exist_ok=True)
        with open(f"{src}/{path(i)}", "wb") as f:
            f.write(body(i))
    say("created", n, "files")
    sample = r.sample(range(n), 2000)

    def verify(root):
        bad = [i for i in sample if open(f"{root}/{path(i)}", "rb").read() != body(i)]
        assert not bad, bad[:5]

    say(f"import {fs('import', src, 'big'):.1f} s;", rss())
    say(f"mount {fs('mount', 'big', m) * 1000:.0f} ms")
    verify(m)

    def usable(name):
        t = time.time()
        fs("fork", "big", name)
        a = time.time()
        fs("mount", name, f"{WORK}/{name}")
        assert open(f"{WORK}/{name}/{path(sample[0])}", "rb").read() == body(sample[0])
        return f"fork {(a - t) * 1000:.0f} ms, usable {(time.time() - t) * 1000:.0f} ms"

    for k in range(3):
        say(usable(f"t{k}"))
    t = time.time()
    count = int(subprocess.run(f"find {WORK}/t0 -type f | wc -l", shell=True, capture_output=True, text=True).stdout)
    assert count == n, count
    say(f"listing all {count} files with find {time.time() - t:.1f} s;", rss())

    # Enough synced changes to make the daemon compact the journal, with forks meanwhile.
    over, forks = threading.Event(), []

    def forker():
        while not over.is_set():
            forks.append(fs("fork", "big", f"c{len(forks)}"))
            time.sleep(0.3)

    f, lat, t = threading.Thread(target=forker), [], time.time()
    f.start()
    for i in range(max(3000, n // 50)):  # enough to include a checkpoint
        a = time.time()
        with open(f"{m}/new-{i}", "wb") as o:
            o.write(b"new %d" % i)
            o.flush()
            os.fsync(o.fileno())
        lat.append(time.time() - a)
    over.set()
    f.join()
    lat.sort()
    forks.sort()
    say(f"{len(lat)} synced writes: median {lat[len(lat) // 2] * 1000:.1f} ms, longest {lat[-1]:.2f} s;",
        f"{len(forks)} forks meanwhile: median {forks[len(forks) // 2] * 1000:.0f} ms, longest {forks[-1]:.2f} s;", rss())
    for k in range(3):
        say(f"unmount {fs('unmount', f'{WORK}/t{k}') * 1000:.0f} ms")
    say(f"unmount {fs('unmount', m) * 1000:.0f} ms")
    stop()
    say(f"first mount by a new daemon {fs('mount', 'big', m):.2f} s;", rss())
    verify(m)
    assert all(open(f"{m}/new-{i}", "rb").read() == b"new %d" % i for i in range(len(lat)))
    say("after the restart,", usable("again"))
    verify(f"{WORK}/again")
    fs("unmount", f"{WORK}/again")
    fs("unmount", m)
    say("PASS scale", n)
    return True


if __name__ == "__main__":
    ok = outage() if sys.argv[1] == "outage" else scale(int(sys.argv[2]))
    if not ok:
        log = os.environ["OCEANFS_STATE_DIR"]
        for x in os.listdir(log):
            if x.endswith(".log"):
                print(open(f"{log}/{x}").read()[-3000:])
    sys.exit(not ok)
