#!/usr/bin/env python3
# Copyright (c) 2026 OceanBase.
# SPDX-License-Identifier: Apache-2.0
"""Measure the three ranking metrics of the challenge. Needs Linux, FUSE and an empty database.

usage: benchmark.py [files]     OCEANFS_BIN names the program to test.

Set BENCH_USAGE to a command that prints the bytes in use to measure storage of any program.
"""
import json
import os
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

from functional import BIN, manifest, run, write


def usage():
    command = os.environ.get("BENCH_USAGE")
    if command:
        return int(subprocess.run(command, shell=True, check=True, capture_output=True, text=True).stdout)
    return sum(int(line.split("\t")[2]) for line in run("usage").splitlines())


def generate(root, files):
    rng = random.Random(11)
    words = [rng.randbytes(rng.randrange(1, 5)).hex().encode() for _ in range(4000)]
    for i in range(files):
        folder = os.path.join(root, f"m{i % 50}", f"s{i % 7}")
        os.makedirs(folder, exist_ok=True)
        size = rng.randrange(200, 33_000)
        write(os.path.join(folder, f"f{i}.txt"), b" ".join(rng.choices(words, k=size // 6))[:size])
    write(os.path.join(root, "probe.txt"), b"designated file")


def main():
    files = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
    base = tempfile.mkdtemp(prefix="oceanfs-bench-")
    source, work = f"{base}/input", f"{base}/work"
    os.mkdir(source)
    generate(source, files)
    expected = manifest(source)
    result = {"files": len(expected), "bytes": sum(e[1] for e in expected.values() if e[0] == "file")}

    start = time.perf_counter()
    run("import", source, "main")
    result["import_ms"] = (time.perf_counter() - start) * 1000
    os.rename(source, f"{base}/moved")
    run("mount", "main", work)
    assert manifest(work) == expected

    before = usage()
    trials = []
    for i in range(3):
        point = f"{base}/branch{i}"
        times = [time.perf_counter()]
        subprocess.run([BIN, "fork", "main", f"branch{i}"], check=True)
        times.append(time.perf_counter())
        subprocess.run([BIN, "mount", f"branch{i}", point], check=True)
        times.append(time.perf_counter())
        with open(f"{point}/probe.txt", "rb") as f:
            assert f.read() == b"designated file"
        times.append(time.perf_counter())
        trials.append([(b - a) * 1000 for a, b in zip(times, times[1:])])
        assert manifest(point) == expected
        run("unmount", point)
    result["fork_mount_read_ms"] = [[round(t, 2) for t in trial] for trial in trials]
    result["usable_branch_ms"] = statistics.median(map(sum, trials))

    forked = usage()
    point = f"{base}/branch0"
    run("mount", "branch0", point)
    rng = random.Random(12)
    changed = [k for k, v in expected.items() if v[0] == "file" and k != "probe.txt"][:100]
    for name in changed[:50]:
        with open(f"{point}/{name}", "r+b") as f:
            f.write(b"modified")
    for name in changed[50:]:
        os.remove(f"{point}/{name}")
    for i in range(50):
        write(f"{point}/added{i}", rng.randbytes(20_000))
    run("unmount", point)
    changed_usage = usage()
    result["storage"] = {"before": before, "fork": forked - before, "changes": changed_usage - forked}
    assert manifest(work) == expected
    run("unmount", work)
    for name in ("branch0", "branch1", "branch2", "main"):
        run("drop", name)
    shutil.rmtree(base)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
