"""Local #15 workload. Use a disposable Linux tenant. Leaves volumes for inspection."""

import argparse
import hashlib
import json
import os
import random
import statistics
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter_ns

MIB = 1 << 20


def manifest(root):
    result = {}
    for path in root.rglob("*"):
        key = path.relative_to(root)
        if path.is_symlink():
            result[key] = ("link", os.readlink(path))
        elif path.is_dir():
            result[key] = ("directory",)
        elif path.is_file():
            result[key] = (
                "file",
                path.stat().st_size,
                hashlib.sha256(path.read_bytes()).digest(),
            )
        else:
            raise ValueError(path)
    return result


def fixture(root):
    rng = random.Random(15)
    root.mkdir()
    (root / "empty").mkdir()
    (root / "zero").touch()
    (root / "link").symlink_to("d0/f0")
    for i in range(32):
        folder = root / f"d{i}"
        folder.mkdir()
        for j in range(64):
            (folder / f"f{j}").write_bytes(rng.randbytes(4096))
    for i in range(16):
        (root / f"blob{i}").write_bytes(rng.randbytes(MIB))
    (root / "large").write_bytes(rng.randbytes(8 * MIB))


def edit(root):
    (root / "added").write_bytes(b"a" * 4096)
    (root / "d0/f1").write_bytes(b"b" * 4096)
    (root / "d0/f2").unlink()


def report(**metrics):
    print(json.dumps(metrics), flush=True)


def main(binary, direct):
    def cli(*args):
        subprocess.run([binary, *args], check=True)

    base = Path(tempfile.mkdtemp(prefix="ofs-bench-"))
    name = base.name
    point = base / "mount"
    point.mkdir()
    report(directory=str(base), workspace=name, direct=direct)

    @contextmanager
    def mounted(volume):
        cli("mount", volume, point)
        try:
            yield
        finally:
            cli("unmount", point)

    def validate(expected):
        if manifest(point) != expected:
            raise ValueError(f"manifest mismatch at {point}")

    def sample(stage):
        # Optional deployment-specific measurement, outside the timers.
        if hook := os.getenv("OCEANFS_SAMPLE"):
            subprocess.run([hook, stage, name], check=True)

    source = base / "input"
    fixture(source)
    expected = manifest(source)
    size = sum(v[1] for v in expected.values() if v[0] == "file")
    probe = Path("d0/f0")
    data = (source / probe).read_bytes()
    flags = ["--direct"] if direct else []
    start = perf_counter_ns()
    cli("import", *flags, source, name)
    duration = perf_counter_ns() - start
    original = source.rename(base / "original")
    with mounted(name):
        validate(expected)
        report(import_ms=duration / 1e6, mib_s=size / MIB * 1e9 / duration)
        sample("before")
        trials = []
        branches = [f"{name}-{i}" for i in range(3)]
        for branch in branches:
            child = base / branch
            child.mkdir()
            start = perf_counter_ns()
            cli("fork", name, branch)
            fork = perf_counter_ns()
            cli("mount", branch, child)
            try:
                mount = perf_counter_ns()
                if (child / probe).read_bytes() != data:
                    raise ValueError("incorrect first read")
                end = perf_counter_ns()
                if manifest(child) != expected:
                    raise ValueError(f"incorrect snapshot in {branch}")
            finally:
                cli("unmount", child)
            trials.append((end - start) / 1e6)
            report(
                branch=branch,
                fork_ms=(fork - start) / 1e6,
                mount_ms=(mount - fork) / 1e6,
                read_ms=(end - mount) / 1e6,
                total_ms=trials[-1],
            )
        report(median_ms=statistics.median(trials))
        sample("forked")
        validate(expected)
    edit(original)
    changed = manifest(original)
    for branch in branches:
        with mounted(branch):
            edit(point)
            validate(changed)
    with mounted(name):
        validate(expected)
    sample("edited")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--direct", action="store_true", help="use Full Direct Load")
    args = parser.parse_args()
    main(args.binary, args.direct)
