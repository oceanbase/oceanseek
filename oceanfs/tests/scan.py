"""Compare two read-only OceanFS builds on one imported tree. Print paired CSV."""

import argparse
import csv
from pathlib import Path
import subprocess
import sys
import tempfile
from time import perf_counter_ns


def search(root):
    start = perf_counter_ns()
    out = subprocess.check_output(["rg", "--no-config", "-j4", "needle", "."], cwd=root)
    elapsed = perf_counter_ns() - start
    return sorted(out.splitlines()), elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="original tree containing 'needle'")
    parser.add_argument("workspace", help="an existing import of that tree")
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--pairs", type=int, default=24)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    expected, _ = search(args.source)
    builds = [("before", args.before.resolve()), ("after", args.after.resolve())]
    writer = csv.writer(sys.stdout)
    writer.writerow(["pair", "build", "first_ns", "repeat_ns"])
    # Never recursively clean a directory that might still be mounted.
    mount = Path(tempfile.mkdtemp(prefix="oceanfs-scan-"))
    for pair in range(args.pairs):
        for label, binary in builds:
            subprocess.run(
                [binary, "mount", args.workspace, mount, "--read-only"], check=True
            )
            try:
                first, cold = search(mount)
                second, warm = search(mount)
                if first != expected or second != expected:
                    raise RuntimeError(f"search output mismatch on {label}, pair {pair}")
            finally:
                subprocess.run([binary, "unmount", mount], check=True)
            writer.writerow([pair, label, cold, warm])
        builds.reverse()
    mount.rmdir()


if __name__ == "__main__":
    main()
