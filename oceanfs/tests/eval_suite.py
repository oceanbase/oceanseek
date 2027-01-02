#!/usr/bin/env python3
"""
Automated functional test suite (10 tests, 100 pts) and performance benchmark
matching oceanbase/oceanseek#15 ("Build OceanFS, a forkable file system backed by OceanSeek").
"""

import hashlib
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

OCEANFS_BIN = os.environ.get("OCEANFS_BIN", "oceanfs")


def run(cmd, check=True, capture=True):
    res = subprocess.run(
        cmd,
        check=False,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
        text=True,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"Command failed ({res.returncode}): {' '.join(map(str, cmd))}\n"
            f"STDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def build_manifest(root: Path) -> dict:
    manifest = {}
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        rel_dir = dp.relative_to(root).as_posix()
        if rel_dir != ".":
            manifest[rel_dir] = {"type": "dir"}
        for name in sorted(dirnames) + sorted(filenames):
            p = dp / name
            rel = p.relative_to(root).as_posix()
            if p.is_symlink():
                manifest[rel] = {
                    "type": "symlink",
                    "target": os.readlink(p),
                }
            elif p.is_dir():
                manifest[rel] = {"type": "dir"}
            elif p.is_file():
                manifest[rel] = {
                    "type": "file",
                    "size": p.stat().st_size,
                    "sha256": sha256_file(p),
                }
    return manifest


def verify_manifest(root: Path, expected: dict):
    actual = build_manifest(root)
    if actual != expected:
        missing = set(expected) - set(actual)
        extra = set(actual) - set(expected)
        diffs = [
            (k, expected[k], actual[k])
            for k in sorted(set(expected) & set(actual))
            if expected[k] != actual[k]
        ]
        raise AssertionError(
            f"Manifest mismatch!\n"
            f"Missing ({len(missing)}): {sorted(missing)[:10]}\n"
            f"Extra ({len(extra)}): {sorted(extra)[:10]}\n"
            f"Diffs ({len(diffs)}): {diffs[:5]}"
        )


def create_sample_project(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    (root / "README.md").write_text("# Road Network Model\nCity traffic simulation.\n")
    (root / "config").mkdir()
    (root / "config" / "shared.yaml").write_text("lanes: 4\nspeed_limit: 60\n")
    (root / "config" / "CaseFile.txt").write_text("upper\n")
    (root / "config" / "casefile.txt").write_text("lower\n")
    (root / "src" / "sim").mkdir(parents=True)
    for i in range(40):
        (root / "src" / "sim" / f"module_{i:02d}.py").write_text(
            f"# Module {i}\ndef step(x):\n    return x + {i}\n" * 20
        )
    # Binary file > 64 KiB (chunked path, ~2.5 MiB)
    (root / "data").mkdir()
    rng_bytes = os.urandom(2 * 1024 * 1024 + 512 * 1024 + 123)
    (root / "data" / "road_graph.bin").write_bytes(rng_bytes)
    # Empty file
    (root / "data" / "empty.dat").write_bytes(b"")
    # Symlink
    os.symlink("config/shared.yaml", root / "active_config.yaml")


def parse_list_output(out: str) -> dict:
    """Returns {branch_name: (status, mountpoint_or_none)}"""
    res = {}
    for line in out.splitlines():
        line = line.strip()
        if not line or line.startswith("BRANCH") or line.startswith("(no branches)"):
            continue
        parts = line.split(None, 2)
        if len(parts) >= 2:
            b = parts[0]
            st = parts[1]
            mp = parts[2] if len(parts) >= 3 and parts[2] != "-" else None
            res[b] = (st, mp)
    return res


def cleanup_all_branches():
    out = run([OCEANFS_BIN, "list"]).stdout
    for b, (st, mp) in parse_list_output(out).items():
        if st == "mounted":
            run([OCEANFS_BIN, "unmount", b], check=False)
        run([OCEANFS_BIN, "drop", b], check=False)


def query_storage_bytes() -> int:
    """Query OceanSeek tenant physical tablet replica storage size (bytes)."""
    host = os.environ.get("OCEANFS_HOST", "127.0.0.1")
    port = os.environ.get("OCEANFS_PORT", "32881")
    user = os.environ.get("OCEANFS_USER", "root")
    pwd = os.environ.get("OCEANFS_PASSWORD", "")
    sql = "SELECT COALESCE(SUM(REQUIRED_SIZE), 0) FROM oceanbase.DBA_OB_TABLET_REPLICAS;"
    cmd = ["mariadb", "--skip-ssl", "--batch", "--skip-column-names",
           f"-h{host}", f"-P{port}", f"-u{user}"]
    if pwd:
        cmd.append(f"-p{pwd}")
    cmd.extend(["-e", sql])
    res = run(cmd, check=False)
    if res.returncode == 0 and res.stdout.strip().isdigit():
        return int(res.stdout.strip())
    return -1


def run_functional_tests(base: Path):
    print("=== Running 10 Functional Tests (100 points) ===")
    score = 0
    results = []

    src_dir = base / "input_src"
    moved_dir = base / "input_moved_away"
    work_mp = base / "work"
    work_mp2 = base / "work_remount"
    trial_mp = base / "trial_mp"

    create_sample_project(src_dir)
    expected_manifest = build_manifest(src_dir)

    # Test 1: Import integrity
    try:
        t0 = time.perf_counter()
        run([OCEANFS_BIN, "import", str(src_dir), "main"])
        import_secs = time.perf_counter() - t0
        run([OCEANFS_BIN, "mount", "main", str(work_mp)])
        shutil.move(str(src_dir), str(moved_dir))
        lst = parse_list_output(run([OCEANFS_BIN, "list"]).stdout)
        assert "main" in lst and lst["main"][0] == "mounted", f"unexpected list: {lst}"
        verify_manifest(work_mp, expected_manifest)
        score += 10
        results.append(("1. Import integrity", "PASS", f"import={import_secs:.3f}s"))
    except Exception as e:
        results.append(("1. Import integrity", "FAIL", str(e)))
        raise

    # Test 2: Persistence (including full daemon restart!)
    try:
        (work_mp / "persist.txt").write_text("persisted across restart!\n")
        run([OCEANFS_BIN, "unmount", str(work_mp)])
        run([OCEANFS_BIN, "stop-daemon"], check=False)
        lst = parse_list_output(run([OCEANFS_BIN, "list"]).stdout)
        assert lst["main"][0] == "unmounted", f"expected unmounted: {lst}"
        run([OCEANFS_BIN, "mount", "main", str(work_mp2)])
        assert (work_mp2 / "persist.txt").read_text() == "persisted across restart!\n"
        assert (work_mp2 / "README.md").read_text() == "# Road Network Model\nCity traffic simulation.\n"
        assert sha256_file(work_mp2 / "data" / "road_graph.bin") == expected_manifest["data/road_graph.bin"]["sha256"]
        # Unmount work_mp2 and remount at work_mp for remaining tests
        (work_mp2 / "persist.txt").unlink()
        run([OCEANFS_BIN, "unmount", str(work_mp2)])
        run([OCEANFS_BIN, "mount", "main", str(work_mp)])
        score += 10
        results.append(("2. Persistence", "PASS", ""))
    except Exception as e:
        results.append(("2. Persistence", "FAIL", str(e)))

    # Test 3: Binary overwrite
    try:
        sub = work_mp / "bin_test_dir"
        sub.mkdir()
        bf = sub / "payload.bin"
        long_bin = bytes(range(256)) * 500  # 128 KiB (> inline threshold, tests chunked -> inline too!)
        bf.write_bytes(long_bin)
        assert bf.read_bytes() == long_bin
        short_bin = b"\x00\xff\x01\xfehello\x00world\x7f"
        bf.write_bytes(short_bin)
        assert bf.read_bytes() == short_bin
        assert bf.stat().st_size == len(short_bin)
        bf.unlink()
        sub.rmdir()
        score += 10
        results.append(("3. Binary overwrite", "PASS", ""))
    except Exception as e:
        results.append(("3. Binary overwrite", "FAIL", str(e)))

    # Test 4: Empty files
    try:
        ef = work_mp / "zero_byte_test.bin"
        ef.write_bytes(b"")
        assert ef.exists() and ef.stat().st_size == 0
        assert ef.read_bytes() == b""
        assert "zero_byte_test.bin" in os.listdir(work_mp)
        ef.unlink()
        assert "zero_byte_test.bin" not in os.listdir(work_mp)
        assert not ef.exists()
        try:
            ef.read_bytes()
            raise AssertionError("reading deleted empty file should fail")
        except FileNotFoundError:
            pass
        score += 10
        results.append(("4. Empty files", "PASS", ""))
    except Exception as e:
        results.append(("4. Empty files", "FAIL", str(e)))

    # Test 5: Initial fork state
    try:
        run([OCEANFS_BIN, "fork", "main", "trial5"])
        lst = parse_list_output(run([OCEANFS_BIN, "list"]).stdout)
        assert "trial5" in lst and lst["trial5"][0] == "unmounted", f"expected unmounted: {lst}"
        run([OCEANFS_BIN, "mount", "trial5", str(trial_mp)])
        verify_manifest(trial_mp, expected_manifest)
        run([OCEANFS_BIN, "unmount", str(trial_mp)])
        run([OCEANFS_BIN, "drop", "trial5"])
        score += 10
        results.append(("5. Initial fork state", "PASS", ""))
    except Exception as e:
        results.append(("5. Initial fork state", "FAIL", str(e)))

    # Test 6: Changes before the fork
    try:
        (work_mp / "added_before.txt").write_text("added before fork\n")
        (work_mp / "README.md").write_text("modified before fork\n")
        (work_mp / "config" / "casefile.txt").unlink()
        run([OCEANFS_BIN, "fork", "main", "trial6"])
        run([OCEANFS_BIN, "mount", "trial6", str(trial_mp)])
        assert (trial_mp / "added_before.txt").read_text() == "added before fork\n"
        assert (trial_mp / "README.md").read_text() == "modified before fork\n"
        assert not (trial_mp / "config" / "casefile.txt").exists()
        run([OCEANFS_BIN, "unmount", str(trial_mp)])
        run([OCEANFS_BIN, "drop", "trial6"])
        score += 10
        results.append(("6. Changes before the fork", "PASS", ""))
    except Exception as e:
        results.append(("6. Changes before the fork", "FAIL", str(e)))

    # Test 7: Snapshot timing
    try:
        run([OCEANFS_BIN, "fork", "main", "trial7"])
        # Mutate main AFTER fork returns and BEFORE trial7 is mounted!
        (work_mp / "route-note.txt").write_text("Try a different route\n")
        (work_mp / "README.md").write_text("mutated after fork\n")
        run([OCEANFS_BIN, "mount", "trial7", str(trial_mp)])
        assert not (trial_mp / "route-note.txt").exists(), "post-fork file leaked into branch!"
        assert (trial_mp / "README.md").read_text() == "modified before fork\n", "post-fork edit leaked!"
        score += 10
        results.append(("7. Snapshot timing", "PASS", ""))
    except Exception as e:
        results.append(("7. Snapshot timing", "FAIL", str(e)))

    # Test 8: Branch isolation
    try:
        (trial_mp / "branch_only.txt").write_text("only in branch\n")
        (trial_mp / "added_before.txt").write_text("modified in branch\n")
        (trial_mp / "config" / "shared.yaml").unlink()
        # Original main must be untouched
        assert not (work_mp / "branch_only.txt").exists()
        assert (work_mp / "added_before.txt").read_text() == "added before fork\n"
        assert (work_mp / "config" / "shared.yaml").read_text() == "lanes: 4\nspeed_limit: 60\n"
        score += 10
        results.append(("8. Branch isolation", "PASS", ""))
    except Exception as e:
        results.append(("8. Branch isolation", "FAIL", str(e)))

    # Test 9: Original project isolation
    try:
        (work_mp / "main_only_9.txt").write_text("only in main 9\n")
        (work_mp / "config" / "CaseFile.txt").write_text("main changed\n")
        (work_mp / "added_before.txt").unlink()
        # Mounted branch trial7 must be untouched
        assert not (trial_mp / "main_only_9.txt").exists()
        assert (trial_mp / "config" / "CaseFile.txt").read_text() == "upper\n"
        assert (trial_mp / "added_before.txt").read_text() == "modified in branch\n"
        score += 10
        results.append(("9. Original project isolation", "PASS", ""))
    except Exception as e:
        results.append(("9. Original project isolation", "FAIL", str(e)))

    # Test 10: Branch lifecycle
    try:
        run([OCEANFS_BIN, "unmount", str(trial_mp)])
        lst = parse_list_output(run([OCEANFS_BIN, "list"]).stdout)
        assert "trial7" in lst and lst["trial7"][0] == "unmounted"
        run([OCEANFS_BIN, "drop", "trial7"])
        lst = parse_list_output(run([OCEANFS_BIN, "list"]).stdout)
        assert "trial7" not in lst
        # Fork again: captures latest state of main
        run([OCEANFS_BIN, "fork", "main", "trial7"])
        run([OCEANFS_BIN, "mount", "trial7", str(trial_mp)])
        assert (trial_mp / "route-note.txt").read_text() == "Try a different route\n"
        assert (trial_mp / "main_only_9.txt").read_text() == "only in main 9\n"
        assert (trial_mp / "config" / "shared.yaml").read_text() == "lanes: 4\nspeed_limit: 60\n"
        assert not (trial_mp / "added_before.txt").exists()
        run([OCEANFS_BIN, "unmount", str(trial_mp)])
        run([OCEANFS_BIN, "drop", "trial7"])
        score += 10
        results.append(("10. Branch lifecycle", "PASS", ""))
    except Exception as e:
        results.append(("10. Branch lifecycle", "FAIL", str(e)))

    print("\n--- Functional Test Summary ---")
    for name, st, note in results:
        print(f"  [{st}] {name} {note}")
    print(f"Total Score: {score} / 100")
    return score, work_mp


def run_benchmarks(base: Path, work_mp: Path):
    print("\n=== Running 3 Performance Benchmarks ===")

    # Metric 1: Time to a usable branch (3 trials, median)
    branch_times = []
    fork_times = []
    mount_times = []
    read_times = []
    expected_readme = (work_mp / "README.md").read_text()
    for i in range(1, 4):
        bname = f"bench_b{i}"
        mp = base / f"bench_mp_{i}"
        t0 = time.perf_counter()
        run([OCEANFS_BIN, "fork", "main", bname])
        t1 = time.perf_counter()
        run([OCEANFS_BIN, "mount", bname, str(mp)])
        t2 = time.perf_counter()
        got = (mp / "README.md").read_text()
        t3 = time.perf_counter()
        assert got == expected_readme, f"wrong read on {bname}"
        branch_times.append(t3 - t0)
        fork_times.append(t1 - t0)
        mount_times.append(t2 - t1)
        read_times.append(t3 - t2)
        run([OCEANFS_BIN, "unmount", str(mp)])
        run([OCEANFS_BIN, "drop", bname])
    median_branch = statistics.median(branch_times)
    print(
        f"Metric 1 - Time to usable branch (3 trials): {[round(x*1000, 2) for x in branch_times]} ms "
        f"| Median: {median_branch*1000:.2f} ms "
        f"(median fork={statistics.median(fork_times)*1000:.2f}ms, "
        f"mount={statistics.median(mount_times)*1000:.2f}ms, "
        f"read={statistics.median(read_times)*1000:.2f}ms)",
        flush=True,
    )

    # Metric 2: Initialization time (fresh project ~20 MiB, 200 files)
    bench_src = base / "bench_import_src"
    bench_moved = base / "bench_import_moved"
    bench_mp = base / "bench_import_mp"
    bench_src.mkdir(parents=True)
    for d in range(10):
        dd = bench_src / f"dir_{d:02d}"
        dd.mkdir()
        for f in range(18):
            (dd / f"file_{f:02d}.txt").write_text(f"data {d}-{f}\n" * 100)
        # 2 MiB binary file per dir => 20 MiB total
        (dd / "blob.bin").write_bytes(os.urandom(2 * 1024 * 1024))
    manifest = build_manifest(bench_src)

    t0 = time.perf_counter()
    run([OCEANFS_BIN, "import", str(bench_src), "bench_init"])
    init_secs = time.perf_counter() - t0
    shutil.move(str(bench_src), str(bench_moved))
    run([OCEANFS_BIN, "mount", "bench_init", str(bench_mp)])
    verify_manifest(bench_mp, manifest)
    print(f"Metric 2 - Initialization time (~20 MiB, 190 files): {init_secs:.4f} s (validated OK)", flush=True)

    # Metric 3: Additional storage (before fork, after fork, after add/mod/del)
    s_before = query_storage_bytes()
    run([OCEANFS_BIN, "fork", "bench_init", "bench_storage_fork"])
    s_after_fork = query_storage_bytes()
    mp_st = base / "bench_storage_mp"
    run([OCEANFS_BIN, "mount", "bench_storage_fork", str(mp_st)])
    (mp_st / "new_file.bin").write_bytes(os.urandom(128 * 1024))
    (mp_st / "dir_00" / "file_00.txt").write_text("modified content\n")
    (mp_st / "dir_00" / "file_01.txt").unlink()
    run([OCEANFS_BIN, "unmount", str(mp_st)])
    s_after_ops = query_storage_bytes()
    print(
        f"Metric 3 - Storage (info_schema): before={s_before}, after_fork={s_after_fork} "
        f"(+{s_after_fork - s_before}), after_ops={s_after_ops} (+{s_after_ops - s_after_fork})",
        flush=True,
    )

    run([OCEANFS_BIN, "drop", "bench_storage_fork"])
    run([OCEANFS_BIN, "unmount", str(bench_mp)])
    run([OCEANFS_BIN, "drop", "bench_init"])


def main():
    bench_only = "--bench-only" in sys.argv
    cleanup_all_branches()
    with tempfile.TemporaryDirectory(prefix="oceanfs_eval_") as tmp:
        base = Path(tmp)
        try:
            if bench_only:
                src_dir = base / "bench_main_src"
                work_mp = base / "bench_main_mp"
                create_sample_project(src_dir)
                run([OCEANFS_BIN, "import", str(src_dir), "main"])
                run([OCEANFS_BIN, "mount", "main", str(work_mp)])
                run_benchmarks(base, work_mp)
                score = 100
            else:
                score, work_mp = run_functional_tests(base)
                if score == 100:
                    run_benchmarks(base, work_mp)
        finally:
            cleanup_all_branches()
    sys.exit(0 if score == 100 else 1)


if __name__ == "__main__":
    main()
