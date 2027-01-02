#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Three independent forks of a verified read-only input. Use a fresh database."""

import argparse
import hashlib
import json
import os
import statistics
import time

from verify import Lab, check, fixture, manifest, millis, verify


def run(lab, count):
    source, parent = lab.base / 'input', lab.base / 'parent'
    fixture(source, count - 11)
    for path in [*source.rglob('*'), source]:
        if not path.is_symlink():
            path.chmod(0o555 if path.is_dir() or path.stat().st_mode & 0o111 else 0o444)
    expected = manifest(source)
    files = [row for row in expected.values() if row[0] == 'file']
    check(len(files) == count, 'incorrect fixture size')
    data = (source / 'roads/data').read_bytes()
    print('files', count, 'entries', len(expected), 'bytes', sum(row[1] for row in files))
    print('manifest', hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest())

    start = time.perf_counter_ns()
    lab.import_project(source, lab.prefix)
    imported = millis(start)
    source.rename(lab.base / 'offline')
    lab.mount(lab.prefix, parent)
    verify(parent, expected)
    print('import_ms', imported)

    times = []
    for i in range(3):
        child = f'{lab.prefix}-trial-{i}'
        point = lab.base / f'branch-{i}'
        point.mkdir()
        start = time.perf_counter_ns()
        lab.fork(lab.prefix, child)
        fork = millis(start)
        lab.run('mount', child, point)
        lab.active.add(point)
        mounted = millis(start)
        check((point / 'roads/data').read_bytes() == data, 'first read')
        total = millis(start)
        check(os.path.ismount(point), 'missing kernel mount')
        verify(point, expected)
        lab.unmount(point)
        times.append(total)
        print('trial', i + 1, 'cumulative_ms', fork, mounted, total)

    # Outside the timed interval, change the parent before mounting a fourth
    # child. Neither cached reads nor a fresh SQL lookup may see later edits.
    child = lab.prefix + '-dirty'
    lab.fork(lab.prefix, child)
    (parent / 'later').write_bytes(b'after')
    with (parent / 'roads/data').open('r+b', buffering=0) as stream:
        check(os.pwrite(stream.fileno(), b'parent', 65532) == 6, 'short parent write')
    (parent / 'empty').unlink()
    point = lab.base / 'after'
    lab.mount(child, point)
    check((point / 'roads/data').read_bytes() == data, 'parent overwrite leaked')
    check((point / 'empty').exists() and not (point / 'later').exists(), 'parent entry leaked')
    (point / 'config').unlink()
    check((parent / 'config').read_bytes() == b'\0route\xff', 'child deletion leaked')
    lab.unmount(point)
    print('fork_mount_read_ms', times, 'median', statistics.median(times))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('binary')
    parser.add_argument('--files', type=int, default=2000, help='total regular files, minimum 11')
    args = parser.parse_args()
    if args.files < 11:
        parser.error('--files must be at least 11')
    lab = Lab(args.binary)
    try:
        run(lab, args.files)
    finally:
        for root in (lab.base / 'input', lab.base / 'offline'):
            if root.is_dir():
                for directory, _, _ in os.walk(root):
                    os.chmod(directory, 0o700)
        lab.cleanup()
    print('PASS')
