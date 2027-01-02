#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Black-box OceanFS checks. Uses only fresh workspace names and temporary fixtures."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import shutil
import stat
import statistics
import subprocess
import tempfile
import time


def check(ok, what):
    if not ok:
        raise AssertionError(what)


def manifest(root):
    result = {}
    for path in root.rglob('*'):
        key = str(path.relative_to(root))
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            result[key] = ['link', os.readlink(path)]
        elif stat.S_ISDIR(mode):
            result[key] = ['dir']
        elif stat.S_ISREG(mode):
            with path.open('rb') as stream:
                digest = hashlib.sha256()
                for block in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(block)
            result[key] = ['file', path.stat().st_size, digest.hexdigest(), bool(mode & 0o111)]
        else:
            raise AssertionError('unexpected file type')
    return result


def verify(root, expected):
    actual = manifest(root)
    mismatch = [k for k in actual.keys() | expected.keys() if actual.get(k) != expected.get(k)]
    check(not mismatch, f'manifest differs at {mismatch[:5]}')


def fixture(root, files):
    rng = random.Random(15)
    root.mkdir()
    (root / 'config').write_bytes(b'\x00route\xff')
    (root / 'empty').touch()
    (root / 'script').write_bytes(b'#!/bin/sh\nexit 0\n')
    (root / 'script').chmod(0o755)
    (root / 'roads' / '.hidden').mkdir(parents=True)
    (root / 'roads' / 'data').write_bytes(rng.randbytes(262151))
    (root / 'roads' / 'side road').write_bytes(b'side')
    (root / 'link').symlink_to('roads/data')
    (root / 'dangling').symlink_to('missing')
    for name in ("quote'\\line\nend", '地图.bin', 'Z', 'z', 'a' * 255, os.fsdecode(b'raw\xff')):
        (root / name).write_bytes(os.fsencode(name))
    for i in range(files):
        folder = root / 'batch' / str(i // 100)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / str(i)).write_bytes(rng.randbytes(8192 if i % 7 else 98307))


def millis(start):
    return round((time.perf_counter_ns() - start) / 1_000_000, 2)


class Lab:
    def __init__(self, binary):
        self.binary = Path(binary).resolve(strict=True)
        self.base = Path(tempfile.mkdtemp(prefix='oceanfs-')).resolve()
        self.prefix = 'test-' + secrets.token_hex(8)
        self.owned = []
        self.active = set()

    def run(self, *args, fail=False):
        proc = subprocess.run([self.binary, *args], text=True, capture_output=True)
        if fail:
            check(proc.returncode != 0, f'unexpected success: {args}')
        elif proc.returncode:
            raise RuntimeError(f'{args}: {proc.stderr}')
        return proc.stdout

    def import_project(self, source, name):
        self.run('import', source, name)
        self.owned.append(name)

    def fork(self, source, name):
        self.run('fork', source, name)
        self.owned.append(name)

    def mount(self, name, path):
        self.run('mount', name, path)
        self.active.add(path)
        check(os.path.ismount(path), 'mount did not return a live filesystem')

    def unmount(self, path):
        self.run('unmount', path)
        self.active.remove(path)
        check(not os.path.ismount(path), 'unmount left a mount point')

    def drop(self, name):
        check(name in self.owned, 'unexpected drop')
        self.run('drop', name)
        self.owned.remove(name)

    def listed(self):
        rows = json.loads(self.run('list'))
        return {x['name']: x for x in rows}

    def status(self, name, path=None):
        record = self.listed()[name]
        check(record['mounted'] is bool(path), 'incorrect mount state')
        check(record['mountpoint'] == (str(path) if path else None), 'incorrect mount path')

    def cleanup(self):
        for path in list(self.active):
            self.unmount(path)
        for name in reversed(self.owned.copy()):
            self.drop(name)
        shutil.rmtree(self.base)


def functional(lab, source, expected):
    main = lab.prefix
    parent, branch = lab.base / 'work space', lab.base / 'test "fork"'
    start = time.perf_counter_ns()
    lab.import_project(source, main)
    elapsed = millis(start)
    source.rename(lab.base / 'offline')
    lab.mount(main, parent)
    lab.status(main, parent)
    verify(parent, expected)
    print('01 import integrity', len(expected), 'entries, import_ms', elapsed)
    (parent / 'new').write_bytes(b'persist')
    lab.unmount(parent)
    lab.status(main)
    parent = lab.base / 'remounted'
    lab.mount(main, parent)
    check((parent / 'new').read_bytes() == b'persist', 'missing write after remount')
    (parent / 'new').unlink()
    verify(parent, expected)
    print('02 persistent remount')
    (parent / 'dir').mkdir()
    binary = parent / 'dir' / 'blob'
    for data in [random.Random(42).randbytes(200199), b'\0\xff\0']:
        binary.write_bytes(data)
        check(binary.read_bytes() == data, 'binary overwrite')
    print('03 binary overwrite')
    empty = parent / 'dir' / 'zero'
    empty.touch()
    check(empty.stat().st_size == 0 and empty.read_bytes() == b'', 'not empty')
    empty.unlink()
    check('zero' not in os.listdir(empty.parent), 'still listed')
    try:
        empty.read_bytes()
    except FileNotFoundError:
        pass
    else:
        raise AssertionError('still readable')
    binary.unlink()
    (parent / 'dir').rmdir()
    print('04 empty file lifecycle')
    trial = main + '-trial'
    lab.fork(main, trial)
    lab.status(main, parent)
    lab.status(trial)
    lab.mount(trial, branch)
    lab.status(trial, branch)
    verify(branch, expected)
    lab.unmount(branch)
    lab.drop(trial)
    print('05 initial fork')
    (parent / 'added').write_bytes(b'new')
    (parent / 'config').write_bytes(b'changed')
    (parent / 'empty').unlink()
    saved = manifest(parent)
    lab.fork(main, trial)
    (parent / 'later').write_bytes(b'later')
    (parent / 'added').unlink()
    (parent / 'config').write_bytes(b'later')
    lab.mount(trial, branch)
    verify(branch, saved)
    print('06 pre-fork edits')
    print('07 fork-time snapshot')
    original = manifest(parent)
    (branch / 'different').touch()
    (branch / 'link').write_bytes(b'short')
    check((branch / 'roads/data').read_bytes() == b'short', 'link did not truncate target')
    (branch / 'added').unlink()
    verify(parent, original)
    print('08 child isolation')
    snapshot = manifest(branch)
    (parent / 'original').touch()
    (parent / 'config').write_bytes(b'original')
    (parent / 'later').unlink()
    verify(branch, snapshot)
    print('09 parent isolation')
    lab.unmount(branch)
    lab.mount(trial, branch)
    verify(branch, snapshot)
    lab.unmount(branch)
    lab.drop(trial)
    check(trial not in lab.listed(), 'dropped workspace visible')
    lab.fork(main, trial)
    lab.mount(trial, branch)
    verify(branch, manifest(parent))
    lab.unmount(branch)
    lab.drop(trial)
    print('10 unmount, drop, fork with same name')
    return parent


def benchmark(lab, parent):
    times = []
    data = (parent / 'roads/data').read_bytes()
    expected = manifest(parent)
    for i in range(3):
        point = lab.base / f'mount-{i}'
        point.mkdir()
        name = lab.prefix + f'-bench-{i}'
        start = time.perf_counter_ns()
        lab.fork(lab.prefix, name)
        lab.mount(name, point)
        check((point / 'roads/data').read_bytes() == data, 'first read')
        times.append(millis(start))
        verify(point, expected)
        lab.unmount(point)
    print('fork_mount_read_ms', times, 'median', statistics.median(times))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary')
    parser.add_argument('--files', type=int, default=0, help='additional generated files')
    args = parser.parse_args()
    lab = Lab(args.binary)
    try:
        source = lab.base / 'input'
        fixture(source, args.files)
        parent = functional(lab, source, manifest(source))
        benchmark(lab, parent)
    finally:
        lab.cleanup()
    print('PASS')


if __name__ == '__main__':
    main()
