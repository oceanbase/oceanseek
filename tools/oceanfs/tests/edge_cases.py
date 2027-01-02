#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Additional fault, snapshot and file-descriptor checks for a local Linux host."""

from concurrent.futures import ThreadPoolExecutor
import os
import random
import subprocess
import sys
import threading
from unittest.mock import patch

from verify import Lab, check, fixture


def unattended_mount(lab, name, parent):
    # Exercise the standalone daemon's readiness pipe with all standard
    # streams closed. A real open file must still prevent unmount.
    with patch.dict(os.environ, OCEANFS_NO_WARM='1'):
        try:
            subprocess.run(
                ['sh', '-c', 'exec "$@" 0<&- 1>&- 2>&-', 'sh', lab.binary, 'mount', name, parent],
                check=True, timeout=20,
            )
        finally:
            if os.path.ismount(parent):
                lab.active.add(parent)
    check(parent in lab.active, 'mount returned without a live filesystem')
    with (parent / 'config').open('rb') as handle:
        lab.run('unmount', parent, fail=True)
        check(os.path.ismount(parent) and handle.read() == b'\0route\xff', 'busy mount detached')
    lab.unmount(parent)


def invalid_inputs(lab, name, seed, parent):
    if os.environ.get('OCEANFS_HOST') == 'localhost' and os.environ.get('MYSQL_UNIX_PORT'):
        # A live daemon for the original endpoint must not service a request
        # addressed to a different local socket with the same database name.
        alternate = name + '-wrong-server'
        with patch.dict(os.environ, MYSQL_UNIX_PORT=str(lab.base / 'missing.sock')):
            lab.run('fork', name, alternate, fail=True)
        check(alternate not in lab.listed(), 'fork reached the wrong server')
        print('local socket isolation passed')
    (seed / 'starter').write_bytes(b'changed after import')
    lab.run('import', seed, name, fail=True)
    lab.run('fork', name, name, fail=True)
    lab.run('fork', 'invalid/name', name + '-missing', fail=True)
    lab.run('mount', name, lab.base / 'duplicate', fail=True)
    lab.run('drop', name, fail=True)
    lab.run('unmount', seed, fail=True)
    hidden = name + '-bad'
    os.mkfifo(seed / 'fifo')
    lab.run('import', seed, hidden, fail=True)
    check(hidden not in lab.listed(), 'partially imported FIFO tree was published')
    lab.fork(name, hidden)
    lab.run('mount', hidden, seed, fail=True)
    lab.run('mount', hidden, parent, fail=True)
    check(not (parent / 'starter').exists(), 'modified by failed import')
    lab.drop(hidden)


def edits(parent):
    src = parent / 'roads/data'
    dst = parent / 'old'
    with src.open('rb') as handle:
        src.rename(dst)
        original = dst.read_bytes()
        dst.unlink()
        dst.write_bytes(b'new inode')
        check(handle.read() == original, 'unlink invalidated a descriptor')
    temp = parent / 'temp'
    temp.write_bytes(b'replace')
    with dst.open('rb') as handle:
        os.replace(temp, dst)
        check(handle.read() == b'new inode' and dst.read_bytes() == b'replace', 'atomic rename')
    folder = parent / 'roads'
    folder.rename(parent / 'moved')
    (parent / 'moved' / 'side road').rename(parent / 'sibling')
    check((parent / 'sibling').read_bytes() == b'side', 'cross-directory rename')
    with dst.open('ab') as out:
        out.write(b'd')
        out.flush()
        os.fsync(out.fileno())
    check(dst.read_bytes() == b'replaced', 'append')
    dst.chmod(0o700)
    check(dst.stat().st_mode & 0o777 == 0o700, 'chmod')
    (parent / 'newlink').symlink_to('old')
    check((parent / 'newlink').read_bytes() == b'replaced', 'symlink')


def sparse_and_partial(path):
    # Compare operations on inherited blocks with a dense bytearray oracle.
    rng = random.Random(65536)
    expected = bytearray(path.read_bytes())
    with path.open('r+b', buffering=0) as out:
        for i in range(60):
            pos = rng.choice([0, 65535, 65536, 65537, rng.randrange(360000)])
            if i % 3 == 0:
                out.truncate(pos)
                del expected[pos:]
                expected.extend(bytes(pos - len(expected)))
            else:
                data = rng.randbytes(rng.randrange(1, 90000))
                out.seek(pos)
                check(out.write(data) == len(data), 'short write')
                expected.extend(bytes(max(0, pos - len(expected))))
                expected[pos : pos + len(data)] = data
            out.seek(0)
            check(out.read() == expected, f'mismatch at operation {i}')
        far = 2**33 + 88
        out.seek(far)
        out.write(b'X')
        out.seek(far - 5)
        check(out.read() == b'\0' * 5 + b'X', 'large sparse hole')
        out.truncate(1)
        out.truncate(far + 1)
        out.seek(far - 5)
        check(out.read() == bytes(6), 'sparse data reappeared')


def simultaneous(lab, path, name):
    # A single 4096-byte request is one transaction. Races can produce
    # either version at fork, never mixed bytes or later writes.
    start = threading.Barrier(2)

    def update():
        with path.open('r+b', buffering=0) as out:
            start.wait()
            for i in range(1, 21):
                check(os.pwrite(out.fileno(), bytes([i]) * 4096, 0) == 4096, 'pwrite')

    path.write_bytes(bytes(4096))
    child = name + '-raced'
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(update)
        start.wait()
        lab.fork(name, child)
        writer.result()
    path.write_bytes(b'after')
    trial = lab.base / 'race'
    lab.mount(child, trial)
    data = (trial / path.name).read_bytes()
    check(len(data) == 4096 and data[0] <= 20 and len(set(data)) == 1, 'torn snapshot')
    lab.unmount(trial)
    lab.drop(child)


def snapshot_cache(lab, parent, name, expected):
    child = name + '-cached'
    trial = lab.base / 'cached'
    data = parent / 'roads/data'
    check(data.read_bytes() == expected, 'parent warm-up')
    with data.open('r+b', buffering=0) as handle:
        lab.fork(name, child)
        os.pwrite(handle.fileno(), b'after', 65534)
        data.rename(parent / 'moved')
        data.write_bytes(b'reused path')
        lab.mount(child, trial)
        check((trial / 'roads/data').read_bytes() == expected, 'parent changed the fork')
        check(not (trial / 'moved').exists(), 'rename crossed the snapshot')
        lab.unmount(trial)
        lab.drop(child)
    data.unlink()
    (parent / 'moved').rename(data)

    # A standalone mount may write a pending child before the next warm mount.
    before = data.read_bytes()
    lab.fork(name, child)
    with patch.dict(os.environ, OCEANFS_NO_WARM='1'):
        lab.mount(child, trial)
        with (trial / 'roads/data').open('r+b', buffering=0) as out:
            os.pwrite(out.fileno(), b'cold', 100)
        lab.unmount(trial)
    lab.mount(child, trial)
    check((trial / 'roads/data').read_bytes() == before[:100] + b'cold' + before[104:], 'stale mount')
    lab.unmount(trial)
    lab.drop(child)

    # The name can even refer to a different identity by mount time.
    lab.fork(name, child)
    lab.drop(child)
    with data.open('r+b', buffering=0) as out:
        os.pwrite(out.fileno(), b'latest', 1)
    with patch.dict(os.environ, OCEANFS_NO_WARM='1'):
        lab.fork(name, child)
    lab.mount(child, trial)
    check((trial / 'roads/data').read_bytes() == data.read_bytes(), 'reused cached name')
    lab.unmount(trial)
    lab.drop(child)
    data.write_bytes(expected)


def deep_edits(lab, source, expected):
    previous = source
    path = lab.base / 'chain'
    model = bytearray(expected)
    for i in range(12):
        name = f'{source}-depth-{i}'
        lab.fork(previous, name)
        if previous != source:
            lab.drop(previous)
        lab.mount(name, path)
        data = path / 'roads/data'
        check(data.read_bytes() == model, 'lost ancestor edits')
        with data.open('r+b', buffering=0) as f:
            for pos in (0, 1024 + i, 17, 65532, 65535, 131072 + i):
                change = bytes([32 + i]) * 9
                check(os.pwrite(f.fileno(), change, pos) == len(change), 'short write')
                model[pos:pos + len(change)] = change
            if i in (3, 7):
                end = 65536 + (i - 3)
                f.truncate(end)
                f.truncate(len(model))
                model[end:] = bytes(len(model) - end)
        check(data.read_bytes() == model, 'partial writes or truncation')
        lab.unmount(path)
        previous = name
    with patch.dict(os.environ, OCEANFS_NO_WARM='1'):
        lab.mount(previous, path)
        check((path / 'roads/data').read_bytes() == model, 'cold read after dropping ancestors')
        lab.unmount(path)
    lab.drop(previous)


def main():
    lab = Lab(sys.argv[1])
    try:
        seed, parent = lab.base / 'input', lab.base / 'parent'
        fixture(seed, 0)
        name = lab.prefix
        lab.import_project(seed, name)
        unattended_mount(lab, name, parent)
        lab.mount(name, parent)
        invalid_inputs(lab, name, seed, parent)
        print('negative and concurrent mount checks passed')
        expected = (seed / 'roads/data').read_bytes()
        snapshot_cache(lab, parent, name, expected)
        deep_edits(lab, name, expected)
        print('cache invalidation, cold writes and 12 generations of byte patches passed')
        child, grandchild = name + '-c', name + '-g'
        lab.fork(name, child)
        point = lab.base / 'child'
        lab.mount(child, point)
        sparse_and_partial(point / 'roads/data')
        check((parent / 'roads/data').read_bytes() == (seed / 'roads/data').read_bytes(), 'parent changed')
        print('60 differential operations and sparse offsets passed')
        (point / 'preserved').write_bytes(b'from child')
        lab.fork(child, grandchild)
        (point / 'preserved').unlink()
        lab.unmount(point)
        lab.drop(child)
        edits(parent)
        simultaneous(lab, parent / 'concurrent', name)
        print('open handles, rename, append and racing write passed')
        lab.unmount(parent)
        lab.drop(name)
        replacement = lab.base / 'replacement'
        replacement.mkdir()
        lab.import_project(replacement, name)
        lab.mount(grandchild, point)
        check((point / 'preserved').read_bytes() == b'from child', 'lost deleted ancestor')
        check((point / 'config').read_bytes() == b'\0route\xff', 'name reuse changed an ancestor')
        print('nested fork, dropped ancestors and name reuse passed')
    finally:
        lab.cleanup()
    print('PASS')


if __name__ == '__main__':
    main()
