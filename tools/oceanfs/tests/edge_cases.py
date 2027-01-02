#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Additional fault, snapshot and file-descriptor checks for a local Linux host."""

from concurrent.futures import ThreadPoolExecutor
import os
import random
import sys
import threading

from verify import Lab, check, fixture


def invalid_inputs(lab, name, seed, parent):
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


def main():
    lab = Lab(sys.argv[1])
    try:
        seed, parent = lab.base / 'input', lab.base / 'parent'
        fixture(seed, 0)
        name = lab.prefix
        lab.import_project(seed, name)
        lab.mount(name, parent)
        invalid_inputs(lab, name, seed, parent)
        print('negative and concurrent mount checks passed')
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
