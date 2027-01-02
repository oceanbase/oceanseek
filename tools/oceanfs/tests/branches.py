#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Optional stress test. Requires PyMySQL for independent logical row counts."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
import statistics
import subprocess
import threading
import time
from unittest.mock import patch

import pymysql

from verify import Lab, check, fixture, manifest, millis, verify


def connection():
    return pymysql.connect(
        host=os.getenv('OCEANFS_HOST', '127.0.0.1'),
        port=int(os.getenv('OCEANFS_PORT', '2881')),
        user=os.getenv('OCEANFS_USER', 'root'),
        password=os.getenv('OCEANFS_PASSWORD', ''),
        database=os.environ['OCEANFS_DATABASE'],
    )


def inventory(prefix):
    with connection() as db, db.cursor() as cur:
        cur.execute('SELECT workspace FROM ofs_workspace WHERE name LIKE %s', (prefix + '%',))
        ids = [row[0] for row in cur.fetchall()]
        result = {'visible': len(ids)}
        for kind in ('edge', 'inode', 'block'):
            size = ',SUM(LENGTH(payload))' if kind == 'block' else ''
            cur.execute('SELECT COUNT(*)' + size + ' FROM ofs_' + kind + ' WHERE workspace IN %s', (ids,))
            row = cur.fetchone()
            result[kind] = row[0]
            if kind == 'block':
                result['payload'] = int(row[1])
        return result


def check_removed(ids):
    with connection() as db, db.cursor() as cur:
        for table in ('block', 'edge', 'inode', 'workspace'):
            cur.execute('SELECT COUNT(*) FROM ofs_' + table + ' WHERE workspace IN %s', (ids,))
            check(cur.fetchone() == (0,), 'successful drop left rows in ' + table)


def exercise(lab, burst=False):
    seed = lab.base / 'input'
    fixture(seed, 1989 if burst else 75)
    shared = (seed / 'roads/data').read_bytes()
    expected = manifest(seed)
    lab.import_project(seed, lab.prefix)
    seed.rename(lab.base / 'away')
    parent = lab.base / 'main'
    lab.mount(lab.prefix, parent)
    verify(parent, expected)
    before = inventory(lab.prefix)
    print('before', before)

    indices = range(100)
    names = [f'{lab.prefix}-{i}' for i in indices]
    paths = [lab.base / f'branch-{i}' for i in indices]
    offset = 65534 if burst else 65500

    def mount_and_read(i):
        lab.mount(names[i], paths[i])
        check((paths[i] / 'roads/data').read_bytes() == shared, 'snapshot changed')

    def patch_bytes(i):
        return (i + 1 if burst else i).to_bytes(4, 'big')

    def modify(i):
        with (paths[i] / 'roads/data').open('r+b', buffering=0) as f:
            check(os.pwrite(f.fileno(), patch_bytes(i), offset) == 4, 'short overwrite')
            if burst:
                os.fsync(f.fileno())
        (paths[i] / 'note').write_text(str(i))
        (paths[i] / 'script').unlink()

    def inspect(i):
        own = shared[:offset] + patch_bytes(i) + shared[offset + 4:]
        if burst:
            edited = expected.copy()
            del edited['script']
            edited['roads/data'] = ['file', len(own), hashlib.sha256(own).hexdigest(), False]
            note = str(i).encode()
            edited['note'] = ['file', len(note), hashlib.sha256(note).hexdigest(), False]
            verify(paths[i], edited)
            lab.unmount(paths[i])
            lab.mount(names[i], paths[i])
        check((paths[i] / 'roads/data').read_bytes() == own, 'overlap')
        check((paths[i] / 'note').read_text() == str(i) and not (paths[i] / 'script').exists(), 'leak')

    if burst:
        # Time all CLI clients from one common release through their own first correct read.
        for path in paths:
            path.mkdir()
        release = []
        gate = threading.Barrier(len(names), action=lambda: release.append(time.perf_counter_ns()), timeout=45)

        def launch(i):
            gate.wait()
            lab.fork(lab.prefix, names[i])
            mount_and_read(i)
            return millis(release[0])

        with ThreadPoolExecutor(max_workers=len(names)) as clients:
            elapsed = sorted(clients.map(launch, indices))
        print('100 clients, first read ms, median', statistics.median(elapsed), 'p95', elapsed[94], 'max', elapsed[-1])

    with ThreadPoolExecutor(max_workers=8) as pool:
        if not burst:
            start = time.perf_counter_ns()
            list(pool.map(lambda name: lab.fork(lab.prefix, name), names))
            print('100 forks, ms', millis(start))
            start = time.perf_counter_ns()
            list(pool.map(mount_and_read, indices))
            print('100 mounts and first reads, ms', millis(start))
        forked = inventory(lab.prefix)
        print('forked', forked)
        check(forked == {**before, 'visible': 101}, 'fork copied project rows')
        rows = lab.listed()
        check(all(rows[n]['mounted'] for n in [lab.prefix, *names]), 'missing mount')
        list(pool.map(modify, indices))
        after = inventory(lab.prefix)
        print('edited', after)
        extra = sum(4 + len(str(i)) for i in indices)
        check(after['payload'] - before['payload'] == extra, 'unexpected block growth')
        verify(parent, expected)
        if burst:
            with connection() as db, db.cursor() as cur:
                cur.execute('SELECT workspace FROM ofs_workspace WHERE name LIKE %s', (lab.prefix + '%',))
                ids = [row[0] for row in cur.fetchall()]
            check(len(ids) == 101, 'missing workspace')
            lab.unmount(parent)
            lab.drop(lab.prefix)
        list(pool.map(inspect, indices))
        list(pool.map(lab.unmount, paths))
        list(pool.map(lab.drop, names))
    if burst:
        check_removed(ids)
        print('100 edited manifests and remounts after parent drop, all workspace rows reclaimed')
    else:
        check(inventory(lab.prefix) == before, 'branch rows remain after drop')
        lab.unmount(parent)
        lab.drop(lab.prefix)


def race(lab, rounds):
    source = lab.base / 'race-source'
    source.mkdir()
    (source / 'marker').write_bytes(bytes(4096))
    name = lab.prefix + '-race'
    lab.import_project(source, name)
    parent = lab.base / 'race-parent'
    lab.mount(name, parent)

    with (parent / 'marker').open('r+b', buffering=0) as handle, ThreadPoolExecutor(8) as pool:
        def change(value):
            check(os.pwrite(handle.fileno(), bytes([value]) * 4096, 0) == 4096, 'short write')

        def fork_at_barrier(barrier, child):
            barrier.wait(timeout=30)
            lab.fork(name, child)

        def read_snapshot(child):
            target = lab.base / child
            lab.mount(child, target)
            data = (target / 'marker').read_bytes()
            check(len(data) == 4096 and len(set(data)) == 1 and data[0] <= 5, 'torn or late data')
            lab.unmount(target)

        def drop_at_barrier(barrier, child):
            barrier.wait(timeout=30)
            lab.drop(child)

        for standalone in (True, False):
            for i in range(rounds):
                children = [f'{name}-{i}-{n}' for n in range(6)]
                change(0)
                # Standalone forks exercise database row locks without
                # serialization in the parent's single-threaded request loop.
                with patch.dict(os.environ, **({'OCEANFS_NO_WARM': '1'} if standalone else {})):
                    gate = threading.Barrier(7)
                    jobs = [pool.submit(fork_at_barrier, gate, child) for child in children]
                    gate.wait(timeout=30)
                    for value in range(1, 6):
                        change(value)
                    for job in jobs:
                        job.result()
                change(230)
                list(pool.map(read_snapshot, children))
                gate = threading.Barrier(7)
                jobs = [pool.submit(drop_at_barrier, gate, child) for child in children]
                gate.wait(timeout=30)
                change(240)
                for job in jobs:
                    job.result()
            print('race snapshots', 6 * rounds, 'standalone forks', standalone)
    check((parent / 'marker').read_bytes() == bytes([240]) * 4096, 'lost parent write')


def check_sibling_drop(lab):
    source = lab.base / 'sibling-input'
    source.mkdir()
    (source / 'shared').write_bytes(b'original')
    parent, first, last = (lab.prefix + '-' + suffix for suffix in ('parent', 'first', 'last'))
    lab.import_project(source, parent)
    source.rename(lab.base / 'sibling-away')
    lab.fork(parent, last)
    # A parent write must also see the last committed fork while an
    # uncommitted deletion owns its leaf. A rollback keeps that fork live.
    mount = lab.base / 'sibling-parent'
    lab.mount(parent, mount)
    with connection() as db, db.cursor() as cur:
        db.begin()
        cur.execute('DELETE FROM ofs_workspace WHERE name=%s', (last,))
        check(cur.rowcount == 1, 'missing child')
        try:
            (mount / 'shared').write_bytes(b'modified')
        finally:
            db.rollback()
    check((mount / 'shared').read_bytes() == b'modified', 'lost parent write')
    lab.unmount(mount)
    lab.fork(parent, first)
    lab.drop(parent)
    # Reproduce a sibling drop that owns its leaf but hasn't yet locked
    # the hidden parent. The other drop must see the committed sibling
    # without waiting for that same leaf while holding the parent.
    with connection() as db, db.cursor() as cur:
        db.begin()
        cur.execute('DELETE FROM ofs_workspace WHERE name=%s', (last,))
        check(cur.rowcount == 1, 'sibling not found')
        try:
            lab.drop(first)
        finally:
            db.rollback()
    point = lab.base / 'survivor'
    lab.mount(last, point)
    check((point / 'shared').read_bytes() == b'original', 'reclaimed a live ancestor')
    lab.unmount(point)
    lab.drop(last)
    print('sibling drop and ancestor retention passed')


def check_drop_rollback(lab):
    # More than two DELETE batches. Hold a row in the last data table so
    # the first drop fails after it has already removed blocks and edges.
    source = lab.base / 'drop-input'
    source.mkdir()
    for i in range(4097):
        (source / str(i)).write_bytes(i.to_bytes(4, 'big'))
    expected = manifest(source)
    name = lab.prefix + '-drop'
    lab.import_project(source, name)
    source.rename(lab.base / 'drop-away')
    before = inventory(name)
    with connection() as db, db.cursor() as cur:
        cur.execute('SELECT workspace FROM ofs_workspace WHERE name=%s', (name,))
        (workspace,) = cur.fetchone()
        db.begin()
        cur.execute('UPDATE ofs_inode SET mtime_ns=mtime_ns+1 WHERE workspace=%s AND inode=1', (workspace,))
        check(cur.rowcount == 1, 'missing root inode')
        result = subprocess.run([lab.binary, 'drop', name], capture_output=True, text=True, timeout=75)
        db.rollback()
        if result.returncode == 0:
            lab.owned.remove(name)
            raise AssertionError('drop ignored the locked root inode')
        check('OceanSeek error' in result.stderr, result.stderr)
    check(inventory(name) == before, 'failed drop changed the workspace')
    point = lab.base / 'drop-retry'
    lab.mount(name, point)
    verify(point, expected)
    lab.unmount(point)
    lab.drop(name)
    check_removed([workspace])
    print('drop rollback and retry', len(expected), 'entries')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('binary')
    parser.add_argument('--burst', action='store_true', help='release 100 CLI clients together on 2,000 files')
    parser.add_argument('--race-rounds', type=int, default=0)
    parser.add_argument('--check-drop', action='store_true')
    args = parser.parse_args()
    lab = Lab(args.binary)
    try:
        exercise(lab, args.burst)
        if args.race_rounds > 0:
            race(lab, args.race_rounds)
        if args.check_drop:
            check_sibling_drop(lab)
            check_drop_rollback(lab)
    finally:
        lab.cleanup()
    print('PASS')
