#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Optional stress test. Requires PyMySQL for independent logical row counts."""

from concurrent.futures import ThreadPoolExecutor
import os
import sys
import time

import pymysql

from verify import Lab, check, fixture, manifest, millis, verify


def inventory(prefix):
    with (
        pymysql.connect(
            host=os.getenv('OCEANFS_HOST', '127.0.0.1'),
            port=int(os.getenv('OCEANFS_PORT', '2881')),
            user=os.getenv('OCEANFS_USER', 'root'),
            password=os.getenv('OCEANFS_PASSWORD', ''),
            database=os.environ['OCEANFS_DATABASE'],
        ) as db,
        db.cursor() as cur,
    ):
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


def exercise(lab):
    seed = lab.base / 'input'
    fixture(seed, 75)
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

    def mount_and_read(i):
        lab.mount(names[i], paths[i])
        check((paths[i] / 'roads/data').read_bytes() == shared, 'snapshot changed')

    def modify(i):
        with (paths[i] / 'roads/data').open('r+b') as f:
            f.seek(65500)
            f.write(i.to_bytes(4, 'big'))
        (paths[i] / 'note').write_text(str(i))
        (paths[i] / 'script').unlink()

    def inspect(i):
        data = (paths[i] / 'roads/data').read_bytes()
        check(data == shared[:65500] + i.to_bytes(4, 'big') + shared[65504:], 'overlap')
        check((paths[i] / 'note').read_text() == str(i) and not (paths[i] / 'script').exists(), 'leak')

    with ThreadPoolExecutor(max_workers=8) as pool:
        start = time.perf_counter_ns()
        list(pool.map(lambda name: lab.fork(lab.prefix, name), names))
        print('100 forks, ms', millis(start))
        forked = inventory(lab.prefix)
        print('forked', forked)
        check(forked == {**before, 'visible': 101}, 'fork copied project rows')
        start = time.perf_counter_ns()
        list(pool.map(mount_and_read, indices))
        print('100 mounts and first reads, ms', millis(start))
        rows = lab.listed()
        check(all(rows[n]['mounted'] for n in [lab.prefix, *names]), 'missing mount')
        list(pool.map(modify, indices))
        list(pool.map(inspect, indices))
        after = inventory(lab.prefix)
        print('edited', after)
        extra = sum(65536 + len(str(i)) for i in indices)
        check(after['payload'] - before['payload'] == extra, 'unexpected block growth')
        verify(parent, expected)
        list(pool.map(lab.unmount, paths))
        list(pool.map(lab.drop, names))
    check(inventory(lab.prefix) == before, 'branch rows remain after drop')


if __name__ == '__main__':
    lab = Lab(sys.argv[1])
    try:
        exercise(lab)
    finally:
        lab.cleanup()
    print('PASS')
