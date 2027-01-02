"""Exercise overlapping CLI forks and drops in a disposable Linux tenant."""

import statistics
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from blocks import query


def run(binary):
    base = f"fanout-{uuid4().hex}"
    source = Path(tempfile.mkdtemp())
    point = Path(tempfile.mkdtemp())
    print(f"workspace={base} source={source} mount={point}", flush=True)

    def cli(*args):
        subprocess.run([binary, *args], check=True, timeout=45, stderr=subprocess.PIPE)

    def row(sql):
        (result,) = query("OCEANFS_TENANT_SQL", sql)
        return result

    for i in range(520):
        (source / str(i)).write_bytes(bytes([i % 256]) * 4096)
    cli("import", source, base)
    (store,) = row(f"SELECT HEX(store_id) FROM oceanfs_catalog.volumes WHERE workspace='{base}'")
    store = f"{int(store, 16):032x}"
    db = f"ofs_v_{store}"

    def check(bindings):
        counts = row(f"""
            SELECT COUNT(*), COUNT(shared_layer), COUNT(head_layer),
                   (SELECT COUNT(*) FROM {db}.entries), (SELECT COUNT(*) FROM {db}.files)
            FROM oceanfs_catalog.volumes WHERE store_id=UNHEX('{store}')""")
        assert list(map(int, counts)) == [bindings, 0, 0, 520, 521], counts

    def fork(name):
        start = perf_counter()
        cli("fork", base, name)
        return (perf_counter() - start) * 1000

    winner = f"{base}-same"

    def compete(_):
        try:
            fork(winner)
        except subprocess.CalledProcessError as error:
            if b"1062" not in error.stderr:
                raise
            return False
        return True

    children = [f"{base}-{i}" for i in range(100)]
    with ThreadPoolExecutor(8) as pool:
        check(1)
        start = perf_counter()
        times = sorted(pool.map(fork, children))
        print(f"fork_s={perf_counter() - start:.3f} median_ms={statistics.median(times):.3f}"
              f" p95_ms={times[94]:.3f} max_ms={times[-1]:.3f}")
        check(101)
        winners = sum(pool.map(compete, range(8)))
        assert winners == 1
        check(102)
        cli("drop", base)
        check(101)
        start = perf_counter()
        list(pool.map(lambda name: cli("drop", name), children))
        print(f"drop_s={perf_counter() - start:.3f}")
        check(1)

    cli("mount", "--read-only", winner, point)
    try:
        assert len(list(point.iterdir())) == 520
        for file in source.iterdir():
            assert (point / file.name).read_bytes() == file.read_bytes()
    finally:
        cli("unmount", point)
    cli("drop", winner)
    for table in ["volumes", "stores"]:
        assert row(f"SELECT COUNT(*) FROM oceanfs_catalog.{table} WHERE store_id=UNHEX('{store}')") == ["0"]
    assert row(f"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{db}'") == ["0"]
    print("ok - last binding released the store")


if __name__ == "__main__":
    run(sys.argv[1])
