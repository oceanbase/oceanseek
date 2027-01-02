#!/usr/bin/env python3
"""Inspect a benchmark store, optionally including one observer and user LS."""

import ipaddress
import json
import os
import re
import subprocess
import sys


def query(client, sql):
    # Clients are executables accepting one SQL argument and returning TSV.
    result = subprocess.check_output([os.environ[client], sql], text=True)
    return [row.split("\t") for row in result.splitlines()]


def store(name):
    if not re.fullmatch(r"ofs-bench-[a-z0-9_]+", name):
        raise ValueError("expected a generated benchmark name")
    names = [name] + [f"{name}-{index}" for index in range(3)]
    workspaces = ",".join(f"'{item}'" for item in names)
    volumes = query(
        "OCEANFS_TENANT_SQL",
        f"""
        SELECT effective_tenant_id(), LOWER(HEX(store_id)), workspace
        FROM oceanfs_catalog.volumes WHERE workspace IN ({workspaces})""",
    )
    if {row[2] for row in volumes} not in ({name}, set(names)):
        raise ValueError("expected the base or all four published volumes")
    stores = {(int(t), int(v, 16)) for t, v, _ in volumes}
    if len(stores) != 1:
        raise ValueError("expected a single shared store")
    tenant, store_id = stores.pop()
    return tenant, f"ofs_v_{store_id:032x}", len(volumes)


def sample(stage, name):
    _, db, count = store(name)
    if count != (1 if stage == "before" else 4):
        raise ValueError("unexpected workspace count")
    rows = query(
        "OCEANFS_TENANT_SQL",
        f"""
        SELECT (SELECT COUNT(*) FROM {db}.entries WHERE layer_id=0),
               (SELECT COUNT(*) FROM {db}.files WHERE layer_id=0),
               (SELECT COUNT(*) FROM {db}.entries WHERE layer_id<>0),
               (SELECT COUNT(*) FROM {db}.files WHERE layer_id<>0)""",
    )
    entries, files, delta_entries, delta_files = map(int, rows[0])
    if stage != "edited" and (delta_entries or delta_files):
        raise ValueError("clean fork wrote data rows")
    return dict(stage=stage, workspaces=count, store=db, root_entries=entries,
                root_files=files, delta_entries=delta_entries, delta_files=delta_files)


def inventory(name, observer, port, ls):
    tenant, db, count = store(name)
    tablets = query(
        "OCEANFS_SYS_SQL",
        f"""
        SELECT t.tablet_id FROM oceanbase.__all_virtual_table t
        JOIN oceanbase.__all_virtual_database d USING (tenant_id, database_id)
        WHERE t.tenant_id={tenant} AND d.database_name='{db}'""",
    )
    ids = {int(tablet) for tablet, in tablets}
    if len(ids) != 4 or 0 in ids:
        raise ValueError("expected entries, files and both LOB tablets in one store")
    rows = query(
        "OCEANFS_SYS_SQL",
        f"""
        SELECT /*+ query_timeout(120000000) */ tablet_id, macro_block_id, occupy_size
        FROM oceanbase.__all_virtual_tablet_sstable_macro_info
        WHERE svr_ip='{ipaddress.ip_address(observer)}' AND svr_port={int(port)}
        AND tenant_id={tenant} AND ls_id={int(ls)}
        AND tablet_id IN ({",".join(map(str, ids))})""",
    )
    sizes = {}
    total = 0
    seen = set()
    for tablet, block, size in rows:
        size = int(size)
        if not block.startswith("{[") or sizes.setdefault(block, size) != size:
            raise ValueError("missing or inconsistent physical block identity")
        seen.add(int(tablet))
        total += size
    if seen != ids or not total:
        raise ValueError(
            "incomplete SSTable coverage, check flush, observer and LS"
        )
    return {
        "workspaces": count,
        "store": db,
        "references": len(rows),
        "blocks": len(sizes),
        "referenced_bytes": total,
        "unique_bytes": sum(sizes.values()),
    }


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] in ("before", "forked", "edited"):
        print(json.dumps(sample(*sys.argv[1:])))
    else:
        print(json.dumps(inventory(*sys.argv[1:])))
