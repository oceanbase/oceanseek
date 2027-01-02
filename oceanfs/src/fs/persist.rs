use crate::db::{self, now_secs, ChunkHash, ZERO_CHUNK_HASH};
use crate::import::{encode_manifest, CHUNK_SIZE, INLINE_THRESHOLD};
use anyhow::Result;
use libc::EIO;
use mysql::prelude::*;
use mysql::{params, Params, PooledConn, Value};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as FmtWrite;
use std::sync::Arc;

use super::cache::{CachedInode, SharedReadCache};
use super::runtime::{write_pending_meta_in_tx, DirtyFile, PendingMetaBatch};

pub(super) fn fetch_chunks_by_hashes(
    conn: &mut PooledConn,
    chunk_hashes: &[ChunkHash],
) -> Result<HashMap<ChunkHash, Vec<u8>>, i32> {
    let mut out = HashMap::new();
    if chunk_hashes.is_empty() {
        return Ok(out);
    }
    let mut unique: Vec<ChunkHash> = chunk_hashes.to_vec();
    unique.sort_unstable();
    unique.dedup();
    for batch in unique.chunks(64) {
        let mut sql = String::with_capacity(64 + batch.len() * 35);
        sql.push_str("SELECT chunk_hash, data FROM blob_chunks WHERE chunk_hash IN (");
        for (i, h) in batch.iter().enumerate() {
            if i > 0 {
                sql.push(',');
            }
            db::append_hex_bytes(&mut sql, h);
        }
        sql.push(')');
        let rows: Vec<(Vec<u8>, Vec<u8>)> = conn.query(&sql).map_err(|_| EIO)?;
        for (raw_h, stored) in rows {
            if let Ok(h) = raw_h.try_into() {
                let data = db::decompress_payload(&stored).map_err(|_| EIO)?;
                out.insert(h, data);
            }
        }
    }
    Ok(out)
}

pub(super) fn truncate_dirty_file(
    conn: &mut PooledConn,
    shared_cache: &SharedReadCache,
    df: &mut DirtyFile,
    new_size: u64,
) -> Result<(), i32> {
    let old_size = df.meta.size;
    if new_size == 0 {
        for &h in &df.base_manifest {
            if h != ZERO_CHUNK_HASH {
                df.pending_replaced_hashes.push(h);
            }
        }
        df.base_manifest.clear();
        df.dirty_chunks.clear();
        df.meta.size = 0;
        df.meta.blob_id = 0;
        return Ok(());
    }
    if new_size < old_size {
        let new_num_chunks = ((new_size as usize) + CHUNK_SIZE - 1) / CHUNK_SIZE;
        df.dirty_chunks
            .retain(|&cidx, _| (cidx as usize) < new_num_chunks);
        if df.base_manifest.len() > new_num_chunks {
            for &h in &df.base_manifest[new_num_chunks..] {
                if h != ZERO_CHUNK_HASH {
                    df.pending_replaced_hashes.push(h);
                }
            }
            df.base_manifest.truncate(new_num_chunks);
        }
        let last_cidx = (new_num_chunks - 1) as u32;
        let last_len = (new_size as usize) - (last_cidx as usize) * CHUNK_SIZE;
        if let Some(buf) = df.dirty_chunks.get_mut(&last_cidx) {
            if buf.len() > last_len {
                buf.truncate(last_len);
            }
        } else if last_len < CHUNK_SIZE {
            let h = df
                .base_manifest
                .get(last_cidx as usize)
                .copied()
                .unwrap_or(ZERO_CHUNK_HASH);
            if h != ZERO_CHUNK_HASH {
                let mut cdata = if let Some(hit) = shared_cache.get_chunk(&h) {
                    (*hit).clone()
                } else {
                    let map = fetch_chunks_by_hashes(conn, &[h])?;
                    let v = map.get(&h).cloned().unwrap_or_default();
                    shared_cache.put_chunk(h, Arc::new(v.clone()));
                    v
                };
                cdata.truncate(last_len);
                df.dirty_chunks.insert(last_cidx, cdata);
            }
        }
    }
    df.meta.size = new_size;
    Ok(())
}

pub(super) fn get_or_load_max_child_snap(
    conn: &mut PooledConn,
    branch_id: u64,
    shared_cache: &SharedReadCache,
) -> Result<u64> {
    if let Some(cached) = shared_cache.get_max_child_snap(branch_id) {
        return Ok(cached);
    }
    let val: u64 = conn
        .exec_first(
            "SELECT COALESCE(MAX(parent_snap_seq), 0) FROM branches WHERE parent_id = :b",
            params! { "b" => branch_id },
        )?
        .unwrap_or(0);
    shared_cache.set_max_child_snap(branch_id, val);
    Ok(val)
}

pub(super) fn prune_unpinned_inode_versions(
    conn: &mut PooledConn,
    branch_id: u64,
    ino: u64,
    seq: u64,
    shared_cache: &SharedReadCache,
) -> Result<u64> {
    let max_child_snap_seq = get_or_load_max_child_snap(conn, branch_id, shared_cache)?;
    if max_child_snap_seq.saturating_add(1) < seq {
        conn.exec_drop(
            "DELETE FROM inodes WHERE branch_id = :b AND ino = :ino AND seq > :lo AND seq < :hi",
            params! {
                "b" => branch_id,
                "ino" => ino,
                "lo" => max_child_snap_seq,
                "hi" => seq,
            },
        )?;
    }
    Ok(max_child_snap_seq)
}

pub(super) fn prune_exclusive_chunks_in_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    hashes: &[ChunkHash],
) -> Result<()> {
    for batch in hashes.chunks(256) {
        let mut sql = String::with_capacity(64 + batch.len() * 35);
        let _ = write!(
            sql,
            "DELETE FROM branch_chunks WHERE branch_id = {} AND chunk_hash IN (",
            branch_id
        );
        for (i, h) in batch.iter().enumerate() {
            if i > 0 {
                sql.push(',');
            }
            db::append_hex_bytes(&mut sql, h);
        }
        sql.push(')');
        conn.query_drop(&sql)?;
    }
    let _ = db::gc_orphan_chunks(conn, hashes)?;
    Ok(())
}

pub(super) fn prune_exclusive_chunks_db(
    conn: &mut PooledConn,
    branch_id: u64,
    hashes: &[ChunkHash],
) -> Result<()> {
    if hashes.is_empty() {
        return Ok(());
    }
    conn.query_drop("START TRANSACTION")?;
    match prune_exclusive_chunks_in_tx(conn, branch_id, hashes) {
        Ok(()) => {
            conn.query_drop("COMMIT")?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.query_drop("ROLLBACK");
            Err(e)
        }
    }
}

/// Populates `dirty_chunks` from a contiguous inline byte slice, maintaining the invariant
/// that every entry in `dirty_chunks` is aligned to `CHUNK_SIZE` (16 KiB) boundaries.
pub(super) fn populate_inline_dirty_chunks(
    dirty_chunks: &mut HashMap<u32, Vec<u8>>,
    data: &[u8],
) {
    dirty_chunks.clear();
    for (idx, chunk) in data.chunks(CHUNK_SIZE).enumerate() {
        dirty_chunks.insert(idx as u32, chunk.to_vec());
    }
}

/// Assembles the full contiguous byte buffer for a `DirtyFile` whose size is `<= INLINE_THRESHOLD`,
/// merging all `CHUNK_SIZE`-aligned `dirty_chunks` over any existing `base_manifest` chunks.
pub(super) fn assemble_inline_bytes(
    mut conn: Option<&mut PooledConn>,
    shared_cache: &SharedReadCache,
    df: &DirtyFile,
) -> Result<Vec<u8>> {
    let file_size = df.meta.size as usize;
    if file_size == 0 {
        return Ok(Vec::new());
    }
    let num_chunks = (file_size + CHUNK_SIZE - 1) / CHUNK_SIZE;
    let mut missing_hashes: Vec<ChunkHash> = Vec::new();
    for cidx in 0..num_chunks {
        if df.dirty_chunks.contains_key(&(cidx as u32)) {
            continue;
        }
        if let Some(&h) = df.base_manifest.get(cidx) {
            if h != ZERO_CHUNK_HASH && shared_cache.get_chunk(&h).is_none() {
                missing_hashes.push(h);
            }
        }
    }
    let fetched = if !missing_hashes.is_empty() {
        let c = conn
            .as_deref_mut()
            .ok_or_else(|| anyhow::anyhow!("db connection required to fetch base chunks"))?;
        let map = fetch_chunks_by_hashes(c, &missing_hashes)
            .map_err(|_| anyhow::anyhow!("failed fetching base chunks for inline file"))?;
        for (&h, data) in &map {
            shared_cache.put_chunk(h, Arc::new(data.clone()));
        }
        map
    } else {
        HashMap::new()
    };

    let mut out = vec![0u8; file_size];
    for cidx in 0..num_chunks {
        let c_start = cidx * CHUNK_SIZE;
        let max_len = (file_size - c_start).min(CHUNK_SIZE);
        if let Some(cdata) = df.dirty_chunks.get(&(cidx as u32)) {
            let copy_len = cdata.len().min(max_len);
            out[c_start..c_start + copy_len].copy_from_slice(&cdata[..copy_len]);
        } else if let Some(&h) = df.base_manifest.get(cidx) {
            if h != ZERO_CHUNK_HASH {
                if let Some(hit) = shared_cache.get_chunk(&h) {
                    let copy_len = hit.len().min(max_len);
                    out[c_start..c_start + copy_len].copy_from_slice(&hit[..copy_len]);
                } else if let Some(data) = fetched.get(&h) {
                    let copy_len = data.len().min(max_len);
                    out[c_start..c_start + copy_len].copy_from_slice(&data[..copy_len]);
                }
            }
        }
    }
    Ok(out)
}

fn write_inode_and_gc_in_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    seq: u64,
    meta: &super::cache::InodeMeta,
    inline_data: &[u8],
    shared_cache: &SharedReadCache,
    replaced_hashes: &[ChunkHash],
    fold_tx_extras: bool,
    pending_meta: Option<(&PendingMetaBatch, &HashMap<u64, u64>, u64, u64)>,
) -> Result<(u64, bool, Option<Vec<(u64, u64, CachedInode)>>)> {
    conn.exec_drop(
        "INSERT INTO inodes (branch_id, ino, seq, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data) VALUES (:b, :ino, :seq, :p, :ft, :mode, :uid, :gid, :sz, :a, :m, :c, :nl, :bid, :data)",
        params! {
            "b" => branch_id,
            "ino" => meta.ino,
            "seq" => seq,
            "p" => meta.parent_ino,
            "ft" => meta.file_type,
            "mode" => meta.mode,
            "uid" => meta.uid,
            "gid" => meta.gid,
            "sz" => meta.size,
            "a" => meta.atime,
            "m" => meta.mtime,
            "c" => meta.ctime,
            "nl" => meta.nlink,
            "bid" => meta.blob_id,
            "data" => inline_data,
        },
    )?;
    let max_child_snap_seq =
        prune_unpinned_inode_versions(conn, branch_id, meta.ino, seq, shared_cache)?;

    let mut pruned_in_tx = false;
    if fold_tx_extras {
        let claimed = shared_cache.claim_exclusive_chunks(
            replaced_hashes,
            branch_id,
            meta.ino,
            max_child_snap_seq,
            seq,
        );
        if !claimed.is_empty() {
            let _ = prune_exclusive_chunks_in_tx(conn, branch_id, &claimed);
            pruned_in_tx = true;
        }
    }
    let meta_out = if let Some((batch, flushed_seqs, hseq, nino)) = pending_meta {
        Some(write_pending_meta_in_tx(
            conn,
            branch_id,
            batch,
            flushed_seqs,
            hseq,
            nino,
        )?)
    } else {
        None
    };
    Ok((max_child_snap_seq, pruned_in_tx, meta_out))
}

pub fn persist_dirty_file(
    conn: &mut PooledConn,
    branch_id: u64,
    seq: u64,
    df: &mut DirtyFile,
    shared_cache: &SharedReadCache,
) -> Result<()> {
    let _ = persist_dirty_file_with_meta(conn, branch_id, seq, df, shared_cache, None)?;
    Ok(())
}

pub(super) fn persist_dirty_file_with_meta(
    conn: &mut PooledConn,
    branch_id: u64,
    seq: u64,
    df: &mut DirtyFile,
    shared_cache: &SharedReadCache,
    pending_meta: Option<(&PendingMetaBatch, &HashMap<u64, u64>, u64, u64)>,
) -> Result<Option<Vec<(u64, u64, CachedInode)>>> {
    let now = now_secs();
    df.meta.ctime = now;
    let file_size = df.meta.size as usize;
    let committed_meta: Option<Vec<(u64, u64, CachedInode)>>;

    if file_size <= INLINE_THRESHOLD {
        let inline_buf = assemble_inline_bytes(Some(conn), shared_cache, df)?;
        let stored_inline = if inline_buf.is_empty() {
            Vec::new()
        } else {
            db::compress_payload(&inline_buf)
        };

        let mut replaced_hashes: Vec<ChunkHash> = df.pending_replaced_hashes.drain(..).collect();
        replaced_hashes.extend(
            df.base_manifest
                .iter()
                .copied()
                .filter(|&h| h != ZERO_CHUNK_HASH),
        );
        if !replaced_hashes.is_empty() {
            replaced_hashes.sort_unstable();
            replaced_hashes.dedup();
        }
        let want_write_gc =
            shared_cache.has_any_exclusive_candidate(&replaced_hashes, branch_id, df.meta.ino, seq);
        let _write_gc = if want_write_gc {
            Some(shared_cache.write_gc_guard())
        } else {
            None
        };

        df.meta.blob_id = 0;
        conn.query_drop("START TRANSACTION")?;
        let tx_res = write_inode_and_gc_in_tx(
            conn,
            branch_id,
            seq,
            &df.meta,
            &stored_inline,
            shared_cache,
            &replaced_hashes,
            _write_gc.is_some(),
            pending_meta,
        );
        let (max_child_snap_seq, _, meta_out) = match tx_res {
            Ok(v) => {
                conn.query_drop("COMMIT")?;
                v
            }
            Err(e) => {
                let _ = conn.query_drop("ROLLBACK");
                return Err(e);
            }
        };
        committed_meta = meta_out;
        drop(_write_gc);

        shared_cache.record_inode_pruned(
            branch_id,
            df.meta.ino,
            seq,
            max_child_snap_seq,
            CachedInode {
                meta: df.meta.clone(),
                inline_data: Some(Arc::new(inline_buf.clone())),
            },
        );
        df.base_manifest.clear();
        populate_inline_dirty_chunks(&mut df.dirty_chunks, &inline_buf);
        df.dirty = false;
    } else {
        let num_chunks = (file_size + CHUNK_SIZE - 1) / CHUNK_SIZE;
        let mut replaced_hashes: Vec<ChunkHash> = df.pending_replaced_hashes.drain(..).collect();
        if df.base_manifest.len() > num_chunks {
            for &h in &df.base_manifest[num_chunks..] {
                if h != ZERO_CHUNK_HASH {
                    replaced_hashes.push(h);
                }
            }
        }
        df.base_manifest.resize(num_chunks, ZERO_CHUNK_HASH);

        let mut modified: Vec<(u32, Vec<u8>, ChunkHash)> = df
            .dirty_chunks
            .drain()
            .filter(|(cidx, _)| (*cidx as usize) < num_chunks)
            .map(|(cidx, mut cdata)| {
                let max_valid = (file_size - (cidx as usize) * CHUNK_SIZE).min(CHUNK_SIZE);
                if cdata.len() > max_valid {
                    cdata.truncate(max_valid);
                }
                let h = db::hash_chunk(&cdata);
                (cidx, cdata, h)
            })
            .collect();
        modified.sort_unstable_by_key(|(cidx, _, _)| *cidx);

        // Pre-compute old hashes that will be replaced so we can decide whether to hold
        // write_gc_guard and fold exclusive-chunk GC into the same DB transaction (1 Raft commit).
        for (cidx, _cdata, hash) in &modified {
            let old_hash = df.base_manifest[*cidx as usize];
            if old_hash != ZERO_CHUNK_HASH && old_hash != *hash {
                replaced_hashes.push(old_hash);
            }
        }
        let want_write_gc =
            shared_cache.has_any_exclusive_candidate(&replaced_hashes, branch_id, df.meta.ino, seq);
        let (_read_gc, _write_gc) = if want_write_gc {
            (None, Some(shared_cache.write_gc_guard()))
        } else {
            (Some(shared_cache.read_gc_guard()), None)
        };

        let mut to_insert: Vec<(ChunkHash, Vec<u8>)> = Vec::with_capacity(modified.len());
        let mut cache_chunks: Vec<(ChunkHash, Arc<Vec<u8>>)> = Vec::with_capacity(modified.len());
        let mut branch_hashes: Vec<ChunkHash> = Vec::with_capacity(modified.len());
        let mut seen_in_batch: HashSet<ChunkHash> = HashSet::with_capacity(modified.len());

        for (cidx, cdata, hash) in modified {
            df.base_manifest[cidx as usize] = hash;
            if hash != ZERO_CHUNK_HASH {
                branch_hashes.push(hash);
                if !shared_cache.is_chunk_known(&hash) && seen_in_batch.insert(hash) {
                    let stored = db::compress_payload(&cdata);
                    cache_chunks.push((hash, Arc::new(cdata)));
                    to_insert.push((hash, stored));
                }
            }
        }

        // Exclude any replaced hash that is still referenced at another index in this file's new manifest.
        if !replaced_hashes.is_empty() {
            replaced_hashes.sort_unstable();
            replaced_hashes.dedup();
            replaced_hashes.retain(|h| !df.base_manifest.contains(h));
        }

        let manifest_bytes = encode_manifest(&df.base_manifest);
        let total_insert_bytes: usize = to_insert.iter().map(|(_, d)| d.len()).sum();
        let use_tx = total_insert_bytes <= 4 * 1024 * 1024;
        if use_tx {
            conn.query_drop("START TRANSACTION")?;
        }

        let write_res =
            (|| -> Result<(Vec<ChunkHash>, u64, bool, Option<Vec<(u64, u64, CachedInode)>>)> {
            let mut inserted_hashes: Vec<ChunkHash> = Vec::new();
            if !to_insert.is_empty() {
                inserted_hashes = to_insert.iter().map(|(h, _)| *h).collect();
                let mut idx = 0usize;
                while idx < to_insert.len() {
                    let mut end = idx;
                    let mut batch_bytes = 0usize;
                    while end < to_insert.len()
                        && (end - idx) < 128
                        && (batch_bytes == 0
                            || batch_bytes + to_insert[end].1.len() <= 2 * 1024 * 1024)
                    {
                        batch_bytes += to_insert[end].1.len();
                        end += 1;
                    }
                    let mut pos = idx;
                    while pos < end {
                        let remaining = end - pos;
                        let take = (1usize << remaining.ilog2()).min(128);
                        let sql = db::chunk_insert_template(take);
                        let mut vals: Vec<Value> = Vec::with_capacity(take * 2);
                        for (h, cdata) in &to_insert[pos..pos + take] {
                            vals.push(Value::Bytes(h.to_vec()));
                            vals.push(Value::Bytes(cdata.clone()));
                        }
                        conn.exec_drop(sql, Params::Positional(vals))?;
                        pos += take;
                    }
                    idx = end;
                }
            }

            if !branch_hashes.is_empty() {
                branch_hashes.sort_unstable();
                branch_hashes.dedup();
                db::insert_branch_chunks(conn, branch_id, &branch_hashes)?;
            }

            df.meta.blob_id = 1;
            let (max_child_snap_seq, pruned_in_tx, meta_out) = write_inode_and_gc_in_tx(
                conn,
                branch_id,
                seq,
                &df.meta,
                &manifest_bytes,
                shared_cache,
                &replaced_hashes,
                use_tx && _write_gc.is_some(),
                if use_tx { pending_meta } else { None },
            )?;
            Ok((inserted_hashes, max_child_snap_seq, pruned_in_tx, meta_out))
        })();

        let (inserted_hashes, max_child_snap_seq, pruned_in_tx, meta_out) = match write_res {
            Ok(v) => {
                if use_tx {
                    conn.query_drop("COMMIT")?;
                }
                v
            }
            Err(e) => {
                if use_tx {
                    let _ = conn.query_drop("ROLLBACK");
                }
                return Err(e);
            }
        };
        committed_meta = meta_out;

        if !inserted_hashes.is_empty() {
            // Only register hashes that appear exactly once in this file's manifest as exclusive.
            let mut manifest_counts: HashMap<ChunkHash, u32> =
                HashMap::with_capacity(df.base_manifest.len());
            for &h in &df.base_manifest {
                if h != ZERO_CHUNK_HASH {
                    *manifest_counts.entry(h).or_insert(0) += 1;
                }
            }
            let exclusive_candidates: HashSet<ChunkHash> = inserted_hashes
                .iter()
                .copied()
                .filter(|h| manifest_counts.get(h).copied() == Some(1))
                .collect();
            shared_cache.mark_chunks_known_and_register_exclusive(
                branch_id,
                df.meta.ino,
                seq,
                &inserted_hashes,
                &exclusive_candidates,
            );
            shared_cache.put_chunks_batch(cache_chunks);
        }

        drop(_read_gc);
        drop(_write_gc);

        shared_cache.record_inode_pruned(
            branch_id,
            df.meta.ino,
            seq,
            max_child_snap_seq,
            CachedInode {
                meta: df.meta.clone(),
                inline_data: Some(Arc::new(manifest_bytes)),
            },
        );
        df.dirty = false;

        if !pruned_in_tx
            && shared_cache.has_prunable_exclusive_chunks(
                &replaced_hashes,
                branch_id,
                df.meta.ino,
                max_child_snap_seq,
                seq,
            )
        {
            let _write_gc = shared_cache.write_gc_guard();
            let claimed = shared_cache.claim_exclusive_chunks(
                &replaced_hashes,
                branch_id,
                df.meta.ino,
                max_child_snap_seq,
                seq,
            );
            if !claimed.is_empty() {
                let _ = prune_exclusive_chunks_db(conn, branch_id, &claimed);
            }
        }
    }
    Ok(committed_meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::cache::InodeMeta;

    #[test]
    fn inline_dirty_file_roundtrip_across_16k_to_64k_boundary() {
        let cache = SharedReadCache::new();
        let size = 48 * 1024 + 123; // spans 4 x 16 KiB chunks while <= 64 KiB INLINE_THRESHOLD
        let expected: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();

        let mut dirty_chunks = HashMap::new();
        populate_inline_dirty_chunks(&mut dirty_chunks, &expected);
        assert_eq!(dirty_chunks.len(), 4);
        assert_eq!(dirty_chunks.get(&0).unwrap().len(), CHUNK_SIZE);
        assert_eq!(dirty_chunks.get(&3).unwrap().len(), 123);

        let df = DirtyFile {
            meta: InodeMeta {
                ino: 10,
                parent_ino: 1,
                file_type: 2,
                mode: 0o644,
                uid: 0,
                gid: 0,
                size: size as u64,
                atime: 0,
                mtime: 0,
                ctime: 0,
                nlink: 1,
                blob_id: 0,
            },
            base_manifest: Vec::new(),
            dirty_chunks,
            pending_replaced_hashes: Vec::new(),
            dirty: true,
            open_handles: 1,
        };
        let assembled = assemble_inline_bytes(None, &cache, &df).unwrap();
        assert_eq!(assembled, expected);

        // Also test sparse write only at chunk 2 (32 KiB..40 KiB) with base_manifest chunk 0 in cache
        let mut h0 = [0u8; 16];
        h0[0] = 99;
        let c0 = vec![0x5au8; CHUNK_SIZE];
        cache.put_chunk(h0, Arc::new(c0.clone()));
        let mut sparse_dirty = HashMap::new();
        sparse_dirty.insert(2, vec![0xa5u8; 8192]);
        let df_sparse = DirtyFile {
            meta: InodeMeta {
                size: (40 * 1024) as u64,
                ..df.meta.clone()
            },
            base_manifest: vec![h0, ZERO_CHUNK_HASH, ZERO_CHUNK_HASH],
            dirty_chunks: sparse_dirty,
            pending_replaced_hashes: Vec::new(),
            dirty: true,
            open_handles: 1,
        };
        let assembled_sparse = assemble_inline_bytes(None, &cache, &df_sparse).unwrap();
        assert_eq!(assembled_sparse.len(), 40 * 1024);
        assert_eq!(&assembled_sparse[0..CHUNK_SIZE], c0.as_slice());
        assert!(assembled_sparse[CHUNK_SIZE..2 * CHUNK_SIZE]
            .iter()
            .all(|&b| b == 0));
        assert!(assembled_sparse[2 * CHUNK_SIZE..40 * 1024]
            .iter()
            .all(|&b| b == 0xa5));
    }
}
