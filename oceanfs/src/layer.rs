//! Bound an overlay to root (layer zero), one immutable shared layer and
//! one private head. Layer identities never depend on workspace names.
use crate::{catalog::Workspace, volume::Volume};
use anyhow::{Context, ensure};
use mysql_async::{Conn, Result, Transaction, TxOpts, prelude::Queryable};

mod view;
pub(crate) use view::View;
#[cfg(any(target_os = "linux", test))]
pub(crate) mod mount;

#[cfg(target_os = "linux")]
type Binding = (Option<[u8; 16]>, Option<u64>, Option<u64>);

#[cfg(target_os = "linux")]
pub(crate) async fn lock_binding(tx: &mut Transaction<'_>, id: Volume) -> Result<Option<View>> {
    let row: Option<Binding> = tx
        .exec_first(
            "SELECT store_id,shared_layer,head_layer FROM oceanfs_catalog.volumes
         WHERE volume_id=? AND workspace IS NOT NULL FOR UPDATE",
            (id.0.as_slice(),),
        )
        .await?;
    Ok(row.and_then(|(store, shared, head)| {
        store.map(|s| View {
            store: Volume(s),
            legacy: false,
            shared,
            head,
        })
    }))
}

// Inspect the actual catalog shape on the control path. Never interpret a
// failed query or a partially migrated catalog as permission to DROP a store.
#[cfg(target_os = "linux")]
pub(crate) async fn lookup(db: &mut Conn, id: Volume) -> anyhow::Result<Option<View>> {
    let row: mysql_async::Row = db
        .exec_first(
            "SELECT * FROM oceanfs_catalog.volumes WHERE volume_id=?",
            (id.0.as_slice(),),
        )
        .await?
        .context("unregistered workspace")?;
    decode(&row)
}

fn decode(row: &mysql_async::Row) -> anyhow::Result<Option<View>> {
    let store = row.get_opt::<Option<[u8; 16]>, _>("store_id");
    let shared = row.get_opt::<Option<u64>, _>("shared_layer");
    let head = row.get_opt::<Option<u64>, _>("head_layer");
    match (store, shared, head) {
        (None, None, None) => Ok(None), // Legacy catalog, native volumes only.
        (Some(store), Some(shared), Some(head)) => {
            let (store, shared, head) = (store?, shared?, head?);
            ensure!(
                store.is_some() || (shared.is_none() && head.is_none()),
                "missing physical store"
            );
            Ok(store.map(|s| View {
                store: Volume(s),
                legacy: false,
                shared,
                head,
            }))
        }
        _ => anyhow::bail!("incomplete OceanFS catalog migration"),
    }
}

/// The caller owns the Linux worker binding. A concurrent fork must not
/// freeze the same layer while mount recovery is deleting detached objects.
#[cfg(target_os = "linux")]
pub(crate) async fn prepare_mount(db: &mut Conn, id: Volume) -> anyhow::Result<View> {
    // A stable ID can outlive retirement. Wait out a former writer's final
    // transaction and check publication in the original mount lookup.
    let row = db
        .exec_first(
            "SELECT * FROM oceanfs_catalog.volumes
         WHERE volume_id=? AND workspace IS NOT NULL FOR UPDATE",
            (id.0.as_slice(),),
        )
        .await?
        .context("workspace retired")?;
    let Some(view) = decode(&row)? else {
        return Ok(View::legacy(id));
    };
    if view.head.is_none() {
        return Ok(view);
    }
    let mut tx = db.start_transaction(TxOpts::default()).await?;
    let current = lock_binding(&mut tx, id)
        .await?
        .context("workspace retired")?;
    current.namespace().reap_detached(&mut tx).await?;
    tx.commit().await?;
    Ok(current)
}

pub(crate) async fn initialize(db: &mut Conn) -> anyhow::Result<()> {
    db.query_drop("SELECT store_id,shared_layer,head_layer FROM oceanfs_catalog.volumes LIMIT 0")
        .await
        .context("upgrade the OceanFS catalog before importing (see README)")?;
    db.query_drop(
        "CREATE TABLE IF NOT EXISTS oceanfs_catalog.stores (
        store_id BINARY(16) PRIMARY KEY, next_id BIGINT UNSIGNED NOT NULL)",
    )
    .await?;
    Ok(())
}

pub(crate) async fn publish(db: &mut Conn, store: Volume, name: &Workspace) -> anyhow::Result<()> {
    let mut tx = db.start_transaction(TxOpts::default()).await?;
    tx.exec_drop(
        format!(
            "INSERT INTO oceanfs_catalog.stores
        SELECT ?,MAX(id)+1 FROM {}.files WHERE layer_id=0",
            store.database()
        ),
        (store.0.as_slice(),),
    )
    .await?;
    tx.exec_drop(
        "UPDATE oceanfs_catalog.volumes SET workspace=?, store_id=volume_id
        WHERE volume_id=? AND workspace IS NULL AND retired_at IS NULL",
        (name.as_str(), store.0.as_slice()),
    )
    .await?;
    ensure!(tx.affected_rows() == 1, "lost import registration");
    tx.commit().await?;
    Ok(())
}

async fn lock_store(tx: &mut Transaction<'_>, store: Volume) -> Result<Option<u64>> {
    let next: Option<u64> = tx
        .exec_first(
            "SELECT next_id FROM oceanfs_catalog.stores
        WHERE store_id=? FOR UPDATE",
            (store.0.as_slice(),),
        )
        .await?;
    Ok(next)
}

async fn reserve(tx: &mut Transaction<'_>, store: Volume, count: u64) -> anyhow::Result<u64> {
    let id = lock_store(tx, store)
        .await?
        .context("missing physical store")?;
    let next = id
        .checked_add(count)
        .context("object identity space exhausted")?;
    tx.exec_drop(
        "UPDATE oceanfs_catalog.stores SET next_id=? WHERE store_id=?",
        (next, store.0.as_slice()),
    )
    .await?;
    Ok(id)
}

// Copy H to a new child, or fill the gaps in H from S. Copy files before
// entries so the destination still contains exactly the newer names.
// A rename already copied up its object. A replaced or unlinked lower
// object must never be carried into another generation by its old ID.
async fn overlay(tx: &mut Transaction<'_>, view: View, src: u64, dst: u64) -> Result<()> {
    let db = view.store.database();
    let hidden = if view.head == Some(src) {
        format!(
            "SELECT 1 FROM {db}.entries e
                 WHERE e.layer_id={src} AND e.parent_id=0 AND e.file_id=s.id"
        )
    } else {
        let lower = View { head: None, ..view }.entries();
        format!(
            "SELECT 1 FROM {db}.entries d JOIN {lower} e
                 ON e.parent_id=d.parent_id AND e.name=d.name
                 WHERE d.layer_id={dst} AND d.file_id<>e.file_id AND e.file_id=s.id"
        )
    };
    tx.query_drop(format!(
        "INSERT INTO {db}.files
         SELECT {dst},s.id,s.parent_id,s.mode,s.size,s.mtime_ns,s.ctime_ns,s.content
         FROM {db}.files s WHERE s.layer_id={src}
         AND NOT EXISTS (SELECT 1 FROM {db}.files h WHERE h.layer_id={dst} AND h.id=s.id)
         AND NOT EXISTS ({hidden})"
    ))
    .await?;
    tx.query_drop(format!(
        "INSERT INTO {db}.entries
         SELECT {dst},s.parent_id,s.name,s.file_id,s.kind
         FROM {db}.entries s WHERE s.layer_id={src} AND s.parent_id<>0
         AND NOT EXISTS (SELECT 1 FROM {db}.entries h WHERE h.layer_id={dst}
                         AND h.parent_id=s.parent_id AND h.name=s.name)"
    ))
    .await
}

async fn snapshot(
    tx: &mut Transaction<'_>,
    parent: Volume,
    view: View,
) -> anyhow::Result<Option<u64>> {
    let Some(head) = view.head else {
        return Ok(view.shared);
    };
    let orphan: Option<u8> = tx
        .exec_first(
            format!(
                "SELECT 1 FROM {}.entries WHERE layer_id=? AND parent_id=0 LIMIT 1",
                view.store.database()
            ),
            (head,),
        )
        .await?;
    if orphan.is_some() {
        // Keep the parent's private layer writable until its last RELEASE.
        let child = reserve(tx, view.store, 1).await?;
        overlay(tx, view, head, child).await?;
        if let Some(shared) = view.shared {
            overlay(tx, view, shared, child).await?;
        }
        return Ok(Some(child));
    }
    // Only this workspace can change H. Filling holes in H leaves the cached
    // (R,S,H) view valid for mounted readers even after S is reclaimed.
    if let Some(shared) = view.shared {
        overlay(tx, view, shared, head).await?;
    }
    tx.exec_drop(
        "UPDATE oceanfs_catalog.volumes SET shared_layer=head_layer,head_layer=NULL
        WHERE volume_id=?",
        (parent.0.as_slice(),),
    )
    .await?;
    if let Some(old) = view.shared {
        lock_store(tx, view.store)
            .await?
            .context("missing physical store")?;
        collect(tx, view.store, old).await?;
    }
    Ok(Some(head))
}

// Resolve and lock the current binding together. SELECT * also lets us
// distinguish a pre-layer catalog from a partially migrated one.
pub(crate) async fn fork_named(
    db: &mut Conn,
    source: &Workspace,
    target: &Workspace,
) -> anyhow::Result<Volume> {
    let mut tx = db.start_transaction(TxOpts::default()).await?;
    let row: mysql_async::Row = tx
        .exec_first(
            "SELECT * FROM oceanfs_catalog.volumes WHERE workspace=? FOR UPDATE",
            (source.as_str(),),
        )
        .await?
        .with_context(|| format!("unknown workspace: {}", source.as_str()))?;
    let parent = Volume(row.get_opt("volume_id").context("missing volume ID")??);
    let view = decode(&row)?.context(
        "legacy volume is read-only; mount with --read-only and reimport before forking",
    )?;
    fork_locked(tx, parent, view, target).await
}

#[cfg(target_os = "linux")]
pub(crate) async fn fork(
    db: &mut Conn,
    parent: Volume,
    target: &Workspace,
) -> anyhow::Result<Volume> {
    let mut tx = db.start_transaction(TxOpts::default()).await?;
    let view = lock_binding(&mut tx, parent)
        .await?
        .context("source workspace retired")?;
    fork_locked(tx, parent, view, target).await
}

pub(crate) async fn fork_locked(
    mut tx: Transaction<'_>,
    parent: Volume,
    view: View,
    target: &Workspace,
) -> anyhow::Result<Volume> {
    let id = Volume(rand::random());
    let store = view.store.0.as_slice();
    let shared = snapshot(&mut tx, parent, view).await?;
    tx.exec_drop(
        "INSERT INTO oceanfs_catalog.volumes(volume_id,workspace,store_id,shared_layer)
        VALUES(?,?,?,?)",
        (id.0.as_slice(), target.as_str(), store, shared),
    )
    .await?;
    tx.commit().await?;
    Ok(id)
}

// All removals of shared references serialize on the allocator row. A new
// reference can only come from an existing, locked source binding.
async fn collect(tx: &mut Transaction<'_>, store: Volume, layer: u64) -> Result<()> {
    let live: Option<u8> = tx
        .exec_first(
            "SELECT 1 FROM oceanfs_catalog.volumes
        WHERE store_id=? AND shared_layer=? LIMIT 1",
            (store.0.as_slice(), layer),
        )
        .await?;
    if live.is_none() {
        for table in ["entries", "files"] {
            tx.exec_drop(
                format!("DELETE FROM {}.{table} WHERE layer_id=?", store.database()),
                (layer,),
            )
            .await?;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) async fn reclaim(db: &mut Conn, id: Volume, view: View) -> anyhow::Result<()> {
    let mut tx = db.start_transaction(TxOpts::default()).await?;
    let store = view.store.0.as_slice();
    lock_store(&mut tx, view.store)
        .await?
        .context("missing physical store")?;
    let others: Option<u8> = tx
        .exec_first(
            "SELECT 1 FROM oceanfs_catalog.volumes
        WHERE store_id=? AND volume_id<>? LIMIT 1",
            (store, id.0.as_slice()),
        )
        .await?;
    if others.is_none() {
        // Keep the last retired registration through DROP, including lost ACKs.
        tx.commit().await?;
        db.query_drop(format!("DROP DATABASE IF EXISTS {}", view.store.database()))
            .await?;
        tx = db.start_transaction(TxOpts::default()).await?;
        tx.exec_drop(
            "DELETE FROM oceanfs_catalog.stores WHERE store_id=?",
            (store,),
        )
        .await?;
    }
    tx.exec_drop(
        "DELETE FROM oceanfs_catalog.volumes WHERE volume_id=? AND store_id=?
        AND workspace IS NULL AND retired_at IS NOT NULL",
        (id.0.as_slice(), store),
    )
    .await?;
    ensure!(tx.affected_rows() == 1, "retired binding changed");
    if others.is_some() {
        for layer in view.head.into_iter().chain(view.shared) {
            collect(&mut tx, view.store, layer).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}
