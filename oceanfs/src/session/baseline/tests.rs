use super::*;
use crate::{Import, volume::ROOT};
use mysql_async::{Opts, prelude::Queryable};
use std::{fs, sync::mpsc, thread};

const TIMEOUT: Duration = Duration::from_secs(30);

fn uncertain(error: Errno) -> ! {
    panic!("uncertain commit: {error}")
}

fn name() -> Workspace {
    format!("pin-{}", rand::random::<u64>()).parse().unwrap()
}

#[test]
fn closing_stops_admission_but_cancellation_releases_the_last_reference() -> anyhow::Result<()> {
    let id = Volume(rand::random());
    let pin = Arc::new(Pin::new(Guard::lock(id)?, View::legacy(id)));
    let weak = Arc::downgrade(&pin);
    let batch = Baseline {
        pool: Pool::new(Opts::default()),
        scheduler: None,
        pin,
    };
    let queued = weak.upgrade().unwrap();
    drop(batch);
    assert!(!queued.accepting.load(Ordering::Acquire));
    assert!(Guard::lock(id).is_err());
    drop(queued);
    assert!(weak.upgrade().is_none());
    Guard::lock(id)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn protected_baseline() -> anyhow::Result<()> {
    let path = tempfile::tempdir()?;
    fs::write(path.path().join("shared"), b"root")?;
    fs::write(path.path().join("local"), b"root")?;
    let pool = Pool::new(Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?);
    let mut db = pool.get_conn().await?;
    let seed = name();
    let store = seed.import(&mut db, path.path(), Import::Batched).await?;

    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let rt = Handle::current();
        let open = |id| {
            rt.block_on(VolumeSession::new(
                id,
                pool.clone(),
                false,
                TIMEOUT,
                uncertain,
            ))
        };
        let start = |id, first: &Workspace| rt.block_on(Baseline::start(pool.clone(), id, first));
        let first = name();
        let writer = open(store)?;
        let shared = writer.lookup(ROOT, b"shared").unwrap();
        let local = writer.lookup(ROOT, b"local").unwrap();
        // Worker exclusion must also cover unmounted sessions and lazy unmount.
        assert!(start(store, &first).is_err());
        writer.write(shared, 0, b"base");
        writer.create((ROOT, b"only-in-shared"));
        drop(writer);
        assert!(start(store, &first).is_err()); // dirty H
        let anchor = name();
        let source = rt.block_on(seed.fork(&mut db, &anchor))?;
        rt.block_on(Guard::lock(store)?.reclaim(&mut db, Some(&seed)))?;

        // A duplicate target rolls back publication and releases the source.
        assert!(start(source, &anchor).is_err());
        let (batch, a) = start(source, &first)?;
        assert!(open(source).is_err());
        let open_child = |id| rt.block_on(batch.session(id, false, TIMEOUT, uncertain));
        let child = open_child(a)?;
        batch.set_read_cache(4096);
        assert_eq!(child.lookup(ROOT, b"shared"), Some(shared));
        assert_eq!(child.read(shared, 0, 8).unwrap().as_ref(), b"base");
        assert_eq!(child.read(local, 0, 8).unwrap().as_ref(), b"root");
        let original = batch.pin.view;
        let old_layer: u64 = rt
            .block_on(db.exec_first(
                "SELECT shared_layer FROM oceanfs_catalog.volumes WHERE volume_id=?",
                (source.0.as_slice(),),
            ))?
            .unwrap();
        let rows = |db: &mut Conn| -> mysql_async::Result<(u64, u64)> {
            let dbname = store.database();
            Ok(rt
                .block_on(db.exec_first(
                    format!(
                        "SELECT (SELECT COUNT(*) FROM {dbname}.files WHERE layer_id=?),
                        (SELECT COUNT(*) FROM {dbname}.entries WHERE layer_id=?)"
                    ),
                    (old_layer, old_layer),
                ))?
                .unwrap())
        };
        let sibling = name();
        let other = rt.block_on(batch.fork(&sibling))?;
        rt.block_on(Guard::lock(other)?.reclaim(&mut db, Some(&sibling)))?;

        // Successive ordinary forks replace the child's S. Only the clean
        // anchor still references both tables of the original S.
        let mut children = vec![];
        for bytes in [b"one!", b"two!"] {
            child.write(local, 0, bytes);
            let next = name();
            let id = rt.block_on(first.fork(&mut db, &next))?;
            let unrelated = open_child(id)?;
            assert!(unrelated.plan(&[shared]).pin.is_none()); // same store, different S
            assert_eq!(unrelated.read(local, 0, 8).unwrap().as_ref(), bytes);
            assert_eq!(child.read(local, 0, 8).unwrap().as_ref(), bytes);
            assert_eq!(child.read(shared, 0, 8).unwrap().as_ref(), b"base");
            children.push((id, next));
        }
        child.write(local, 0, b"last");
        assert!(child.plan(&[]).pin.is_none());
        assert!(child.plan(&[local, shared]).pin.is_none());
        let mut mixed = child.read_small(vec![local, shared]).unwrap();
        mixed.sort_by_key(|r| r.0);
        assert_eq!(
            mixed,
            [
                (local, b"last".as_slice().into()),
                (shared, b"base".as_slice().into())
            ]
        );
        let live = rows(&mut db)?;
        assert!(live.0 > 0 && live.1 > 0);

        // Hold one queued read and pause a second after the server has
        // returned its result header. No sleeps or timing assumptions.
        let queued = child.plan(&[shared]);
        assert!(queued.pin.is_some());
        let cancelled = child.plan(&[shared]);
        let (started, wait) = mpsc::channel();
        let (resume, paused) = tokio::sync::oneshot::channel();
        thread::scope(|scope| -> anyhow::Result<()> {
            let session = &child;
            let active = scope.spawn(move || {
                session.plan(&[shared]).run(async move |conn, view| {
                    assert_eq!(view, original);
                    let sql = format!("SELECT content FROM {} f WHERE id=?", view.files());
                    let mut result = conn.exec_iter(sql, (shared,)).await?;
                    started.send(()).unwrap();
                    paused.await.unwrap();
                    let row = result.next().await?.unwrap();
                    result.drop_result().await?;
                    Ok::<_, mysql_async::Error>(row.get::<Vec<u8>, _>(0).unwrap())
                })
            });
            wait.recv_timeout(TIMEOUT)?;
            drop(batch);
            assert!(child.plan(&[shared]).pin.is_none());
            drop(cancelled);
            assert!(Guard::lock(source).is_err());
            let next = name();
            children.push((rt.block_on(first.fork(&mut db, &next))?, next));
            assert_eq!(child.read(shared, 0, 8).unwrap().as_ref(), b"base");
            let bytes = queued
                .run(async |conn, view| {
                    assert_eq!(view, original);
                    view.object(shared).read(conn, 0, 8).await
                })
                .unwrap()
                .unwrap();
            assert_eq!(bytes, b"base");
            assert!(Guard::lock(source).is_err()); // only the SQL reader is left
            resume.send(()).unwrap();
            assert_eq!(active.join().unwrap().unwrap(), b"base");
            Ok(())
        })?;

        // Reuse the name in another store before recovering the old ID.
        rt.block_on(Guard::lock(source)?.retire(&mut db, Some(&anchor)))?;
        let new_store = rt.block_on(anchor.import(&mut db, path.path(), Import::Batched))?;
        assert_ne!(source, new_store);
        assert!(start(source, &name()).is_err());
        assert!(open(source).is_err());
        assert_eq!(rows(&mut db)?, live);
        rt.block_on(Guard::lock(source)?.reclaim(&mut db, None))?;
        assert_eq!(rows(&mut db)?, (0, 0));
        assert_eq!(child.read(shared, 0, 8).unwrap().as_ref(), b"base");
        assert_eq!(child.read(local, 0, 8).unwrap().as_ref(), b"last");
        drop(child);

        let root_child = name();
        let (root, id) = start(new_store, &root_child)?;
        root.set_read_cache(4096);
        let foreign = rt.block_on(root.session(children[0].0, true, TIMEOUT, uncertain))?;
        assert!(foreign.plan(&[shared]).pin.is_none());
        assert_eq!(foreign.read(shared, 0, 8).unwrap().as_ref(), b"base");
        drop(foreign);
        let reader = rt.block_on(root.session(id, true, TIMEOUT, uncertain))?;
        assert_eq!(reader.lookup(ROOT, b"shared"), Some(shared));
        assert!(reader.plan(&[shared]).pin.is_some());
        assert_eq!(reader.read(shared, 0, 8).unwrap().as_ref(), b"root");
        let queued = reader.plan(&[shared]);
        drop(root);
        assert!(Guard::lock(new_store).is_err());
        drop(queued);
        assert!(reader.plan(&[shared]).pin.is_none());
        drop(reader);

        children.extend([(a, first), (id, root_child), (new_store, anchor)]);
        for (id, workspace) in children {
            rt.block_on(Guard::lock(id)?.reclaim(&mut db, Some(&workspace)))?;
        }
        Ok(())
    })
    .await?
}

mod scan;
