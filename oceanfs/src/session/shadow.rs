//! Exercise the real Session against a disposable tenant. Compare predictions
//! with the ordinary full-View result and independent fixture bytes. No old
//! layer is queried, even if a fork reclaims it while the parent stays open.
use super::*;
use crate::{Import, catalog::Workspace, layer::mount::Origin, lifecycle::Guard, volume::ROOT};
use mysql_async::Opts;
use std::fs;

impl VolumeSession {
    fn mounted(&self) -> tokio::sync::RwLockReadGuard<'_, Mounted> {
        self.layers.blocking_read()
    }

    pub(super) fn lookup(&self, parent: u64, name: &[u8]) -> Option<u64> {
        match self.probe(parent, name, false).unwrap() {
            Probe::Hit(node) => Some(node.id),
            Probe::Rows(rows) => rows.get(name).map(|m| m.id),
        }
    }

    pub(super) fn create(&self, key: Name<'_>) -> u64 {
        self.insert(key, 0o100644, None).unwrap().id
    }

    pub(super) fn write(&self, id: u64, offset: u64, data: &[u8]) {
        self.edit(id, Edit::Write { offset, data }).unwrap();
    }

    // The fixture has one caller per session. Reject a sample if a mutation
    // intervened between the prediction and the actual batch result.
    fn shadow(&self, expected: &[(u64, Origin, &[u8])]) {
        let epoch = self.epoch();
        let ids = expected
            .iter()
            .map(|&(id, origin, _)| {
                assert_eq!(self.mounted().origin(id), origin, "object {id}");
                id
            })
            .collect();
        let rows = self.read_small(ids).unwrap();
        assert_eq!(self.epoch(), epoch);
        assert_eq!(rows.len(), expected.len());
        for (id, _, bytes) in expected {
            let row = rows.iter().find(|r| r.0 == *id).unwrap();
            assert_eq!(row.1, *bytes, "object {id}");
        }
    }
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn layered_shadow() -> anyhow::Result<()> {
    let path = tempfile::tempdir()?;
    fs::create_dir(path.path().join("src"))?;
    fs::create_dir(path.path().join("target"))?;
    fs::write(path.path().join("src/lib"), b"base")?;
    fs::write(path.path().join("src/from"), b"source")?;
    fs::write(path.path().join("target/to"), b"victim")?;
    let pool = Pool::new(Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?);
    let mut db = pool.get_conn().await?;
    let name = || {
        format!("shadow-{}", rand::random::<u64>())
            .parse::<Workspace>()
            .unwrap()
    };
    let parent = name();
    let volume = parent.import(&mut db, path.path(), Import::Batched).await?;
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let rt = Handle::current();
        let mount = |v| {
            rt.block_on(VolumeSession::new(
                v,
                pool.clone(),
                false,
                Duration::from_secs(30),
                |e| panic!("uncertain commit: {e}"),
            ))
        };
        let mut workspaces = vec![parent.clone()];
        let mut fork = |source: &Workspace| -> anyhow::Result<(Workspace, Volume)> {
            let target = name();
            let id = rt.block_on(source.fork(&mut db, &target))?;
            workspaces.push(target.clone());
            Ok((target, id))
        };

        let a = mount(volume)?;
        let root = a.mounted().view();
        let src = a.lookup(ROOT, b"src").unwrap();
        let dir = a.lookup(ROOT, b"target").unwrap();
        let lib = a.lookup(src, b"lib").unwrap();
        let from = a.lookup(src, b"from").unwrap();
        let to = a.lookup(dir, b"to").unwrap();

        // Duplicate creation fails *after* locking the binding and reserving
        // the first lease. A sibling can take that range before our retry.
        let sibling = mount(fork(&parent)?.1)?;
        assert_eq!(
            a.insert((src, b"lib"), 0o100644, None).unwrap_err().0,
            Errno::EEXIST
        );
        assert_eq!(a.mounted().stats(), (None, 0));
        assert_eq!(a.mounted().view(), root);
        let other = sibling.create((dir, b"other"));
        let first_free = [src, dir, lib, from, to].into_iter().max().unwrap() + 1;
        // The sibling consumed the rolled-back range, head first, then file.
        assert_eq!(sibling.mounted().stats(), (Some(first_free), 1));
        assert_eq!(other, first_free + 1);
        let x = a.create((dir, b"x"));
        a.write(x, 0, b"x");
        let (upper, count) = a.mounted().stats();
        assert_eq!(upper, Some(x - 1));
        assert!(other < x - 1);
        assert_eq!(count, 1);
        assert_eq!(a.mounted().origin(dir), Origin::Touched);
        a.shadow(&[
            (lib, Origin::Candidate(root), b"base"),
            (x, Origin::New, b"x"),
        ]);

        let (branch, id) = fork(&parent)?;
        let b = mount(id)?;
        let base = b.mounted().view();
        assert_ne!(base, root);
        assert_eq!(b.mounted().stats(), (None, 0));
        assert_eq!(b.lookup(dir, b"x"), Some(x));
        b.shadow(&[(x, Origin::Candidate(base), b"x")]);

        // A reuses its lease after freezing X and then crosses two more
        // lease boundaries. Every fork re-locks the database binding.
        for i in 0..520 {
            let file = format!("{i}.o");
            let y = a.create((dir, file.as_bytes()));
            if [0, 255, 511, 519].contains(&i) {
                a.write(y, 0, file.as_bytes());
                assert_eq!(a.mounted().stats(), (upper, 1));
                a.shadow(&[
                    (x, Origin::New, b"x"),
                    (y, Origin::New, file.as_bytes()),
                    (lib, Origin::Candidate(root), b"base"),
                ]);
                fork(&parent)?;
            }
        }
        assert_eq!(b.lookup(dir, b"0.o"), None);
        // Name and bytes can both match the root after an edit. The object
        // must still stay private, including after another freeze.
        a.write(lib, 4, b"!");
        a.shadow(&[(lib, Origin::Touched, b"base!")]);
        a.edit(
            lib,
            Edit::Set {
                size: Some(4),
                mode: Some(0o600),
                mtime: None,
            },
        )
        .unwrap();
        fork(&parent)?;
        a.shadow(&[(lib, Origin::Touched, b"base")]);
        a.write(lib, 0, b"edit");
        a.shadow(&[(lib, Origin::Touched, b"edit"), (x, Origin::New, b"x")]);
        assert_eq!(a.mounted().stats(), (upper, 2));

        // Overwrite with a pinned victim. Fork must copy the visible rows
        // and leave the old handle and all four changed IDs in B.
        b.pin([to]);
        b.change_name(
            (src, b"from"),
            Change::Move {
                target: (dir, b"to"),
                exclusive: false,
            },
        )
        .unwrap();
        for id in [src, dir, from, to] {
            assert_eq!(b.mounted().origin(id), Origin::Touched);
        }
        let frozen = mount(fork(&branch)?.1)?;
        assert_eq!(frozen.lookup(dir, b"to"), Some(from));
        assert_eq!(frozen.lookup(src, b"from"), None);
        assert!(b.detached(to));
        assert_eq!(b.read(to, 0, 100).unwrap().as_ref(), b"victim");
        b.unpin(to, 1).unwrap();

        // After the next freeze the original S can be collected. X is still
        // unchanged relative to B's starting point, wherever its row now lives.
        fork(&branch)?;
        b.shadow(&[
            (x, Origin::Candidate(base), b"x"),
            (from, Origin::Touched, b"source"),
        ]);
        b.write(x, 0, b"B");
        b.shadow(&[
            (x, Origin::Touched, b"B"),
            (lib, Origin::Candidate(base), b"base"),
        ]);
        assert_eq!(b.mounted().stats().1, 5);
        assert_eq!(a.read(x, 0, 1).unwrap().as_ref(), b"x");

        // Reusing a name cannot rebind an unlinked file descriptor.
        b.pin([lib]);
        b.change_name((src, b"lib"), Change::Remove { directory: false })
            .unwrap();
        let replacement = b.create((src, b"lib"));
        assert_ne!(lib, replacement);
        b.write(replacement, 0, b"new");
        b.shadow(&[
            (lib, Origin::Touched, b"base"),
            (replacement, Origin::New, b"new"),
        ]);
        b.unpin(lib, 1).unwrap();
        drop(b);
        let remount = mount(id)?;
        assert_eq!(remount.lookup(src, b"lib"), Some(replacement));
        remount.shadow(&[
            (replacement, Origin::Unknown, b"new"),
            (x, Origin::Unknown, b"B"),
        ]);
        drop((remount, a, sibling, frozen));

        for ws in workspaces.iter().rev() {
            let guard = rt.block_on(Guard::resolve(&mut db, ws))?;
            rt.block_on(guard.reclaim(&mut db, Some(ws)))?;
        }
        Ok(())
    })
    .await?
}
