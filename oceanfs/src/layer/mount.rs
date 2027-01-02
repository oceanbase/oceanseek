//! A conservative, mount-local record relative to the original clean view.
//! A candidate is a prediction about an already resolved object, never a pin
//! on the old shared layer or permission to query it after a fork.
use super::View;
#[cfg(target_os = "linux")]
use super::{lock_binding, reserve};
#[cfg(target_os = "linux")]
use crate::{
    fs::{Failure, Result},
    volume::Volume,
};
#[cfg(target_os = "linux")]
use mysql_async::{Conn, Transaction, prelude::Queryable};
#[cfg(target_os = "linux")]
use nix::errno::Errno;
use std::collections::HashSet;

const LEASE: u64 = 256;
const MAX_TOUCHED: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    Unknown,
    New,
    Touched,
    Candidate(View),
}

pub(crate) struct Mounted {
    writer: Writer,
    base: Option<View>,
    touched: HashSet<u64>,
}

impl Mounted {
    pub fn new(view: View) -> Self {
        Self {
            writer: Writer::new(view),
            base: (!view.legacy && view.head.is_none()).then_some(view),
            touched: HashSet::new(),
        }
    }

    pub fn view(&self) -> View {
        self.writer.view
    }

    pub fn stage(&self) -> Writer {
        self.writer.clone()
    }

    pub fn origin(&self, id: u64) -> Origin {
        if id == 0 {
            return Origin::Unknown;
        }
        let Some(base) = self.base else {
            return Origin::Unknown;
        };
        if self.writer.first_lease.is_some_and(|start| id >= start) {
            Origin::New
        } else if self.touched.contains(&id) {
            Origin::Touched
        } else {
            Origin::Candidate(base)
        }
    }

    #[cfg(all(test, target_os = "linux"))]
    pub fn stats(&self) -> (Option<u64>, usize) {
        (self.writer.first_lease, self.touched.len())
    }

    // Called under the session write lock only after a successful COMMIT.
    // Only the writer is staged per transaction, never the accumulated set.
    pub fn publish(&mut self, writer: Writer, ids: impl IntoIterator<Item = u64>) {
        self.writer = writer;
        if self.base.is_none() {
            return;
        }
        for id in ids {
            if !matches!(self.origin(id), Origin::Candidate(_)) {
                continue;
            }
            if self.touched.len() == MAX_TOUCHED || self.touched.try_reserve(1).is_err() {
                // Evicting a single ID would turn a private edit into a candidate.
                self.base = None;
                self.touched = HashSet::new();
                break;
            }
            self.touched.insert(id);
        }
    }
}

/// A mounted workspace can keep unused IDs across forks. The whole lease
/// belongs to this worker, even when the current head becomes shared.
/// Only publish the new range and view locally after their transaction commits.
#[derive(Clone)]
pub(crate) struct Writer {
    pub view: View,
    unused: std::ops::Range<u64>,
    first_lease: Option<u64>,
}

impl Writer {
    pub fn new(view: View) -> Self {
        Self {
            view,
            unused: 0..0,
            first_lease: None,
        }
    }

    fn lease(&mut self, start: u64) {
        // Never advance this boundary, even after a fork or a gap between leases.
        self.first_lease.get_or_insert(start);
        self.unused = start..start + LEASE;
    }

    // A stalled COMMIT must not hold the store allocator across workspaces.
    // An isolated mount can need at most two IDs per change (new head after
    // fork, then CREATE). Reserve them with a single autocommit UPDATE on
    // the same connection. Losing its reply can only leave an unused gap.
    #[cfg(target_os = "linux")]
    pub async fn prepare_change(&mut self, db: &mut Conn) -> Result<()> {
        if self.unused.end - self.unused.start >= 2 {
            return Ok(());
        }
        db.exec_drop(
            "UPDATE oceanfs_catalog.stores SET next_id=LAST_INSERT_ID(next_id+?)
             WHERE store_id=? AND next_id<=?",
            (LEASE, self.view.store.0.as_slice(), u64::MAX - LEASE),
        )
        .await?;
        if db.affected_rows() != 1 {
            return Err(Failure(Errno::EOVERFLOW));
        }
        let end = db
            .last_insert_id()
            .filter(|n| *n > LEASE)
            .ok_or(Failure(Errno::EIO))?;
        self.lease(end - LEASE);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub async fn allocate(&mut self, tx: &mut Transaction<'_>) -> Result<u64> {
        if let Some(id) = self.unused.next() {
            return Ok(id);
        }
        let start = reserve(tx, self.view.store, LEASE)
            .await
            .map_err(|_| Failure(Errno::EIO))?;
        self.lease(start);
        Ok(self.unused.next().unwrap())
    }

    // The binding lock is also held during fork. Refresh even when the
    // worker still has unused IDs, as the previous head may now be frozen.
    #[cfg(target_os = "linux")]
    pub async fn lock(&mut self, tx: &mut Transaction<'_>, id: Volume) -> Result<()> {
        self.view = lock_binding(tx, id)
            .await?
            .filter(|v| v.store == self.view.store)
            .ok_or(Failure(Errno::ESTALE))?;
        if self.view.head.is_none() {
            let head = self.allocate(tx).await?;
            tx.exec_drop(
                "UPDATE oceanfs_catalog.volumes SET head_layer=?
                 WHERE volume_id=? AND workspace IS NOT NULL AND head_layer IS NULL",
                (head, id.0.as_slice()),
            )
            .await?;
            if tx.affected_rows() != 1 {
                return Err(Failure(Errno::ESTALE));
            }
            self.view.head = Some(head);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::Volume;

    const BASE: View = View {
        store: Volume([9; 16]),
        legacy: false,
        shared: Some(41),
        head: None,
    };

    #[test]
    fn a_discarded_writer_does_not_publish_a_boundary_or_a_head() {
        let mut mount = Mounted::new(BASE);
        let mut failed = mount.stage();
        failed.lease(1000);
        failed.view.head = failed.unused.next();
        assert_ne!(failed.view, mount.writer.view);
        assert_eq!(mount.view(), BASE);
        assert_eq!(mount.writer.first_lease, None);
        assert_eq!(mount.writer.unused.next(), None);

        let mut retry = mount.stage();
        retry.lease(1256);
        retry.view.head = retry.unused.next();
        mount.publish(retry, [1257, 3]);
        assert_eq!(mount.writer.first_lease, Some(1256));
        assert_eq!(mount.origin(1257), Origin::New);
        assert_eq!(mount.origin(3), Origin::Touched);
    }

    #[test]
    fn artifacts_and_repeated_forks_do_not_grow_the_set_or_move_the_boundary() {
        let mut mount = Mounted::new(BASE);
        let mut start = 1000;
        let mut writer = mount.stage();
        writer.lease(start);
        writer.view.head = writer.unused.next();
        mount.publish(writer, 10..30);
        let mut allocate = |writer: &mut Writer| {
            writer.unused.next().unwrap_or_else(|| {
                start += 512; // a sibling reserved the intervening range
                writer.lease(start);
                writer.unused.next().unwrap()
            })
        };
        for i in 0..300_000 {
            let mut writer = mount.stage();
            if i % 1000 == 999 {
                writer.view.shared = writer.view.head;
                writer.view.head = Some(allocate(&mut writer));
            }
            let id = allocate(&mut writer);
            mount.publish(writer, [id, 2]);
            assert_eq!(mount.origin(id), Origin::New);
        }
        assert_eq!(mount.origin(1001), Origin::New);
        assert_eq!(mount.origin(10), Origin::Touched);
        assert_eq!(mount.origin(42), Origin::Candidate(BASE));
        assert_eq!(mount.touched.len(), 21);
    }

    #[test]
    fn child_starts_from_its_own_base_while_parent_reuses_the_lease() {
        let mut parent = Mounted::new(BASE);
        let mut writer = parent.stage();
        writer.lease(1000);
        writer.view.head = writer.unused.next();
        let x = writer.unused.next().unwrap();
        parent.publish(writer, [x, 2]);
        let child_base = View {
            shared: Some(1000),
            ..BASE
        };
        let mut child = Mounted::new(child_base);
        assert_eq!(child.origin(x), Origin::Candidate(child_base));
        let mut writer = parent.stage();
        writer.view.shared = child_base.shared;
        writer.view.head = writer.unused.next();
        let y = writer.unused.next().unwrap();
        parent.publish(writer, [y, 2]);
        let mut writer = child.stage();
        writer.lease(1256);
        writer.view.head = writer.unused.next();
        child.publish(writer, [x]);
        assert_eq!(child.origin(x), Origin::Touched);
        assert_eq!(parent.origin(x), Origin::New);
        assert_eq!(parent.origin(y), Origin::New);
        assert_eq!(parent.origin(2), Origin::Touched);
        assert_eq!(child.origin(2), Origin::Candidate(child_base));
    }

    #[test]
    fn overflow_and_dirty_remount_stay_unknown_across_forks() {
        let mut mount = Mounted::new(BASE);
        let mut writer = mount.stage();
        writer.view.head = Some(9000);
        let dirty = Mounted::new(writer.view);
        mount.publish(writer.clone(), 1..=MAX_TOUCHED as u64);
        mount.publish(writer.clone(), [1, 1, 0]);
        assert_eq!(mount.origin(1), Origin::Touched);
        mount.publish(writer, [5000]);
        for mut unknown in [mount, dirty] {
            assert_eq!(unknown.touched.capacity(), 0);
            unknown.publish(Writer::new(BASE), [1]);
            assert_eq!(unknown.origin(1), Origin::Unknown);
            assert_eq!(unknown.origin(2), Origin::Unknown);
        }
    }
}
