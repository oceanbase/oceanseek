//! P4 keeps kernel TTLs at zero. Revalidate positive answers locally under
//! the same layer lock that orders their publication and invalidation.
use super::*;
use crate::{namespace::BATCH, object::Attributes};
use std::collections::BTreeMap;

// Leave room for traversal of ancestors while processing a full page.
// Names may survive attribute invalidation. Neither index grows unbounded.
const LIMIT: usize = 2 * BATCH;

#[derive(Default)]
pub(super) struct Window {
    attrs: HashMap<u64, Attributes>,
    dirs: HashMap<u64, BTreeMap<Vec<u8>, u64>>,
    names: usize,
}

impl Window {
    fn stat(&self, id: u64) -> Option<Metadata> {
        Some(Metadata {
            id,
            attr: *self.attrs.get(&id)?,
        })
    }

    fn lookup(&self, parent: u64, name: &[u8]) -> Option<Metadata> {
        self.stat(*self.dirs.get(&parent)?.get(name)?)
    }

    fn remember(&mut self, node: Metadata) {
        if self.attrs.len() == LIMIT && !self.attrs.contains_key(&node.id) {
            self.attrs.clear();
        }
        self.attrs.insert(node.id, node.attr);
    }

    fn extend<'a>(
        &mut self,
        parent: u64,
        rows: impl ExactSizeIterator<Item = (&'a [u8], u64, Option<Attributes>)>,
    ) {
        // Rotate before publication so we never discard half a new batch.
        debug_assert!(rows.len() <= BATCH);
        if self.names + rows.len() > LIMIT {
            self.dirs.clear();
            self.names = 0;
        }
        if self.attrs.len() + rows.len() > LIMIT {
            self.attrs.clear();
        }
        for (name, id, attr) in rows {
            let Some(attr) = attr else { continue };
            let dir = self.dirs.entry(parent).or_default();
            if dir.insert(name.to_vec(), id).is_none() {
                self.names += 1;
            }
            self.attrs.insert(id, attr);
        }
    }

    fn plus(&mut self, parent: u64, rows: &[Entry]) {
        self.extend(
            parent,
            rows.iter()
                .map(|row| (row.name.as_slice(), row.file_id, row.attributes)),
        );
    }

    // P0's complete transaction write set includes both parents of a
    // rename and any replaced inode, even for new IDs and dirty remounts.
    pub(super) fn invalidate(&mut self, touched: &[u64]) {
        for id in touched {
            self.attrs.remove(id);
            if let Some(dir) = self.dirs.remove(id) {
                self.names -= dir.len();
            }
        }
    }
}

// A repeated path component should not displace the adapter's ordered
// sibling scan. Only a new range probe advances that window.
pub(crate) enum Probe {
    Hit(Metadata),
    Rows(Siblings),
}

impl VolumeSession {
    // One admission and deadline. Each hit, SQL read and publication stays
    // inside the same read guard. No window mutex spans a database operation.
    fn metadata<T>(
        &self,
        cached: impl FnOnce(&Window) -> Option<T>,
        query: impl AsyncFnOnce(&mut Conn, View) -> mysql_async::Result<T>,
    ) -> Result<T> {
        self.runtime.block_on(async {
            let read = self.read_plan(&[]).await?;
            if let Some(window) = &self.metadata
                && let Some(hit) = cached(&window.lock().unwrap())
            {
                read.check_deadline()?;
                return Ok(hit);
            }
            read.direct(0, query).await
        })
    }

    pub(crate) fn probe(&self, parent: u64, name: &[u8], prefetch: bool) -> Result<Probe> {
        self.metadata(
            |w| w.lookup(parent, name).map(Probe::Hit),
            async |db, view| {
                let rows = view.namespace().probe(db, parent, name, prefetch).await?;
                if let Some(cache) = &self.metadata {
                    cache.lock().unwrap().extend(
                        parent,
                        rows.iter()
                            .map(|(name, node)| (name.as_slice(), node.id, Some(node.attr))),
                    );
                }
                Ok(Probe::Rows(rows))
            },
        )
    }

    pub(crate) fn stat(&self, id: u64) -> Result<Metadata> {
        self.metadata(
            |w| w.stat(id).map(Some),
            async |db, view| {
                let node = view.object(id).stat(db).await?;
                if let (Some(cache), Some(node)) = (&self.metadata, node) {
                    cache.lock().unwrap().remember(node);
                }
                Ok(node)
            },
        )?
        .ok_or(Failure(Errno::ENOENT))
    }

    fn view<T>(
        &self,
        query: impl AsyncFnOnce(&mut Conn, View) -> mysql_async::Result<T>,
    ) -> Result<T> {
        self.runtime
            .block_on(async { self.read_plan(&[]).await?.direct(0, query).await })
    }

    pub(crate) fn dots(&self, id: u64) -> Result<[Metadata; 2]> {
        self.view(async |db, v| v.namespace().dots(db, id).await)?
            .ok_or(Failure(Errno::ENOENT))
    }

    pub(crate) fn preview(&self, cursor: &mut Directory) -> Result<()> {
        self.view(async |db, v| {
            let parent = cursor.parent();
            let rows = cursor.preview(db, v.namespace()).await?;
            if let Some(cache) = &self.metadata {
                cache.lock().unwrap().plus(parent, rows);
            }
            Ok(())
        })
    }

    pub(crate) fn page<'a>(
        &self,
        cursor: &'a mut Directory,
        offset: u64,
        plus: bool,
    ) -> Result<&'a [Entry]> {
        self.view(async move |db, v| {
            let parent = cursor.parent();
            let rows = cursor.page(db, v.namespace(), offset, plus).await?;
            if plus && let Some(cache) = &self.metadata {
                cache.lock().unwrap().plus(parent, rows);
            }
            Ok(rows)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> Metadata {
        (id, 0o100644, 7, 1, 2).into()
    }

    #[test]
    fn private_changes_invalidate_names_and_attributes_independently() {
        let mut w = Window::default();
        for parent in [1, 2, 3] {
            let id = 100 + parent;
            w.extend(
                parent,
                std::iter::once((&[0xff][..], id, Some(node(id).attr))),
            );
        }
        w.invalidate(&[101]);
        assert!(w.lookup(1, &[0xff]).is_none());
        let mut updated = node(101);
        updated.attr.size = 9;
        w.remember(updated);
        assert_eq!(w.lookup(1, &[0xff]), Some(updated));

        w.invalidate(&[101, 1, 2, 102]);
        w.remember(updated);
        assert!(w.lookup(1, &[0xff]).is_none());
        assert!(w.lookup(2, &[0xff]).is_none());
        assert!(w.stat(102).is_none());
        assert_eq!(w.lookup(3, &[0xff]), Some(node(103)));
        assert_eq!(w.names, 1);
    }

    #[test]
    fn pressure_rotates_before_a_full_directory_page() {
        let mut w = Window::default();
        for id in 1..=LIMIT as u64 - 1 {
            w.extend(id, std::iter::once((&b"x"[..], id, Some(node(id).attr))));
        }
        let page: Vec<_> = (0..BATCH as u64)
            .map(|id| Entry {
                file_id: id + 2000,
                name: id.to_be_bytes().into(),
                kind: crate::namespace::REGULAR,
                attributes: Some(node(id).attr),
            })
            .collect();
        w.plus(10, &page);
        w.plus(10, &page);
        assert_eq!((w.names, w.attrs.len()), (BATCH, BATCH));
        for row in &page {
            assert_eq!(w.lookup(10, &row.name), Some(node(row.file_id)));
        }
        assert!(w.lookup(10, b"x").is_none());
    }
}
