//! One-shot hints from ordered metadata queries. Listing never loads file data.
//! The first read of a group fetches small siblings together, then each reply
//! transfers its bytes to the Linux page cache.
use crate::fs;
use crate::namespace::{DIRECTORY, Entry, REGULAR, Siblings};
use crate::object::{Attributes, Contents, Metadata, SMALL_BATCH, SMALL_FILE};
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

const DIRECTORIES: usize = 512;

#[derive(Default)]
pub(super) struct Scan(Mutex<Window>);

#[derive(Default)]
struct Window {
    epoch: u64,
    dots: HashMap<u64, [Metadata; 2]>,
    gaps: HashMap<u64, std::ops::Range<Vec<u8>>>,
    groups: VecDeque<Vec<u64>>,
    ready: HashMap<u64, Bytes>,
}

impl Window {
    fn advance(&mut self, epoch: u64) -> bool {
        if epoch > self.epoch {
            *self = Self {
                epoch,
                ..Self::default()
            };
        }
        epoch == self.epoch
    }

    fn group(&mut self, files: impl Iterator<Item = (u64, Attributes)>) {
        let mut ids = files.filter_map(|(id, attr)| {
            (1..=u64::from(SMALL_FILE))
                .contains(&attr.size)
                .then_some(id)
        });
        loop {
            let group: Vec<_> = ids.by_ref().take(SMALL_BATCH).collect();
            if group.len() < 2 {
                break;
            }
            if self.groups.len() == 32 {
                self.groups.pop_front();
            }
            self.groups.push_back(group);
        }
    }

    fn gap(&mut self, parent: u64, start: &[u8], end: &[u8]) {
        if self.gaps.len() == DIRECTORIES {
            self.gaps.clear();
        }
        self.gaps.insert(parent, start.to_vec()..end.to_vec());
    }
}

impl Scan {
    // A lookup miss followed by key K proves [name, K) is empty.
    pub(super) fn gap(&self, epoch: u64, parent: u64, start: &[u8], end: &[u8]) {
        let mut window = self.0.lock().unwrap();
        if window.advance(epoch) {
            window.gap(parent, start, end);
        }
    }

    pub(super) fn take_dots(&self, epoch: u64, id: u64) -> Option<[Metadata; 2]> {
        let mut window = self.0.lock().unwrap();
        if window.epoch != epoch {
            return None;
        }
        window.dots.remove(&id)
    }

    pub(super) fn observe(
        &self,
        epoch: u64,
        parent: u64,
        directory: Option<Metadata>,
        start: u64,
        rows: &[Entry],
    ) {
        let mut window = self.0.lock().unwrap();
        if !window.advance(epoch) {
            return;
        }
        // VARBINARY ordering also proves absence before the first entry.
        if start == 0
            && let Some(row) = rows.first()
        {
            window.gap(parent, &[], &row.name);
        }
        // READDIRPLUS already supplied both nodes needed by a child open.
        if let Some(parent) = directory {
            for row in rows {
                if row.kind == DIRECTORY
                    && let Some(attr) = row.attributes
                {
                    if window.dots.len() == DIRECTORIES {
                        window.dots.clear();
                    }
                    let child = Metadata {
                        id: row.file_id,
                        attr,
                    };
                    window.dots.insert(child.id, [child, parent]);
                }
            }
        }
        window.group(
            rows.iter()
                .filter(|row| row.kind == REGULAR)
                .filter_map(|row| Some((row.file_id, row.attributes?))),
        );
    }

    pub(super) fn siblings(&self, epoch: u64, siblings: &Siblings) {
        let mut window = self.0.lock().unwrap();
        if window.advance(epoch) {
            window.group(
                siblings
                    .values()
                    .filter(|node| node.attr.mode & 0o170000 == 0o100000)
                    .map(|node| (node.id, node.attr)),
            );
        }
    }

    pub(super) fn missing(&self, epoch: u64, parent: u64, name: &[u8]) -> bool {
        let window = self.0.lock().unwrap();
        window.epoch == epoch
            && window
                .gaps
                .get(&parent)
                .is_some_and(|gap| gap.start.as_slice() <= name && name < gap.end.as_slice())
    }

    pub(super) fn read(
        &self,
        epoch: u64,
        id: u64,
        fetch: impl FnOnce(Vec<u64>) -> fs::Result<Contents>,
    ) -> Option<fs::Result<Bytes>> {
        let group = {
            let mut window = self.0.lock().unwrap();
            if window.epoch != epoch {
                return None;
            }
            if let Some(bytes) = window.ready.remove(&id) {
                return Some(Ok(bytes));
            }
            let index = window.groups.iter().position(|ids| ids.contains(&id))?;
            window.groups.remove(index)?
        };
        // Only a miss permits a range read. Retrying a failed batch would
        // hide the error and start a second timeout for the same request.
        let rows = match fetch(group) {
            Ok(rows) => rows,
            Err(error) => return Some(Err(error)),
        };
        let mut window = self.0.lock().unwrap();
        if window.epoch != epoch {
            return None;
        }
        // At most 64 undelivered files (256 KiB) per mount.
        if window.ready.len() + rows.len() > 64 {
            window.ready.clear();
        }
        window.ready.extend(rows);
        window.ready.remove(&id).map(Ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namespace::SYMLINK;

    fn file(id: u64, size: u64) -> Entry {
        Entry {
            name: vec![id as u8],
            file_id: id,
            kind: REGULAR,
            attributes: Some(Attributes {
                mode: 0o100644,
                size,
                mtime_ns: 0,
                ctime_ns: 0,
            }),
        }
    }

    #[test]
    fn directory_hints_are_single_use_and_cannot_cross_a_rename() {
        let scan = Scan::default();
        let parent = |id| Some(Metadata::from((id, 0o40755, 0, 0, 0)));
        let mut rows = [file(3, 0), file(4, 1)];
        rows[0].kind = DIRECTORY;
        scan.observe(0, 1, parent(1), 0, &rows);
        assert!(scan.take_dots(0, 4).is_none());
        assert!(scan.take_dots(1, 3).is_none());
        scan.observe(1, 2, parent(2), 0, &rows);
        scan.observe(0, 1, parent(1), 0, &rows);
        assert_eq!(scan.take_dots(1, 3).unwrap().map(|n| n.id), [3, 2]);
        assert!(scan.take_dots(1, 3).is_none());
    }

    #[test]
    fn lookup_gap_is_half_open_and_invalidated_by_writes() {
        let scan = Scan::default();
        scan.gap(1, 7, b"b", b"d");
        assert!(!scan.missing(1, 7, b"a"));
        assert!(scan.missing(1, 7, b"b"));
        assert!(scan.missing(1, 7, b"c"));
        assert!(!scan.missing(1, 7, b"d"));
        assert!(!scan.missing(2, 7, b"c"));
    }

    #[test]
    fn only_the_first_page_proves_absence() {
        let scan = Scan::default();
        let rows = [file(0x80, 1)];
        scan.observe(1, 2, None, 4, &rows);
        assert!(!scan.missing(1, 2, b".ignore"));
        scan.observe(1, 2, None, 0, &rows);
        assert!(scan.missing(1, 2, b".ignore"));
        assert!(!scan.missing(1, 2, &[0x80]));
        assert!(!scan.missing(1, 2, &[0xff]));
        assert!(!scan.missing(1, 3, b".ignore"));
        assert!(!scan.missing(2, 2, b".ignore"));
    }

    #[test]
    fn handoff_is_single_use_and_only_includes_small_regular_files() {
        let scan = Scan::default();
        let mut rows = [
            file(1, 0),
            file(2, 1),
            file(3, 4097),
            file(4, 1),
            file(5, 4096),
        ];
        rows[3].kind = SYMLINK;
        scan.observe(0, 1, None, 0, &rows);
        let data = scan.read(0, 5, |ids| {
            assert_eq!(ids, [2, 5]);
            Ok(vec![(2, vec![255].into()), (5, vec![0; 4096].into())])
        });
        assert_eq!(data.unwrap().unwrap().len(), 4096);
        assert_eq!(
            scan.read(0, 2, |_| unreachable!())
                .unwrap()
                .unwrap()
                .as_ref(),
            [255]
        );
        assert!(scan.read(0, 2, |_| unreachable!()).is_none());
    }

    #[test]
    fn range_handoff_preserves_name_order_and_skips_non_regular_files() {
        let scan = Scan::default();
        let siblings = Siblings::from([
            (b"a".to_vec(), Metadata::from((7, 0o100644, 4096, 0, 0))),
            (b"b".to_vec(), Metadata::from((2, 0o120777, 12, 0, 0))),
            (b"c".to_vec(), Metadata::from((3, 0o100644, 4097, 0, 0))),
            (b"d".to_vec(), Metadata::from((4, 0o100755, 1, 0, 0))),
        ]);
        scan.siblings(1, &siblings);
        let bytes = scan.read(1, 4, |ids| {
            assert_eq!(ids, [7, 4]);
            Ok(vec![(4, vec![255].into()), (7, vec![1; 4096].into())])
        });
        assert_eq!(bytes.unwrap().unwrap().as_ref(), [255]);
        assert!(scan.read(2, 7, |_| unreachable!()).is_none());
    }

    #[test]
    fn late_batch_cannot_repopulate_a_new_generation() {
        let scan = Scan::default();
        let rows = [file(1, 1), file(2, 1)];
        scan.observe(0, 1, None, 0, &rows);
        let data = scan.read(0, 1, |_| {
            scan.observe(1, 1, None, 0, &[]);
            Ok(vec![(1, vec![1].into()), (2, vec![2].into())])
        });
        assert!(data.is_none());
        scan.observe(0, 1, None, 0, &rows);
        assert!(scan.read(1, 2, |_| unreachable!()).is_none());
    }

    #[test]
    fn failed_batch_returns_the_error_and_consumes_the_group() {
        use nix::errno::Errno;
        let scan = Scan::default();
        let rows: Vec<_> = (1..=32).map(|id| file(id, 1)).collect();
        scan.observe(0, 1, None, 0, &rows);
        let result = scan.read(0, 17, |ids| {
            assert_eq!(ids, (17..=32).collect::<Vec<_>>());
            Err(fs::Failure(Errno::ETIMEDOUT))
        });
        assert!(matches!(result, Some(Err(fs::Failure(Errno::ETIMEDOUT)))));
        assert!(scan.read(0, 18, |_| unreachable!()).is_none());
    }

    #[test]
    fn missing_row_falls_back_but_keeps_its_siblings() {
        let scan = Scan::default();
        scan.observe(0, 1, None, 0, &[file(1, 1), file(2, 1)]);
        assert!(
            scan.read(0, 1, |_| Ok(vec![(2, vec![42].into())]))
                .is_none()
        );
        assert_eq!(
            scan.read(0, 2, |_| unreachable!())
                .unwrap()
                .unwrap()
                .as_ref(),
            [42]
        );
    }
}
