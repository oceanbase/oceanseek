//! Resolve entries and objects independently in a fixed, bounded view.
use crate::volume::Volume;
#[cfg(target_os = "linux")]
use mysql_async::{Result, Transaction, prelude::Queryable};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct View {
    pub store: Volume,
    pub legacy: bool,
    pub(super) shared: Option<u64>,
    pub(super) head: Option<u64>,
}

impl View {
    #[cfg(any(test, target_os = "linux"))]
    pub fn legacy(store: Volume) -> Self {
        Self {
            store,
            legacy: true,
            shared: None,
            head: None,
        }
    }

    #[cfg(target_os = "linux")]
    pub fn private(self) -> Option<u64> {
        self.head
    }

    #[cfg(target_os = "linux")]
    pub fn head(self) -> u64 {
        self.head.expect("mutation without locked private layer")
    }

    fn layers(self) -> impl Iterator<Item = u64> {
        self.head.into_iter().chain(self.shared).chain([0])
    }

    // Layer priority is a property of the view, never the ID. For each key,
    // suppress lower rows even if the winner is a whiteout (file_id=0).
    fn visible(self, table: &str, projection: &str, key: &str, extra: &str) -> String {
        let db = self.store.database();
        if self.legacy {
            return format!("{db}.{table}");
        }
        let mut newer = Vec::new();
        let mut cases = Vec::new();
        for layer in self.layers() {
            let shadow = if newer.is_empty() {
                String::new()
            } else {
                format!(
                    " AND NOT EXISTS (SELECT 1 FROM {db}.{table} n
                    WHERE n.layer_id IN ({}) AND {key})",
                    newer.join(",")
                )
            };
            cases.push(format!("(r.layer_id={layer}{shadow})"));
            newer.push(layer.to_string());
        }
        format!(
            "(SELECT {projection} FROM {db}.{table} r WHERE ({}) {extra})",
            cases.join(" OR ")
        )
    }

    pub fn entries(self) -> String {
        self.visible(
            "entries",
            "r.parent_id,r.name,r.file_id,r.kind",
            "n.parent_id=r.parent_id AND n.name=r.name",
            "AND r.file_id<>0",
        )
    }

    pub fn files(self) -> String {
        self.visible("files", "r.id,r.size,r.content", "n.id=r.id", "")
    }

    pub fn attributes(self) -> String {
        self.visible(
            "files",
            "r.layer_id,r.id,r.parent_id,r.mode,r.size,r.mtime_ns,r.ctime_ns",
            "n.id=r.id",
            "",
        )
    }
}

#[cfg(target_os = "linux")]
impl View {
    pub fn write_filter(self) -> String {
        format!("layer_id={} AND ", self.head())
    }

    /// Bring at most one inherited object into the locked head. SQL copies
    /// the value inside OceanSeek, never through the mount worker.
    pub async fn copy_up(self, tx: &mut Transaction<'_>, id: u64) -> Result<()> {
        let db = self.store.database();
        let head = self.head();
        let base = Self { head: None, ..self };

        tx.exec_drop(
            format!(
                "INSERT INTO {db}.files
            SELECT {head},id,parent_id,mode,size,mtime_ns,ctime_ns,content
            FROM {} f WHERE id=? AND NOT EXISTS
            (SELECT 1 FROM {db}.files h WHERE h.layer_id={head} AND h.id=?)",
                base.visible(
                    "files",
                    "r.id,r.parent_id,r.mode,r.size,r.mtime_ns,r.ctime_ns,r.content",
                    "n.id=r.id",
                    ""
                )
            ),
            (id, id),
        )
        .await
    }

    pub async fn bind(
        self,
        tx: &mut Transaction<'_>,
        key: (u64, &[u8]),
        id: u64,
        kind: u8,
    ) -> Result<()> {
        let db = self.store.database();
        let head = self.head();
        let sql = format!(
            "INSERT INTO {db}.entries (layer_id,parent_id,name,file_id,kind)
             VALUES ({head},?,?,?,?)
             ON DUPLICATE KEY UPDATE file_id=VALUES(file_id),kind=VALUES(kind)"
        );
        tx.exec_drop(sql, (key.0, key.1, id, kind)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_comes_from_the_binding_and_metadata_excludes_bodies() {
        let view = View {
            store: Volume([1; 16]),
            legacy: false,
            shared: Some(31),
            head: Some(8),
        };
        assert_eq!(view.layers().collect::<Vec<_>>(), [8, 31, 0]);
        let entries = view.entries();
        assert!(entries.contains("n.layer_id IN (8,31)"));
        assert!(entries.contains("n.parent_id=r.parent_id AND n.name=r.name"));
        assert!(!entries.contains("n.file_id"));
        assert!(entries.contains("r.file_id<>0"));
        let attrs = view.attributes();
        assert!(attrs.contains("n.id=r.id"));
        assert!(!attrs.contains("content") && !attrs.contains('*'));
    }
}
