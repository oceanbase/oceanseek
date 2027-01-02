use mysql_async::{Conn, Result, prelude::Queryable};

/// Opaque, never reused. The control plane allocates IDs before registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Volume(pub [u8; 16]);

pub const ROOT: u64 = 1;

impl std::str::FromStr for Volume {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let hex = value
            .strip_prefix("ofs_v_")
            .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or("expected ofs_v_ followed by 32 hexadecimal digits")?;
        Ok(Self(u128::from_str_radix(hex, 16).unwrap().to_be_bytes()))
    }
}

impl Volume {
    pub fn database(self) -> String {
        format!("ofs_v_{:032x}", u128::from_be_bytes(self.0))
    }

    pub(crate) async fn create_tables(self, db: &mut impl Queryable) -> Result<()> {
        let name = self.database();
        db.query_drop(format!("CREATE DATABASE {name}")).await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.entries (
            layer_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
            parent_id BIGINT UNSIGNED NOT NULL,
            name VARBINARY(255) NOT NULL,
            file_id BIGINT UNSIGNED NOT NULL,
            kind TINYINT UNSIGNED NOT NULL,
            PRIMARY KEY (layer_id,parent_id, name)
        )"
        ))
        .await?;
        db.query_drop(format!(
            "CREATE TABLE {name}.files (
            layer_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
            id BIGINT UNSIGNED NOT NULL,
            parent_id BIGINT UNSIGNED NULL,
            mode SMALLINT UNSIGNED NOT NULL,
            size BIGINT UNSIGNED NOT NULL,
            mtime_ns BIGINT NOT NULL,
            ctime_ns BIGINT NOT NULL,
            content LONGBLOB NULL,
            PRIMARY KEY (layer_id,id)
        )"
        ))
        .await
    }

    pub(crate) async fn verify_root(self, db: &mut Conn) -> anyhow::Result<()> {
        let name = self.database();
        let root: Option<(u16, Option<u64>)> = db
            .exec_first(
                format!(
                    "SELECT f.mode,e.file_id FROM {name}.files f
                 LEFT JOIN {name}.entries e ON e.layer_id=0 AND e.parent_id=0
                 WHERE f.layer_id=0 AND f.id=? AND f.parent_id=f.id LIMIT 1"
                ),
                (ROOT,),
            )
            .await?;
        let (mode, detached) = root.ok_or_else(|| anyhow::anyhow!("missing root directory"))?;
        anyhow::ensure!(mode & 0o170000 == 0o040000, "invalid root directory");
        anyhow::ensure!(
            detached.is_none(),
            "invalid imported layer with detached objects"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_identifiers_are_fixed_width_and_byte_ordered() {
        let v = Volume(0x1234abcdef_u128.to_be_bytes());
        assert_eq!(v.database().parse(), Ok(v));
        assert!("ofs_v_1".parse::<Volume>().is_err());
        assert!(format!("{};", v.database()).parse::<Volume>().is_err());
        assert_eq!(v.database(), "ofs_v_00000000000000000000001234abcdef");
        assert_eq!(
            Volume([255; 16]).database(),
            format!("ofs_v_{}", "f".repeat(32))
        );
    }
}
