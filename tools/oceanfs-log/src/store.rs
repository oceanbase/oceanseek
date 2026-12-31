// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Persistence in a single OceanSeek table.
//!
//! `(kind, id, part) -> data`, where kind 0 holds log records in sequence order and kind 1
//! holds immutable content packs. One table needs one DDL statement on first use, and one
//! insert statement can publish content and the record that refers to it atomically.

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use mysql::prelude::Queryable;
use mysql::{Conn, DriverError, Error, Opts, OptsBuilder, Params, Row, TxOpts, Value};

const LOG: u8 = 0;
const PACK: u8 = 1;
/// Largest value in one row. Keeps statements far below `max_allowed_packet`.
const PART: usize = 2 * 1024 * 1024;
const INSERT: &str = "INSERT INTO ofs_store (kind, id, part, data) VALUES ";

const CREATE: &str = "CREATE TABLE IF NOT EXISTS ofs_store (kind TINYINT NOT NULL, id BIGINT NOT NULL, \
                      part INT NOT NULL, data LONGBLOB NOT NULL, PRIMARY KEY (kind, id, part))";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// Another process wrote the same key.
    Conflict,
    /// The server rejected the request. Repeating it cannot help.
    Rejected(String),
    /// The connection failed. The outcome of a write is unknown.
    Unavailable(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            StoreError::Conflict => write!(f, "another OceanFS process changed this database"),
            StoreError::Rejected(e) | StoreError::Unavailable(e) => write!(f, "OceanSeek: {e}"),
        }
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;
pub type Pack = (u64, Vec<u8>);

pub trait Store: Send + Sync {
    /// Return all log records in order, creating the schema if needed.
    fn load(&self) -> Result<Vec<(u64, Vec<u8>)>>;
    /// Atomically add packs and one log record. With `truncate`, also delete older records.
    fn append(&self, seq: u64, record: &[u8], packs: &[Pack], truncate: bool) -> Result<()>;
    fn read_record(&self, seq: u64) -> Result<Option<Vec<u8>>>;
    fn put_packs(&self, packs: &[Pack]) -> Result<()>;
    fn get_pack(&self, id: u64) -> Result<Option<Vec<u8>>>;
    fn pack_ids(&self) -> Result<Vec<u64>>;
    fn delete_packs(&self, ids: &[u64]) -> Result<()>;
    /// Rows and bytes of log records and of packs.
    fn usage(&self) -> Result<[(u64, u64); 2]>;
    /// Open a spare connection ahead of use.
    fn warm(&self) {}
}

#[derive(Clone, Debug, Hash)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
}

impl Config {
    pub fn from_env() -> std::result::Result<Config, String> {
        let get = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.into());
        let database = get("OCEANFS_DATABASE", "oceanfs");
        if database.is_empty() || !database.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err("OCEANFS_DATABASE may contain only letters, digits and underscores".into());
        }
        Ok(Config {
            host: get("OCEANFS_HOST", "127.0.0.1"),
            port: get("OCEANFS_PORT", "2881").parse().map_err(|_| "OCEANFS_PORT is not a port number")?,
            user: get("OCEANFS_USER", "root"),
            password: get("OCEANFS_PASSWORD", ""),
            database,
        })
    }
}

pub struct OceanSeek {
    config: Config,
    /// Reserved for the log, so that a fork never waits for a connection.
    primary: Mutex<Option<Conn>>,
    idle: Mutex<Vec<Conn>>,
}

fn classify(error: Error) -> StoreError {
    match &error {
        Error::MySqlError(e) if e.code == 1062 => StoreError::Conflict,
        // Lock timeouts, deadlocks, leader changes and overload pass with time.
        Error::MySqlError(e) if matches!(e.code, 1040 | 1053 | 1205 | 1213 | 4000..=9999) => {
            StoreError::Unavailable(e.to_string())
        }
        Error::MySqlError(e) => StoreError::Rejected(e.to_string()),
        Error::DriverError(DriverError::PacketTooLarge) => StoreError::Rejected(error.to_string()),
        _ => StoreError::Unavailable(error.to_string()),
    }
}

impl OceanSeek {
    pub fn new(config: Config) -> OceanSeek {
        OceanSeek { config, primary: Mutex::new(None), idle: Mutex::new(Vec::new()) }
    }

    fn options(&self, database: bool) -> Opts {
        let c = &self.config;
        OptsBuilder::new()
            .ip_or_hostname(Some(&c.host))
            .tcp_port(c.port)
            .user(Some(&c.user))
            .pass(Some(&c.password))
            .db_name(database.then_some(&c.database))
            .prefer_socket(false)
            .tcp_connect_timeout(Some(Duration::from_secs(5)))
            .read_timeout(Some(Duration::from_secs(60)))
            .write_timeout(Some(Duration::from_secs(60)))
            .into()
    }

    fn connect(&self) -> std::result::Result<Conn, Error> {
        match Conn::new(self.options(true)) {
            Err(Error::MySqlError(e)) if e.code == 1049 => {
                let mut conn = Conn::new(self.options(false))?;
                conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{}`", self.config.database))?;
                Conn::new(self.options(true))
            }
            other => other,
        }
    }

    /// Run `f` on an idle connection. Only a connection that worked returns to the pool.
    fn with<T>(&self, f: impl FnOnce(&mut Conn) -> std::result::Result<T, Error>) -> Result<T> {
        let idle = self.idle.lock().unwrap().pop();
        let mut conn = match idle {
            Some(conn) => conn,
            None => self.connect().map_err(classify)?,
        };
        let result = f(&mut conn);
        if matches!(result, Ok(_) | Err(Error::MySqlError(_))) {
            self.idle.lock().unwrap().push(conn);
        } else {
            // The server may have restarted, which breaks every idle connection.
            self.idle.lock().unwrap().clear();
        }
        result.map_err(classify)
    }

    /// Run `f` on the log connection.
    fn with_primary<T>(&self, f: impl FnOnce(&mut Conn) -> std::result::Result<T, Error>) -> Result<T> {
        let mut slot = self.primary.lock().unwrap();
        let mut conn = match slot.take() {
            Some(conn) => conn,
            None => self.connect().map_err(classify)?,
        };
        let result = f(&mut conn);
        if matches!(result, Ok(_) | Err(Error::MySqlError(_))) {
            *slot = Some(conn);
        }
        result.map_err(classify)
    }

    pub fn execute(&self, sql: &str) -> Result<()> {
        self.with(|c| c.query_drop(sql))
    }
}

fn parts(kind: u8, id: u64, data: &[u8]) -> impl Iterator<Item = (u8, u64, u32, &[u8])> {
    // An empty value still needs one row.
    let count = data.len().div_ceil(PART).max(1);
    (0..count).map(move |i| (kind, id, i as u32, &data[i * PART..data.len().min((i + 1) * PART)]))
}

fn insert(conn: &mut impl Queryable, rows: &[(u8, u64, u32, &[u8])]) -> std::result::Result<(), Error> {
    let mut sql = String::with_capacity(INSERT.len() + rows.len() * 10);
    sql.push_str(INSERT);
    let mut values = Vec::with_capacity(rows.len() * 4);
    for (i, (kind, id, part, data)) in rows.iter().enumerate() {
        sql.push_str(if i == 0 { "(?,?,?,?)" } else { ",(?,?,?,?)" });
        values.extend([Value::from(*kind), Value::from(*id), Value::from(*part), Value::from(*data)]);
    }
    conn.exec_drop(sql, Params::Positional(values))
}

fn join(rows: Vec<Row>) -> Vec<(u64, Vec<u8>)> {
    let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
    for row in rows {
        let (id, data): (u64, Vec<u8>) = mysql::from_row(row);
        match out.last_mut() {
            Some((last, value)) if *last == id => value.extend_from_slice(&data),
            _ => out.push((id, data)),
        }
    }
    out
}

const SELECT_LOG: &str = "SELECT id, data FROM ofs_store WHERE kind = 0 ORDER BY id, part";
const SELECT_ONE: &str = "SELECT id, data FROM ofs_store WHERE kind = ? AND id = ? ORDER BY part";

impl Store for OceanSeek {
    fn load(&self) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut conn = self.connect().map_err(classify)?;
        let rows = match conn.query::<Row, _>(SELECT_LOG) {
            Err(Error::MySqlError(e)) if e.code == 1146 => {
                conn.query_drop(CREATE).map_err(classify)?;
                conn.query(SELECT_LOG)
            }
            other => other,
        };
        let log = join(rows.map_err(classify)?);
        *self.primary.lock().unwrap() = Some(conn);
        Ok(log)
    }

    fn append(&self, seq: u64, record: &[u8], packs: &[Pack], truncate: bool) -> Result<()> {
        let mut rows: Vec<_> = packs.iter().flat_map(|(id, data)| parts(PACK, *id, data)).collect();
        rows.extend(parts(LOG, seq, record));
        self.with_primary(|c| {
            let bytes: usize = rows.iter().map(|r| r.3.len()).sum();
            if !truncate && packs.is_empty() && record.len() <= 4096 {
                // Such as a fork. A literal takes one round trip and no prepared statement.
                let hex: String = record.iter().map(|b| format!("{b:02x}")).collect();
                return c.query_drop(format!("{INSERT}({LOG},{seq},0,x'{hex}')"));
            }
            if !truncate && bytes <= 2 * PART {
                return insert(c, &rows);
            }
            let mut tx = c.start_transaction(TxOpts::default())?;
            for row in &rows {
                insert(&mut tx, std::slice::from_ref(row))?;
            }
            if truncate {
                tx.exec_drop("DELETE FROM ofs_store WHERE kind = 0 AND id < ?", (seq,))?;
            }
            tx.commit()
        })
    }

    fn read_record(&self, seq: u64) -> Result<Option<Vec<u8>>> {
        self.with(|c| Ok(join(c.exec(SELECT_ONE, (LOG, seq))?).pop().map(|(_, data)| data)))
    }

    fn put_packs(&self, packs: &[Pack]) -> Result<()> {
        let rows: Vec<_> = packs.iter().flat_map(|(id, data)| parts(PACK, *id, data)).collect();
        self.with(|c| insert(c, &rows))
    }

    fn get_pack(&self, id: u64) -> Result<Option<Vec<u8>>> {
        self.with(|c| Ok(join(c.exec(SELECT_ONE, (PACK, id))?).pop().map(|(_, data)| data)))
    }

    fn pack_ids(&self) -> Result<Vec<u64>> {
        self.with(|c| c.query("SELECT id FROM ofs_store WHERE kind = 1 AND part = 0"))
    }

    fn delete_packs(&self, ids: &[u64]) -> Result<()> {
        for ids in ids.chunks(200) {
            let list = ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
            self.with(|c| c.query_drop(format!("DELETE FROM ofs_store WHERE kind = 1 AND id IN ({list})")))?;
        }
        Ok(())
    }

    fn usage(&self) -> Result<[(u64, u64); 2]> {
        let sum = |kind: u8| {
            let sql = "SELECT COUNT(*), CAST(COALESCE(SUM(LENGTH(data)), 0) AS UNSIGNED) FROM ofs_store WHERE kind = ?";
            self.with(|c| Ok(c.exec_first(sql, (kind,))?.unwrap_or((0, 0))))
        };
        Ok([sum(LOG)?, sum(PACK)?])
    }

    fn warm(&self) {
        if let Ok(conn) = self.connect() {
            self.idle.lock().unwrap().push(conn);
        }
    }
}

/// An in-memory store for tests, with switchable faults.
#[derive(Default)]
pub struct Memory {
    pub log: Mutex<std::collections::BTreeMap<u64, Vec<u8>>>,
    pub packs: Mutex<std::collections::BTreeMap<u64, Vec<u8>>>,
    /// Number of coming writes that fail before they take effect.
    pub fail_before: Mutex<u32>,
    /// Number of coming writes that take effect but report a lost connection.
    pub fail_after: Mutex<u32>,
}

fn countdown(counter: &Mutex<u32>) -> Result<()> {
    let mut left = counter.lock().unwrap();
    if *left > 0 {
        *left -= 1;
        return Err(StoreError::Unavailable("injected failure".into()));
    }
    Ok(())
}

impl Store for Memory {
    fn load(&self) -> Result<Vec<(u64, Vec<u8>)>> {
        Ok(self.log.lock().unwrap().iter().map(|(k, v)| (*k, v.clone())).collect())
    }

    fn append(&self, seq: u64, record: &[u8], packs: &[Pack], truncate: bool) -> Result<()> {
        countdown(&self.fail_before)?;
        let mut log = self.log.lock().unwrap();
        if log.contains_key(&seq) {
            return Err(StoreError::Conflict);
        }
        self.packs.lock().unwrap().extend(packs.iter().cloned());
        if truncate {
            log.clear();
        }
        log.insert(seq, record.to_vec());
        countdown(&self.fail_after)
    }

    fn read_record(&self, seq: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.log.lock().unwrap().get(&seq).cloned())
    }

    fn put_packs(&self, packs: &[Pack]) -> Result<()> {
        countdown(&self.fail_before)?;
        self.packs.lock().unwrap().extend(packs.iter().cloned());
        Ok(())
    }

    fn get_pack(&self, id: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.packs.lock().unwrap().get(&id).cloned())
    }

    fn pack_ids(&self) -> Result<Vec<u64>> {
        Ok(self.packs.lock().unwrap().keys().copied().collect())
    }

    fn usage(&self) -> Result<[(u64, u64); 2]> {
        let sum = |map: &Mutex<std::collections::BTreeMap<u64, Vec<u8>>>| {
            let map = map.lock().unwrap();
            (map.len() as u64, map.values().map(|v| v.len() as u64).sum())
        };
        Ok([sum(&self.log), sum(&self.packs)])
    }

    fn delete_packs(&self, ids: &[u64]) -> Result<()> {
        let mut packs = self.packs.lock().unwrap();
        ids.iter().for_each(|id| drop(packs.remove(id)));
        Ok(())
    }
}
