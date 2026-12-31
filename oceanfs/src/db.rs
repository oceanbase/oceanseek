//! OceanSeek access: connection pool, schema and the few statements OceanFS needs.

use crate::tree::{pack, unpack, ObjRef, Tree};
use mysql::prelude::Queryable;
use mysql::{Conn, OptsBuilder};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Error {
    pub msg: String,
    /// Server error code, or 0.
    pub code: u16,
    /// The statement may succeed if repeated on a new connection.
    transient: bool,
}

pub type Res<T> = Result<T, Error>;
/// A branch name and the name of its parent, if that still has one.
pub type Listed = (Vec<u8>, Option<Vec<u8>>);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.msg)
    }
}

impl From<String> for Error {
    fn from(msg: String) -> Self {
        Error { msg, code: 0, transient: false }
    }
}

impl From<&str> for Error {
    fn from(msg: &str) -> Self {
        msg.to_string().into()
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        e.to_string().into()
    }
}

impl From<mysql::Error> for Error {
    fn from(e: mysql::Error) -> Self {
        let msg = format!("OceanSeek: {e}");
        match e {
            // Bad data or value, constraint, access denied, syntax or unknown name. Anything
            // else is the server's own trouble and may pass: deadlock, timeout, still starting.
            mysql::Error::MySqlError(s) => {
                let transient = !["0A", "21", "22", "23", "28", "42"].iter().any(|c| s.state.starts_with(c));
                Error { msg, code: s.code, transient }
            }
            mysql::Error::IoError(_) | mysql::Error::CodecError(_) | mysql::Error::DriverError(_) => {
                Error { msg, code: 0, transient: true }
            }
            _ => msg.into(),
        }
    }
}

pub const DUPLICATE: u16 = 1062;
/// The journal row to fork from has been compacted away: look at the source again.
const MOVED: u16 = 1;
const UNKNOWN_DATABASE: u16 = 1049;

/// How long a command waits for a server that restarts or is out of reach.
const RETRY: Duration = Duration::from_secs(60);
/// The same for contents and changes of mounted branches, where giving up loses data.
const RETRY_DATA: Duration = Duration::from_secs(600);
/// The same if this process has never reached the server: the address may be wrong.
const RETRY_FIRST: Duration = Duration::from_secs(15);
const MAX_DELAY: Duration = Duration::from_secs(1);

const BRANCH: (&str, &str) = (
    "ofs_branch",
    "CREATE TABLE IF NOT EXISTS ofs_branch (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name VARBINARY(255) NULL,
    parent BIGINT NOT NULL DEFAULT 0,
    fork_seq BIGINT NOT NULL DEFAULT 0,
    created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY ofs_branch_name (name))",
);
const JOURNAL: (&str, &str) = (
    "ofs_journal",
    "CREATE TABLE IF NOT EXISTS ofs_journal (
    branch BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    ckpt TINYINT NOT NULL,
    data LONGBLOB NOT NULL,
    PRIMARY KEY (branch, seq))",
);
const OBJECT: (&str, &str) = (
    "ofs_object",
    "CREATE TABLE IF NOT EXISTS ofs_object (
    branch BIGINT NOT NULL,
    id BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    data LONGBLOB NOT NULL,
    PRIMARY KEY (branch, id))",
);

#[derive(Clone, Debug, PartialEq)]
pub struct Info {
    pub id: u64,
    pub parent: u64,
    pub fork_seq: u64,
    /// Last committed journal row, 0 if the branch has none of its own.
    pub seq: u64,
    pub max_obj: u64,
}

impl Info {
    /// What the database holds for a branch that has just been forked.
    pub fn child(id: u64, parent: u64, fork_seq: u64) -> Info {
        Info { id, parent, fork_seq, seq: 0, max_obj: 0 }
    }
}

pub struct Db {
    opts: OptsBuilder,
    database: String,
    pool: Mutex<Vec<Conn>>,
    /// Connections being opened.
    opening: AtomicUsize,
    ready: Mutex<bool>,
    /// Whether the journal table exists, which is created last.
    journal: Mutex<bool>,
}

pub fn hex(b: &[u8]) -> String {
    use std::fmt::Write;
    b.iter().fold(String::from("X'"), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    }) + "'"
}

impl Db {
    pub fn new(host: &str, port: u16, user: &str, pass: &str, database: &str) -> Db {
        let opts = OptsBuilder::new()
            .ip_or_hostname(Some(host))
            .tcp_port(port)
            .user(Some(user))
            .pass(Some(pass))
            .prefer_socket(false)
            .max_allowed_packet(Some(16 << 20))
            .tcp_connect_timeout(Some(Duration::from_secs(10)))
            .read_timeout(Some(Duration::from_secs(120)));
        Db {
            opts,
            database: database.into(),
            pool: Mutex::new(Vec::new()),
            opening: AtomicUsize::new(0),
            ready: Mutex::new(false),
            journal: Mutex::new(false),
        }
    }

    fn connect(&self) -> Res<Conn> {
        Ok(Conn::new(self.opts.clone().db_name(Some(&self.database)))?)
    }

    /// Create the database on first use, and its tables apart from the journal.
    pub fn ensure_schema(self: &Arc<Self>, connections: usize) -> Res<()> {
        let started = Instant::now();
        let mut ready = self.ready.lock().unwrap();
        if *ready {
            self.warm(connections);
        }
        while !*ready {
            match self.create_schema(connections) {
                Ok(()) => *ready = true,
                Err(e) if e.transient && started.elapsed() < if e.code == 0 { RETRY_FIRST } else { RETRY } => {
                    std::thread::sleep(Duration::from_millis(200));
                }
                r => return r,
            }
        }
        Ok(())
    }

    fn create_schema(self: &Arc<Self>, connections: usize) -> Res<()> {
        let mut conn = Conn::new(self.opts.clone())?;
        let name = format!("`{}`", self.database.replace('`', "``"));
        match conn.query_drop(format!("USE {name}")).map_err(Error::from) {
            // The user may lack the privilege to create databases, so only try when needed.
            Err(e) if e.code == UNKNOWN_DATABASE => {
                conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS {name}"))?;
                conn.query_drop(format!("USE {name}"))?;
            }
            other => other?,
        }
        self.warm(connections - 1); // ready by the time the tables are
        let have: Vec<String> = conn.query("SHOW TABLES LIKE 'ofs\\_%'")?;
        for (table, sql) in [BRANCH, OBJECT] {
            if !have.iter().any(|t| t == table) {
                conn.query_drop(sql)?;
            }
        }
        *self.journal.lock().unwrap() = have.iter().any(|t| t == JOURNAL.0);
        self.pool.lock().unwrap().push(conn);
        Ok(())
    }

    /// Create what `ensure_schema` left out. Creating a table takes about as long as
    /// uploading 10 MB, so an import does both at once.
    pub fn ensure_journal(&self) -> Res<()> {
        let mut exists = self.journal.lock().unwrap();
        if !*exists {
            self.run(|c| Ok(c.query_drop(JOURNAL.1)?))?;
            *exists = true;
        }
        Ok(())
    }

    /// Open connections ahead of use: a handshake costs far more than a commit.
    pub fn warm(self: &Arc<Self>, n: usize) {
        let pool = self.pool.lock().unwrap();
        for _ in pool.len() + self.opening.load(Relaxed)..n {
            self.opening.fetch_add(1, Relaxed);
            let db = self.clone();
            std::thread::spawn(move || {
                let c = db.connect();
                db.pool.lock().unwrap().extend(c);
                db.opening.fetch_sub(1, Relaxed);
            });
        }
    }

    /// Run `f` on a pooled connection, repeating it on transient failures.
    /// `f` must be safe to repeat even if an earlier attempt did commit.
    fn run<T>(&self, f: impl FnMut(&mut Conn) -> Res<T>) -> Res<T> {
        self.run_for(RETRY, f)
    }

    fn run_for<T>(&self, limit: Duration, mut f: impl FnMut(&mut Conn) -> Res<T>) -> Res<T> {
        let started = Instant::now();
        let mut delay = Duration::from_millis(5);
        loop {
            let pooled = self.pool.lock().unwrap().pop();
            let r = match pooled {
                Some(c) => Ok(c),
                // The same login has worked before, so any refusal is a matter of time.
                None => self.connect().map_err(|e| Error { transient: true, ..e }),
            }
            .and_then(|mut c| {
                let r = f(&mut c);
                match &r {
                    Err(e) if e.transient => {} // drop the connection with its open transaction
                    _ => self.pool.lock().unwrap().push(c),
                }
                r
            });
            match r {
                Err(e) if e.transient && started.elapsed() < limit => {
                    if e.code == 0 {
                        // The other idle connections are most likely dead too.
                        let _dead = std::mem::take(&mut *self.pool.lock().unwrap());
                    }
                    std::thread::sleep(delay);
                    if delay < MAX_DELAY && delay * 2 >= MAX_DELAY {
                        eprintln!("waiting for the database: {e}");
                    }
                    delay = (delay * 2).min(MAX_DELAY);
                }
                r => return r,
            }
        }
    }

    pub fn info(&self, name: &[u8]) -> Res<Option<Info>> {
        self.info_where(&format!("name = {}", hex(name)))
    }

    fn info_where(&self, cond: &str) -> Res<Option<Info>> {
        let sql = format!(
            "SELECT b.id, b.parent, b.fork_seq,
                (SELECT COALESCE(MAX(seq), 0) FROM ofs_journal j WHERE j.branch = b.id),
                (SELECT COALESCE(MAX(id), 0) FROM ofs_object o WHERE o.branch = b.id)
             FROM ofs_branch b WHERE b.{cond}"
        );
        self.run(|c| {
            let row: Option<(u64, u64, u64, u64, u64)> = c.query_first(&sql)?;
            Ok(row.map(|(id, parent, fork_seq, seq, max_obj)| Info { id, parent, fork_seq, seq, max_obj }))
        })
    }

    /// Every visible branch.
    pub fn list(&self) -> Res<Vec<Listed>> {
        self.run(|c| {
            Ok(c.query(
                "SELECT b.name, p.name FROM ofs_branch b LEFT JOIN ofs_branch p ON p.id = b.parent
                 WHERE b.name IS NOT NULL ORDER BY b.id",
            )?)
        })
    }

    /// Reserve an id for a branch that stays invisible until it is given its name.
    /// `None` if the name is taken already.
    pub fn new_branch(&self, name: &[u8]) -> Res<Option<u64>> {
        let sql = format!(
            "INSERT INTO ofs_branch (name) SELECT NULL FROM DUAL
             WHERE NOT EXISTS (SELECT 1 FROM ofs_branch WHERE name = {})",
            hex(name)
        );
        self.run(|c| {
            c.query_drop(&sql)?;
            Ok((c.affected_rows() > 0).then(|| c.last_insert_id()))
        })
    }

    /// Record `src` as of journal row `seq` under a new name.
    ///
    /// For a branch mounted here, whose journal nobody else compacts. The locking read
    /// orders this against a concurrent drop, and one statement is the cheapest commit.
    pub fn fork_mounted(&self, src: u64, seq: u64, name: &[u8]) -> Res<u64> {
        let sql = format!(
            "INSERT INTO ofs_branch (name, parent, fork_seq)
             SELECT {}, id, {seq} FROM ofs_branch WHERE id = {src} AND name IS NOT NULL FOR UPDATE",
            hex(name)
        );
        self.fork_with(&sql, 1, src, seq, name)
    }

    /// Have the server compile the statement of `fork_mounted` before its first use, which
    /// takes longer than running it. Branch 0 does not exist, so this creates nothing.
    pub fn rehearse_fork(self: &Arc<Self>) {
        let db = self.clone();
        std::thread::spawn(move || drop(db.fork_mounted(0, 0, b"")));
    }

    /// The same for any branch.
    ///
    /// The row lock orders this against compaction and drop, so the rows and objects
    /// the child depends on cannot be reclaimed concurrently. If they already were, this
    /// fails with `MOVED`. One round trip.
    pub fn fork(&self, src: u64, seq: u64, name: &[u8]) -> Res<u64> {
        let sql = format!(
            "BEGIN; SELECT id FROM ofs_branch WHERE id = {src} FOR UPDATE;
             INSERT INTO ofs_branch (name, parent, fork_seq)
                SELECT {}, id, {seq} FROM ofs_branch WHERE id = {src} AND name IS NOT NULL
                AND ({seq} = 0 OR EXISTS (SELECT 1 FROM ofs_journal WHERE branch = {src} AND seq = {seq}));
             COMMIT",
            hex(name)
        );
        self.fork_with(&sql, 3, src, seq, name)
    }

    /// `insert` is the position of the statement that creates the child.
    fn fork_with(&self, sql: &str, insert: usize, src: u64, seq: u64, name: &[u8]) -> Res<u64> {
        let mut retried = false;
        self.run(|c| {
            let r = (|| -> Res<u64> {
                let mut res = c.query_iter(sql)?;
                let (mut n, mut id) = (0, 0);
                while let Some(set) = res.iter() {
                    n += 1;
                    if n == insert && set.affected_rows() > 0 {
                        id = set.last_insert_id().unwrap_or(0);
                    }
                    for row in set {
                        row?;
                    }
                }
                Ok(id)
            })();
            let r = match r {
                Err(e) if e.transient => {
                    retried = true;
                    return Err(e);
                }
                Err(e) => {
                    c.query_drop("ROLLBACK")?;
                    Err(e)
                }
                r => r,
            };
            // The id is missing if the source is gone; the name is taken if an earlier
            // attempt committed but its reply was lost.
            match r {
                Ok(id) if id > 0 => Ok(id),
                Err(e) if !(retried && e.code == DUPLICATE) => Err(e),
                _ => {
                    let sql = format!(
                        "SELECT id FROM ofs_branch WHERE name = {} AND parent = {src} AND fork_seq = {seq}",
                        hex(name)
                    );
                    let id: Option<u64> = c.query_first(sql)?;
                    let moved = Error { msg: "the source branch changed".into(), code: MOVED, transient: false };
                    id.ok_or(moved)
                }
            }
        })
    }

    /// Insert a row that only this process may own. A duplicate is accepted if it holds
    /// the same bytes (an earlier attempt whose reply was lost) and is otherwise proof
    /// that another writer has the branch.
    fn insert_owned(c: &mut Conn, table: &str, key: &str, branch: u64, k: u64, extra: u64, data: &[u8]) -> Res<()> {
        let col = if table == "ofs_journal" { "ckpt" } else { "seq" };
        let sql = format!("INSERT INTO {table} (branch, {key}, {col}, data) VALUES (?, ?, ?, ?)");
        match c.exec_drop(sql, (branch, k, extra, data)).map_err(Error::from) {
            Err(e) if e.code == DUPLICATE => {
                let sql = format!("SELECT data FROM {table} WHERE branch = ? AND {key} = ?");
                let old: Option<Vec<u8>> = c.exec_first(sql, (branch, k))?;
                match old.as_deref() == Some(data) {
                    true => Ok(()),
                    false => Err("another OceanFS process is writing to this branch".into()),
                }
            }
            r => r,
        }
    }

    pub fn put_object(&self, branch: u64, id: u64, seq: u64, stored: &[u8]) -> Res<()> {
        self.run_for(RETRY_DATA, |c| Self::insert_owned(c, "ofs_object", "id", branch, id, seq, stored))
    }

    /// Atomically append journal rows after `seq`, with small objects they refer to.
    pub fn commit(&self, branch: u64, seq: u64, objects: &[(u64, Vec<u8>)], rows: &[Vec<u8>]) -> Res<()> {
        let rows: Vec<Vec<u8>> = rows.iter().map(|r| pack(r)).collect();
        self.tx(|c| {
            for (id, data) in objects {
                Self::insert_owned(c, "ofs_object", "id", branch, *id, seq + 1, data)?;
            }
            for (i, r) in rows.iter().enumerate() {
                Self::insert_owned(c, "ofs_journal", "seq", branch, seq + 1 + i as u64, 0, r)?;
            }
            Ok(())
        })
    }

    fn tx<T>(&self, mut f: impl FnMut(&mut Conn) -> Res<T>) -> Res<T> {
        self.run_for(RETRY_DATA, |c| {
            c.query_drop("BEGIN")?;
            match f(c) {
                Ok(v) => {
                    c.query_drop("COMMIT")?;
                    Ok(v)
                }
                Err(e) => {
                    if !e.transient {
                        c.query_drop("ROLLBACK")?;
                    }
                    Err(e)
                }
            }
        })
    }

    /// Write a complete image after `seq` and, if `name` is given, make the branch visible.
    pub fn publish(&self, branch: u64, rows: &[Vec<u8>], name: &[u8]) -> Res<()> {
        let rows: Vec<Vec<u8>> = rows.iter().map(|r| pack(r)).collect();
        let sql = format!("UPDATE ofs_branch SET name = {} WHERE id = {branch}", hex(name));
        self.tx(|c| {
            for (i, r) in rows.iter().enumerate() {
                Self::insert_owned(c, "ofs_journal", "seq", branch, 1 + i as u64, (i == 0) as u64, r)?;
            }
            Ok(c.query_drop(&sql)?)
        })
    }

    /// Replace the journal by a checkpoint and delete objects nothing refers to.
    /// Everything a child forked from is kept. `rows` are packed already. Returns the new last row.
    pub fn compact(&self, branch: u64, seq: u64, rows: &[Vec<u8>], live: &HashSet<u64>) -> Res<u64> {
        self.tx(|c| {
            c.query_drop(format!("SELECT id FROM ofs_branch WHERE id = {branch} FOR UPDATE"))?;
            let keep: Option<u64> =
                c.query_first(format!("SELECT COALESCE(MAX(fork_seq), 0) FROM ofs_branch WHERE parent = {branch}"))?;
            let keep = keep.unwrap_or(0);
            for (i, r) in rows.iter().enumerate() {
                Self::insert_owned(c, "ofs_journal", "seq", branch, seq + 1 + i as u64, (i == 0) as u64, r)?;
            }
            c.query_drop(format!("DELETE FROM ofs_journal WHERE branch = {branch} AND seq > {keep} AND seq <= {seq}"))?;
            let ids: Vec<u64> =
                c.query(format!("SELECT id FROM ofs_object WHERE branch = {branch} AND seq > {keep}"))?;
            let dead: Vec<String> = ids.iter().filter(|i| !live.contains(i)).map(u64::to_string).collect();
            for part in dead.chunks(500) {
                c.query_drop(format!("DELETE FROM ofs_object WHERE branch = {branch} AND id IN ({})", part.join(",")))?;
            }
            Ok(seq + rows.len() as u64)
        })
    }

    /// Hide a branch. Its storage is reclaimed by `reap`.
    pub fn hide(&self, name: &[u8]) -> Res<bool> {
        let sql = format!("UPDATE ofs_branch SET name = NULL, created = '2000-01-01' WHERE name = {}", hex(name));
        self.run(|c| {
            c.query_drop(&sql)?;
            Ok(c.affected_rows() > 0)
        })
    }

    /// Delete hidden branches without children, including imports abandoned long ago.
    pub fn reap(&self) -> Res<()> {
        loop {
            let ids: Vec<u64> = self.run(|c| {
                Ok(c.query(
                    "SELECT b.id FROM ofs_branch b LEFT JOIN ofs_branch k ON k.parent = b.id
                     WHERE b.name IS NULL AND k.id IS NULL AND b.created < NOW() - INTERVAL 1 DAY",
                )?)
            })?;
            if ids.is_empty() {
                return Ok(());
            }
            for id in ids {
                self.erase(id)?;
            }
        }
    }

    pub fn erase(&self, id: u64) -> Res<()> {
        for table in ["ofs_object", "ofs_journal"] {
            let sql = format!("DELETE FROM {table} WHERE branch = {id} LIMIT 200");
            while self.run(|c| {
                c.query_drop(&sql)?;
                Ok(c.affected_rows() > 0)
            })? {}
        }
        self.run(|c| Ok(c.query_drop(format!("DELETE FROM ofs_branch WHERE id = {id} AND name IS NULL"))?))
    }

    /// Rebuild the image of a branch as of journal row `upto`.
    pub fn load(&self, info: &Info, upto: u64) -> Res<Tree> {
        let id = info.id;
        let start: u64 = self.run(|c| {
            let sql = format!(
                "SELECT COALESCE(MAX(seq), 0) FROM ofs_journal WHERE branch = {id} AND ckpt = 1 AND seq <= {upto}"
            );
            Ok(c.query_first(sql)?.unwrap_or(0))
        })?;
        let mut tree = Tree::default();
        if start == 0 {
            if info.parent == 0 {
                return Err("branch has no checkpoint".into());
            }
            let parent = self
                .info_where(&format!("id = {}", info.parent))?
                .ok_or_else(|| Error::from("parent branch is missing"))?;
            tree = self.load(&parent, info.fork_seq)?;
        }
        let rows: Vec<Vec<u8>> = self.run(|c| {
            Ok(c.query(format!(
                "SELECT data FROM ofs_journal WHERE branch = {id} AND seq >= {start} AND seq <= {upto} ORDER BY seq"
            ))?)
        })?;
        for r in rows {
            tree.apply(&unpack(&r)?)?;
        }
        Ok(tree)
    }

    fn get_object(&self, branch: u64, id: u64) -> Res<Option<Vec<u8>>> {
        let sql = "SELECT data FROM ofs_object WHERE branch = ? AND id = ?";
        self.run_for(RETRY_DATA, |c| Ok(c.exec_first(sql, (branch, id))?))
    }
}

/// Objects never change, so one cache serves every branch of the database.
pub struct Cache {
    db: Arc<Db>,
    cap: usize,
    inner: Mutex<Lru>,
    arrived: Condvar,
}

type Key = (u64, u64);

#[derive(Default)]
struct Lru {
    map: HashMap<Key, (Arc<Vec<u8>>, u64)>,
    order: BTreeMap<u64, Key>,
    tick: u64,
    bytes: usize,
    loading: HashSet<Key>,
}

impl Cache {
    pub fn new(db: Arc<Db>, cap: usize) -> Cache {
        Cache { db, cap, inner: Mutex::default(), arrived: Condvar::new() }
    }

    pub fn put(&self, key: Key, data: Arc<Vec<u8>>) {
        let mut l = self.inner.lock().unwrap();
        l.tick += 1;
        let tick = l.tick;
        l.bytes += data.len();
        if let Some((old, t)) = l.map.insert(key, (data, tick)) {
            l.bytes -= old.len();
            l.order.remove(&t);
        }
        l.order.insert(tick, key);
        while l.bytes > self.cap {
            let Some((_, k)) = l.order.pop_first() else { break };
            if let Some((old, _)) = l.map.remove(&k) {
                l.bytes -= old.len();
            }
        }
    }

    /// `None` means the object was reclaimed: the caller holds a stale reference.
    pub fn get(&self, r: &ObjRef) -> Res<Option<Arc<Vec<u8>>>> {
        let key = (r.branch, r.id);
        let mut l = self.inner.lock().unwrap();
        loop {
            l.tick += 1;
            let tick = l.tick;
            if let Some((data, t)) = l.map.get_mut(&key) {
                let (data, old) = (data.clone(), std::mem::replace(t, tick));
                l.order.remove(&old);
                l.order.insert(tick, key);
                return Ok(Some(data));
            }
            if l.loading.insert(key) {
                break;
            }
            l = self.arrived.wait(l).unwrap(); // another reader is fetching it
        }
        drop(l);
        let got = self.db.get_object(r.branch, r.id).and_then(|o| match o {
            Some(o) => Ok(Some(Arc::new(unpack(&o)?))),
            None => Ok(None),
        });
        if let Ok(Some(data)) = &got {
            self.put(key, data.clone());
        }
        self.inner.lock().unwrap().loading.remove(&key);
        self.arrived.notify_all();
        got
    }
}
