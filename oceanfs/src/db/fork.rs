//! OceanBase `FORK DATABASE` orchestration with async DDL-task waiting,
//! destination readiness probing and a transactional snapshot-copy fallback.

use std::time::{Duration, Instant};

use mysql::prelude::*;
use mysql::{Pool, PooledConn, Value};

use crate::config::OceanConfig;
use crate::db::store::ensure_schema;
use crate::db::{mysql_error_code, quote_ident};
use crate::error::{OceanError, Result};

const DDL_FORK_TABLE: i64 = 1019;
const DDL_FORK_DATABASE: i64 = 1020;
const DEFAULT_FORK_TIMEOUT_SECS: u64 = 300;
const INITIAL_POLL_INTERVAL: Duration = Duration::from_millis(2);
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, PartialEq, Eq)]
enum TaskState {
    Running,
    Done,
    Failed(String),
    Unavailable,
}

struct DdlTaskTracker {
    table_sql: String,
    task_id_col: String,
    type_col: String,
    status_col: String,
    ret_code_col: Option<String>,
    message_col: Option<String>,
    baseline: i64,
}

impl DdlTaskTracker {
    /// Locate a usable DDL task status source and snapshot the current maximum
    /// task id so later polls only consider tasks created by our fork.
    fn probe_and_baseline(conn: &mut PooledConn) -> Option<Self> {
        for source in [
            "oceanbase.DBA_OB_DDL_TASKS",
            "oceanbase.__all_virtual_ddl_task_status",
        ] {
            match Self::try_probe(conn, source) {
                Ok(Some(tracker)) => {
                    tracing::debug!(
                        source,
                        baseline = tracker.baseline,
                        "DDL task tracker enabled"
                    );
                    return Some(tracker);
                }
                Ok(None) => {
                    tracing::debug!(source, "DDL task tracker source not usable; skipping");
                }
                Err(err) => {
                    tracing::debug!(
                        source,
                        error = %err,
                        "DDL task tracker probe failed; skipping"
                    );
                }
            }
        }
        None
    }

    fn try_probe(
        conn: &mut PooledConn,
        source_name: &str,
    ) -> std::result::Result<Option<Self>, mysql::Error> {
        let (db, table) = match source_name.split_once('.') {
            Some(parts) => parts,
            None => return Ok(None),
        };
        let qualified = format!("{}.{}", quote_ident(db), quote_ident(table));
        let columns: Vec<String> = {
            let sql = format!("SELECT * FROM {} LIMIT 0", qualified);
            let result = conn.query_iter(sql.as_str())?;
            result
                .columns()
                .as_ref()
                .iter()
                .map(|column| column.name_str().into_owned())
                .collect()
        };
        if columns.is_empty() {
            return Ok(None);
        }
        let find = |candidates: &[&str]| -> Option<String> {
            candidates.iter().find_map(|wanted| {
                columns
                    .iter()
                    .find(|column| column.eq_ignore_ascii_case(wanted))
                    .cloned()
            })
        };
        let Some(task_id_col) = find(&["task_id"]) else {
            return Ok(None);
        };
        let Some(type_col) = find(&["ddl_type", "task_type"]) else {
            return Ok(None);
        };
        let Some(status_col) = find(&["status", "task_status"]) else {
            return Ok(None);
        };
        let ret_code_col = find(&["ret_code"]);
        let message_col = find(&["message"]);

        let baseline_sql = format!(
            "SELECT MAX({}) FROM {}",
            quote_ident(&task_id_col),
            qualified
        );
        let row = conn.query_first::<(Option<i64>,), _>(baseline_sql.as_str())?;
        let baseline = match row {
            Some((Some(value),)) => value,
            Some((None,)) => 0,
            None => return Ok(None),
        };
        Ok(Some(Self {
            table_sql: qualified,
            task_id_col,
            type_col,
            status_col,
            ret_code_col,
            message_col,
            baseline,
        }))
    }

    fn poll(&self, conn: &mut PooledConn) -> Result<TaskState> {
        let ret_expr = self
            .ret_code_col
            .as_deref()
            .map(quote_ident)
            .unwrap_or_else(|| "NULL".to_string());
        let msg_expr = self
            .message_col
            .as_deref()
            .map(quote_ident)
            .unwrap_or_else(|| "NULL".to_string());
        let sql = format!(
            "SELECT {}, {}, {}, {}, {} FROM {} WHERE {} > {}",
            quote_ident(&self.type_col),
            quote_ident(&self.status_col),
            quote_ident(&self.task_id_col),
            ret_expr,
            msg_expr,
            self.table_sql,
            quote_ident(&self.task_id_col),
            self.baseline,
        );
        let result = match conn.query_iter(sql.as_str()) {
            Ok(result) => result,
            Err(err) => {
                if is_unavailable_error(&err) {
                    return Ok(TaskState::Unavailable);
                }
                return Err(err.into());
            }
        };
        let mut rows = Vec::new();
        for row in result {
            let row = row?;
            rows.push((
                row.as_ref(0).cloned().unwrap_or(Value::NULL),
                row.as_ref(1).cloned().unwrap_or(Value::NULL),
                row.as_ref(2).cloned().unwrap_or(Value::NULL),
                row.as_ref(3).cloned().unwrap_or(Value::NULL),
                row.as_ref(4).cloned().unwrap_or(Value::NULL),
            ));
        }
        Ok(aggregate_task_state(&rows, self.baseline))
    }
}

/// Execute `FORK DATABASE` and wait until the destination is safe to use.
///
/// Returns `(mode, elapsed_ms)` where mode is `"fork"` for OceanBase native fork
/// and `"snapshot"` when the transaction snapshot-copy fallback was used.
pub(crate) fn fork_database(
    pool: &Pool,
    cfg: &OceanConfig,
    src_db: &str,
    dst_db: &str,
) -> Result<(String, u128)> {
    let started = Instant::now();
    let mut conn = pool.get_conn()?;
    // Best-effort: disable recyclebin for this session so stale destination
    // databases are physically dropped and CoW references can be released.
    let _ = conn.query_drop("SET SESSION recyclebin = OFF");
    conn.query_drop(format!("DROP DATABASE IF EXISTS {}", quote_ident(dst_db)))?;

    let tracker = DdlTaskTracker::probe_and_baseline(&mut conn);
    let fork_sql = format!(
        "FORK DATABASE {} TO {}",
        quote_ident(src_db),
        quote_ident(dst_db)
    );
    match conn.query_drop(fork_sql.as_str()) {
        Ok(()) => {
            drop(conn);
            tracing::info!(
                src = %src_db,
                dst = %dst_db,
                "FORK DATABASE accepted; waiting for async fork tasks"
            );
            wait_for_fork_completion(pool, tracker.as_ref(), src_db, dst_db)?;
            Ok(("fork".to_string(), started.elapsed().as_millis()))
        }
        Err(err) if is_fork_unsupported(&err) => {
            tracing::info!(
                src = %src_db,
                dst = %dst_db,
                error = %err,
                "FORK DATABASE unsupported; falling back to transactional snapshot copy"
            );
            snapshot_copy(&mut conn, cfg, src_db, dst_db)?;
            Ok(("snapshot".to_string(), started.elapsed().as_millis()))
        }
        Err(err) => Err(err.into()),
    }
}

fn wait_for_fork_completion(
    pool: &Pool,
    tracker: Option<&DdlTaskTracker>,
    src_db: &str,
    dst_db: &str,
) -> Result<()> {
    let timeout = fork_timeout();
    let started = Instant::now();
    let mut delay = INITIAL_POLL_INTERVAL;
    let mut conn = pool.get_conn()?;
    let mut tracker = tracker;
    loop {
        let state = match tracker {
            Some(active) => match active.poll(&mut conn)? {
                TaskState::Unavailable => {
                    tracker = None;
                    TaskState::Unavailable
                }
                other => other,
            },
            None => TaskState::Unavailable,
        };
        match state {
            TaskState::Failed(reason) => {
                return Err(OceanError::Db(format!(
                    "FORK DATABASE {} failed: {}",
                    dst_db, reason
                )));
            }
            TaskState::Running => {}
            TaskState::Done | TaskState::Unavailable => {
                if destination_ready(&mut conn, src_db, dst_db)? {
                    tracing::debug!(
                        dst = %dst_db,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "fork destination is ready"
                    );
                    return Ok(());
                }
            }
        }
        if started.elapsed() >= timeout {
            return Err(OceanError::Db(format!(
                "timed out after {}s waiting for FORK DATABASE {} to become ready",
                timeout.as_secs(),
                dst_db
            )));
        }
        std::thread::sleep(delay);
        delay = (delay * 2).min(MAX_POLL_INTERVAL);
    }
}

/// Check whether the destination branch's `inodes` table is queryable and
/// already contains at least the root inode. A missing `inodes` table on an
/// existing destination database (empty source database) counts as ready.
fn destination_ready(conn: &mut PooledConn, src_db: &str, dst_db: &str) -> Result<bool> {
    let sql = format!("SELECT COUNT(*) FROM {}.`inodes`", quote_ident(dst_db));
    match conn.exec_first_opt::<u64, _, _>(sql.as_str(), ()) {
        Ok(Some(Ok(count))) => Ok(count >= 1),
        Ok(Some(Err(err))) => Err(OceanError::Db(format!("readiness row decode error: {err}"))),
        Ok(None) => Ok(false),
        Err(err) => match mysql_error_code(&err) {
            // Unknown database: destination is not visible yet.
            Some(1049) => Ok(false),
            // Destination tables not visible yet, or the source database had no
            // tables at all (empty branch). Distinguish by probing the source.
            Some(1146) => {
                let source_sql = format!("SELECT 1 FROM {}.`inodes` LIMIT 1", quote_ident(src_db));
                match conn.exec_first_opt::<u64, _, _>(source_sql.as_str(), ()) {
                    Ok(_) => Ok(false),
                    Err(src_err) => match mysql_error_code(&src_err) {
                        Some(1049) | Some(1054) | Some(1146) => Ok(true),
                        _ => Err(src_err.into()),
                    },
                }
            }
            _ => Err(err.into()),
        },
    }
}

fn snapshot_copy(
    conn: &mut PooledConn,
    cfg: &OceanConfig,
    src_db: &str,
    dst_db: &str,
) -> Result<()> {
    let dst_q = quote_ident(dst_db);
    let src_q = quote_ident(src_db);
    let _ = conn.query_drop("SET SESSION recyclebin = OFF");
    conn.query_drop(format!("DROP DATABASE IF EXISTS {}", dst_q))?;
    conn.query_drop(format!("CREATE DATABASE {}", dst_q))?;
    ensure_schema(conn, dst_db, cfg)?;

    // An empty source database (schema never initialized) yields an empty
    // destination database, mirroring native FORK DATABASE behavior.
    let probe_sql = format!("SELECT 1 FROM {}.`inodes` LIMIT 1", src_q);
    let source_has_schema = match conn.exec_first_opt::<u64, _, _>(probe_sql.as_str(), ()) {
        Ok(_) => true,
        Err(err) => match mysql_error_code(&err) {
            Some(1049) | Some(1054) | Some(1146) => false,
            _ => return Err(err.into()),
        },
    };
    if !source_has_schema {
        return Ok(());
    }

    conn.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")?;
    let copy_result: Result<()> = (|| {
        let tables: [(&str, &str); 3] = [
            (
                "inodes",
                "`ino`, `mode`, `nlink`, `uid`, `gid`, `size`, `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`",
            ),
            ("dentries", "`parent`, `name`, `ino`"),
            ("file_chunks", "`ino`, `chunk_idx`, `data`"),
        ];
        for (table, columns) in tables {
            let sql = format!(
                "INSERT INTO {}.`{}` ({}) SELECT {} FROM {}.`{}`",
                dst_q, table, columns, columns, src_q, table
            );
            conn.query_drop(sql.as_str())?;
        }
        Ok(())
    })();
    match copy_result {
        Ok(()) => {
            conn.query_drop("COMMIT")?;
            Ok(())
        }
        Err(err) => {
            let _ = conn.query_drop("ROLLBACK");
            let _ = conn.query_drop("SET SESSION recyclebin = OFF");
            let _ = conn.query_drop(format!("DROP DATABASE IF EXISTS {}", dst_q));
            Err(err)
        }
    }
}

fn fork_timeout() -> Duration {
    std::env::var("OCEANFS_FORK_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(Duration::from_secs)
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_FORK_TIMEOUT_SECS))
}

fn is_fork_unsupported(err: &mysql::Error) -> bool {
    match err {
        mysql::Error::MySqlError(err) => {
            let message = err.message.to_ascii_lowercase();
            let syntax_or_unsupported = matches!(err.code, 1064 | 1149 | 1235 | 1287)
                || message.contains("sql syntax")
                || message.contains("syntax error")
                || message.contains("not supported")
                || message.contains("not support")
                || message.contains("unsupported");
            syntax_or_unsupported && !message.contains("unknown database")
        }
        _ => false,
    }
}

fn is_unavailable_error(err: &mysql::Error) -> bool {
    matches!(
        mysql_error_code(err),
        Some(1044) | Some(1049) | Some(1054) | Some(1109) | Some(1142) | Some(1146)
    )
}

fn value_to_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Int(v) => Some(*v),
        Value::UInt(v) => i64::try_from(*v).ok(),
        Value::Bytes(bytes) => std::str::from_utf8(bytes).ok()?.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Value::Int(v) => v.to_string(),
        Value::UInt(v) => v.to_string(),
        Value::NULL => String::new(),
        other => format!("{other:?}"),
    }
}

fn is_fork_task_type(value: &Value) -> bool {
    if let Some(code) = value_to_i64(value) {
        if code == DDL_FORK_TABLE || code == DDL_FORK_DATABASE {
            return true;
        }
    }
    let text = value_to_string(value).to_ascii_uppercase();
    text.contains("FORK")
}

fn is_task_success(status: &Value) -> bool {
    if let Some(code) = value_to_i64(status) {
        return code == 100;
    }
    let text = value_to_string(status).trim().to_ascii_lowercase();
    matches!(
        text.as_str(),
        "success" | "succeeded" | "finished" | "done" | "completed" | "complete" | "ok"
    ) || text.contains("success")
}

fn task_failure(status: &Value, ret_code: &Value, message: &Value) -> Option<String> {
    let status_text = value_to_string(status).trim().to_ascii_lowercase();
    let status_int = value_to_i64(status);
    let ret_int = value_to_i64(ret_code);
    let msg = value_to_string(message);

    let failed_status = matches!(status_int, Some(99))
        || status_text.contains("fail")
        || status_text.contains("error")
        || status_text.contains("abort")
        || status_text.contains("cancel");
    let failed_ret = matches!(ret_int, Some(code) if code != 0);
    if !failed_status && !failed_ret {
        return None;
    }
    let mut reason = format!(
        "status={}",
        if status_text.is_empty() {
            "<none>".to_string()
        } else {
            status_text
        }
    );
    if let Some(code) = ret_int {
        if code != 0 {
            reason.push_str(&format!(" ret_code={code}"));
        }
    }
    if !msg.is_empty() {
        reason.push_str(&format!(" message={msg}"));
    }
    Some(reason)
}

fn aggregate_task_state(rows: &[(Value, Value, Value, Value, Value)], baseline: i64) -> TaskState {
    let mut any_running = false;
    for (type_val, status_val, task_id_val, ret_val, msg_val) in rows {
        let task_id = value_to_i64(task_id_val).unwrap_or(0);
        if task_id <= baseline {
            continue;
        }
        if !is_fork_task_type(type_val) {
            continue;
        }
        if let Some(reason) = task_failure(status_val, ret_val, msg_val) {
            return TaskState::Failed(format!("task {}: {}", task_id, reason));
        }
        if !is_task_success(status_val) {
            any_running = true;
        }
    }
    if any_running {
        TaskState::Running
    } else {
        TaskState::Done
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mysql_error(code: u16, message: &str) -> mysql::Error {
        mysql::Error::MySqlError(mysql::MySqlError {
            code,
            state: "HY000".to_string(),
            message: message.to_string(),
        })
    }

    #[test]
    fn fork_unsupported_classification() {
        assert!(is_fork_unsupported(&mysql_error(
            1064,
            "You have an error in your SQL syntax; check the manual near 'FORK DATABASE `a` TO `b`'"
        )));
        assert!(is_fork_unsupported(&mysql_error(
            1235,
            "This version of MySQL doesn't yet support 'FORK DATABASE'"
        )));
        assert!(is_fork_unsupported(&mysql_error(
            1105,
            "Not supported feature for distributed fork"
        )));
        // Missing source database / permissions / existing destination must not
        // trigger the snapshot fallback.
        assert!(!is_fork_unsupported(&mysql_error(
            1049,
            "Unknown database 'oceanfs_missing'"
        )));
        assert!(!is_fork_unsupported(&mysql_error(
            1007,
            "Can't create database 'oceanfs_trial'; database exists"
        )));
        assert!(!is_fork_unsupported(&mysql_error(
            1142,
            "CREATE command denied to user 'root'@'localhost'"
        )));
        assert!(!is_fork_unsupported(&mysql::Error::IoError(
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused")
        )));
    }

    #[test]
    fn task_type_and_status_parsing() {
        assert!(is_fork_task_type(&Value::Int(DDL_FORK_TABLE)));
        assert!(is_fork_task_type(&Value::UInt(DDL_FORK_DATABASE as u64)));
        assert!(is_fork_task_type(&Value::Bytes(
            b"DDL_FORK_DATABASE".to_vec()
        )));
        assert!(is_fork_task_type(&Value::Bytes(b"FORK_TABLE".to_vec())));
        assert!(!is_fork_task_type(&Value::Int(1000)));
        assert!(!is_fork_task_type(&Value::Bytes(
            b"DDL_CREATE_TABLE".to_vec()
        )));

        assert!(is_task_success(&Value::Int(100)));
        assert!(is_task_success(&Value::Bytes(b"SUCCESS".to_vec())));
        assert!(is_task_success(&Value::Bytes(b"finished".to_vec())));
        assert!(!is_task_success(&Value::Int(65)));
        assert!(!is_task_success(&Value::Bytes(b"RUNNING".to_vec())));
    }

    #[test]
    fn task_failure_detection() {
        assert!(task_failure(&Value::Int(100), &Value::Int(0), &Value::NULL).is_none());
        assert!(task_failure(&Value::Int(65), &Value::Int(0), &Value::NULL).is_none());
        assert!(task_failure(
            &Value::Bytes(b"SUCCESS".to_vec()),
            &Value::Int(0),
            &Value::NULL
        )
        .is_none());

        let failed = task_failure(
            &Value::Int(99),
            &Value::Int(4012),
            &Value::Bytes(b"tablet lock timeout".to_vec()),
        )
        .expect("must be failure");
        assert!(failed.contains("99"));
        assert!(failed.contains("4012"));
        assert!(failed.contains("tablet lock timeout"));

        let failed_text = task_failure(
            &Value::Bytes(b"FAILED".to_vec()),
            &Value::NULL,
            &Value::NULL,
        )
        .expect("must be failure");
        assert!(failed_text.contains("failed"));

        let failed_ret = task_failure(&Value::Int(100), &Value::Int(5), &Value::NULL)
            .expect("non-zero ret_code must be failure");
        assert!(failed_ret.contains("ret_code=5"));
    }

    #[test]
    fn aggregate_waits_for_running_tasks_and_reports_failures() {
        let done = aggregate_task_state(
            &[(
                Value::Int(DDL_FORK_TABLE),
                Value::Int(100),
                Value::Int(11),
                Value::Int(0),
                Value::NULL,
            )],
            10,
        );
        assert_eq!(done, TaskState::Done);

        // Tasks older than the baseline are ignored.
        let ignored = aggregate_task_state(
            &[(
                Value::Int(DDL_FORK_DATABASE),
                Value::Int(0),
                Value::Int(10),
                Value::Int(0),
                Value::NULL,
            )],
            10,
        );
        assert_eq!(ignored, TaskState::Done);

        // Non-fork tasks are ignored.
        let other = aggregate_task_state(
            &[(
                Value::Int(1000),
                Value::Int(0),
                Value::Int(12),
                Value::Int(0),
                Value::NULL,
            )],
            10,
        );
        assert_eq!(other, TaskState::Done);

        let running = aggregate_task_state(
            &[
                (
                    Value::Int(DDL_FORK_DATABASE),
                    Value::Int(16),
                    Value::Int(11),
                    Value::Int(0),
                    Value::NULL,
                ),
                (
                    Value::Int(DDL_FORK_TABLE),
                    Value::Int(100),
                    Value::Int(12),
                    Value::Int(0),
                    Value::NULL,
                ),
            ],
            10,
        );
        assert_eq!(running, TaskState::Running);

        let failed = aggregate_task_state(
            &[(
                Value::Int(DDL_FORK_DATABASE),
                Value::Int(99),
                Value::Int(13),
                Value::Int(1),
                Value::Bytes(b"boom".to_vec()),
            )],
            10,
        );
        assert!(matches!(failed, TaskState::Failed(_)));
    }
}
