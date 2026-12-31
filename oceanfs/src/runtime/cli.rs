//! Non-interactive command-line interface for OceanFS.

use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::config::{OceanConfig, StorageMode};
use crate::db::{BranchRecord, BranchStore, MetaClient};
use crate::error::{OceanError, Result};
use crate::runtime::{live_mounts, spawn_mount_daemon, unmount_target};

#[derive(Default)]
struct GlobalOverrides {
    host: Option<String>,
    port: Option<u16>,
    user: Option<String>,
    password: Option<String>,
    db_prefix: Option<String>,
    database: Option<String>,
    storage_mode: Option<StorageMode>,
    state_dir: Option<PathBuf>,
    lob_inrow_threshold: Option<u64>,
    lob_intable_threshold: Option<u64>,
    import_workers: Option<usize>,
    pool_max_conns: Option<usize>,
}

#[derive(Default)]
struct ParsedArgs {
    globals: GlobalOverrides,
    subcommand: Option<String>,
    positionals: Vec<String>,
    json: bool,
    help: bool,
    version: bool,
    branch: Option<String>,
    db: Option<String>,
    mountpoint: Option<String>,
    ready_fd: Option<i32>,
}

fn parse_number<T: FromStr>(key: &str, raw: &str) -> Result<T> {
    raw.parse::<T>().map_err(|_| {
        OceanError::InvalidArg(format!("invalid value '{}' for option '{}'", raw, key))
    })
}

fn take_value(
    args: &[String],
    index: &mut usize,
    inline: Option<String>,
    key: &str,
) -> Result<String> {
    if let Some(value) = inline {
        return Ok(value);
    }
    *index += 1;
    if *index >= args.len() {
        return Err(OceanError::InvalidArg(format!(
            "missing value for option '{}'",
            key
        )));
    }
    Ok(args[*index].clone())
}

fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<ParsedArgs> {
    let args: Vec<String> = args.into_iter().collect();
    let mut parsed = ParsedArgs::default();
    let mut index = 0usize;
    let mut positional_only = false;
    while index < args.len() {
        let arg = args[index].clone();
        if !positional_only && arg == "--" {
            positional_only = true;
            index += 1;
            continue;
        }
        if !positional_only && arg.starts_with("--") {
            let (key, inline) = match arg.split_once('=') {
                Some((key, value)) => (key.to_string(), Some(value.to_string())),
                None => (arg.clone(), None),
            };
            match key.as_str() {
                "--host" => {
                    parsed.globals.host = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--port" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.port = Some(parse_number::<u16>(&key, &raw)?);
                }
                "--user" => {
                    parsed.globals.user = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--password" => {
                    parsed.globals.password = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--db-prefix" => {
                    parsed.globals.db_prefix = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--database" => {
                    parsed.globals.database = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--storage-mode" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    let mode = StorageMode::from_str(&raw).ok_or_else(|| {
                        OceanError::InvalidArg(format!(
                            "invalid value '{}' for option '--storage-mode' (expected 'cow' or 'fork-db')",
                            raw
                        ))
                    })?;
                    parsed.globals.storage_mode = Some(mode);
                }
                "--state-dir" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.state_dir = Some(PathBuf::from(raw));
                }
                "--lob-inrow-threshold" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.lob_inrow_threshold = Some(parse_number::<u64>(&key, &raw)?);
                }
                "--lob-intable-threshold" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.lob_intable_threshold = Some(parse_number::<u64>(&key, &raw)?);
                }
                "--import-workers" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.import_workers = Some(parse_number::<usize>(&key, &raw)?);
                }
                "--pool-max-conns" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.globals.pool_max_conns = Some(parse_number::<usize>(&key, &raw)?);
                }
                "--json" => {
                    if inline.is_some() {
                        return Err(OceanError::InvalidArg(
                            "--json does not take a value".to_string(),
                        ));
                    }
                    parsed.json = true;
                }
                "--help" => {
                    parsed.help = true;
                }
                "--version" => {
                    parsed.version = true;
                }
                "--branch" => {
                    parsed.branch = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--db" => {
                    parsed.db = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--mountpoint" => {
                    parsed.mountpoint = Some(take_value(&args, &mut index, inline, &key)?);
                }
                "--ready-fd" => {
                    let raw = take_value(&args, &mut index, inline, &key)?;
                    parsed.ready_fd = Some(parse_number::<i32>(&key, &raw)?);
                }
                _ => {
                    return Err(OceanError::InvalidArg(format!("unknown option '{}'", key)));
                }
            }
        } else if !positional_only && arg.starts_with('-') && arg.len() > 1 {
            match arg.as_str() {
                "-h" => parsed.help = true,
                "-V" => parsed.version = true,
                _ => {
                    return Err(OceanError::InvalidArg(format!("unknown option '{}'", arg)));
                }
            }
        } else if parsed.subcommand.is_none() {
            parsed.subcommand = Some(arg);
        } else {
            parsed.positionals.push(arg);
        }
        index += 1;
    }
    Ok(parsed)
}

fn build_config(overrides: &GlobalOverrides) -> OceanConfig {
    let mut cfg = OceanConfig::from_env();
    if let Some(value) = &overrides.host {
        cfg.host = value.clone();
    }
    if let Some(value) = overrides.port {
        cfg.port = value;
    }
    if let Some(value) = &overrides.user {
        cfg.user = value.clone();
    }
    if let Some(value) = &overrides.password {
        cfg.password = value.clone();
    }
    if let Some(value) = &overrides.db_prefix {
        cfg.db_prefix = value.clone();
    }
    if let Some(value) = &overrides.database {
        cfg.database = value.clone();
    }
    if let Some(value) = overrides.storage_mode {
        cfg.storage_mode = value;
    }
    if let Some(value) = &overrides.state_dir {
        cfg.state_dir = value.clone();
    }
    if let Some(value) = overrides.lob_inrow_threshold {
        cfg.lob_inrow_threshold = value;
    }
    if let Some(value) = overrides.lob_intable_threshold {
        cfg.lob_intable_threshold = value;
    }
    if let Some(value) = overrides.import_workers {
        cfg.import_workers = value;
    }
    if let Some(value) = overrides.pool_max_conns {
        cfg.pool_max_conns = value;
    }
    cfg
}

fn expect_positionals(parsed: &ParsedArgs, count: usize, usage: &str) -> Result<()> {
    if parsed.positionals.len() != count {
        return Err(OceanError::InvalidArg(format!("usage: oceanfs {}", usage)));
    }
    Ok(())
}

fn print_help() {
    println!(
        "OceanFS - forkable FUSE filesystem backed by OceanSeek

USAGE:
    oceanfs [GLOBAL OPTIONS] <COMMAND> [ARGS]

GLOBAL OPTIONS:
    --host <HOST>          OceanSeek/MySQL host (env OCEANFS_HOST)
    --port <PORT>          OceanSeek/MySQL port (env OCEANFS_PORT)
    --user <USER>          Database user (env OCEANFS_USER)
    --password <PASSWORD>  Database password (env OCEANFS_PASSWORD)
    --db-prefix <PREFIX>   Database name prefix (env OCEANFS_DB_PREFIX)
    --database <DB>        Single database for cow mode (env OCEANFS_DATABASE, fallback OCEANFS_DB)
    --storage-mode <MODE>  Storage engine: cow (default) or fork-db (env OCEANFS_STORAGE_MODE)
    --state-dir <DIR>      Runtime state directory (env OCEANFS_STATE_DIR)
    -h, --help             Print help
    -V, --version          Print version

COMMANDS:
    import <src_dir> <branch>        Import a local directory as a new branch
    mount <branch> <mountpoint>      Mount a branch as a FUSE filesystem
    fork <src_branch> <dst_branch>   Fork a branch (CoW snapshot)
    list [--json]                    List branches and mount status
    unmount <mountpoint_or_branch>   Unmount a mounted branch
    drop <branch>                    Drop a branch (must be unmounted)"
    );
}

fn cmd_import(cfg: &OceanConfig, src_dir: &str, branch: &str) -> Result<()> {
    let src_path = PathBuf::from(src_dir);
    let metadata = std::fs::metadata(&src_path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            OceanError::NotFound(format!("source directory not found: {}", src_dir))
        } else {
            OceanError::Io(err)
        }
    })?;
    if !metadata.is_dir() {
        return Err(OceanError::NotDir(format!(
            "source path is not a directory: {}",
            src_dir
        )));
    }

    let meta = MetaClient::connect(cfg)?;
    meta.ensure_meta_schema()?;
    match meta.get_branch(branch) {
        Ok(_) => {
            return Err(OceanError::AlreadyExists(format!(
                "branch '{}' already exists",
                branch
            )));
        }
        Err(OceanError::NotFound(_)) => {}
        Err(err) => return Err(err),
    }

    let record = meta.create_branch_for_import(branch)?;
    let store = BranchStore::connect_branch(cfg, &record)?;
    let stats = store.import_directory(&src_path, cfg.import_workers)?;
    println!(
        "Imported '{}' from '{}' into database '{}': {} files, {} dirs, {} symlinks, {} bytes in {} ms",
        record.name,
        src_path.display(),
        record.db_name,
        stats.files,
        stats.dirs,
        stats.symlinks,
        stats.total_bytes,
        stats.elapsed_ms
    );
    Ok(())
}

fn cmd_mount(cfg: &OceanConfig, branch: &str, mountpoint: &str) -> Result<()> {
    let meta = MetaClient::connect(cfg)?;
    meta.ensure_meta_schema()?;
    let branch_record = meta.get_branch(branch)?;
    let mount_record = spawn_mount_daemon(
        cfg,
        &branch_record.name,
        &branch_record.db_name,
        Path::new(mountpoint),
    )?;
    println!(
        "Mounted '{}' at {} (pid {})",
        mount_record.branch, mount_record.mountpoint, mount_record.pid
    );
    Ok(())
}

fn cmd_fork(cfg: &OceanConfig, src_branch: &str, dst_branch: &str) -> Result<()> {
    let meta = MetaClient::connect(cfg)?;
    meta.ensure_meta_schema()?;
    let result = meta.fork_branch(src_branch, dst_branch)?;
    println!(
        "Forked '{}' -> '{}' ({} mode, {} ms, database '{}')",
        src_branch, dst_branch, result.mode, result.elapsed_ms, result.branch.db_name
    );
    Ok(())
}

struct ListRow {
    branch: String,
    db_name: String,
    parent_branch: Option<String>,
    created_at_ms: i64,
    mounted: bool,
    mountpoint: Option<String>,
    pid: Option<u32>,
}

fn print_table(headers: &[&str], rows: &[Vec<String>]) {
    let mut widths: Vec<usize> = headers
        .iter()
        .map(|header| header.chars().count())
        .collect();
    for row in rows {
        for (column, cell) in row.iter().enumerate() {
            if column < widths.len() {
                widths[column] = widths[column].max(cell.chars().count());
            }
        }
    }
    let format_row = |cells: &[String]| -> String {
        let mut line = String::new();
        for (column, cell) in cells.iter().enumerate() {
            if column > 0 {
                line.push_str("  ");
            }
            line.push_str(cell);
            if column + 1 < cells.len() {
                let padding = widths[column].saturating_sub(cell.chars().count());
                for _ in 0..padding {
                    line.push(' ');
                }
            }
        }
        line
    };
    let header_cells: Vec<String> = headers.iter().map(|h| h.to_string()).collect();
    println!("{}", format_row(&header_cells));
    for row in rows {
        println!("{}", format_row(row));
    }
}

fn cmd_list(cfg: &OceanConfig, json: bool) -> Result<()> {
    let meta = MetaClient::connect(cfg)?;
    meta.ensure_meta_schema()?;
    let branches = meta.list_branches()?;
    let mounts = live_mounts(&cfg.state_dir)?;

    let rows: Vec<ListRow> = branches
        .into_iter()
        .map(|branch| {
            let mount = mounts.iter().find(|m| m.branch == branch.name);
            ListRow {
                branch: branch.name,
                db_name: branch.db_name,
                parent_branch: branch.parent_branch,
                created_at_ms: branch.created_at_ms,
                mounted: mount.is_some(),
                mountpoint: mount.map(|m| m.mountpoint.clone()),
                pid: mount.map(|m| m.pid),
            }
        })
        .collect();

    if json {
        let values: Vec<serde_json::Value> = rows
            .iter()
            .map(|row| {
                serde_json::json!({
                    "name": row.branch,
                    "branch": row.branch,
                    "db_name": row.db_name,
                    "parent_branch": row.parent_branch,
                    "created_at_ms": row.created_at_ms,
                    "status": if row.mounted { "mounted" } else { "unmounted" },
                    "mounted": row.mounted,
                    "mountpoint": row.mountpoint,
                    "pid": row.pid,
                })
            })
            .collect();
        let encoded = serde_json::to_string_pretty(&values).map_err(|err| {
            OceanError::InvalidArg(format!("failed to encode list JSON: {}", err))
        })?;
        println!("{}", encoded);
    } else {
        let table_rows: Vec<Vec<String>> = rows
            .iter()
            .map(|row| {
                vec![
                    row.branch.clone(),
                    if row.mounted {
                        "mounted".to_string()
                    } else {
                        "unmounted".to_string()
                    },
                    row.mountpoint.clone().unwrap_or_else(|| "-".to_string()),
                    row.parent_branch.clone().unwrap_or_else(|| "-".to_string()),
                    row.db_name.clone(),
                ]
            })
            .collect();
        print_table(
            &["BRANCH", "STATUS", "MOUNTPOINT", "PARENT", "DATABASE"],
            &table_rows,
        );
    }
    Ok(())
}

fn cmd_unmount(cfg: &OceanConfig, target: &str) -> Result<()> {
    let record = unmount_target(&cfg.state_dir, target)?;
    println!("Unmounted '{}' from {}", record.branch, record.mountpoint);
    Ok(())
}

fn cmd_drop(cfg: &OceanConfig, branch: &str) -> Result<()> {
    let mounts = live_mounts(&cfg.state_dir)?;
    if let Some(mount) = mounts.iter().find(|record| record.branch == branch) {
        return Err(OceanError::Busy(format!(
            "branch '{}' is currently mounted at {}; unmount it before dropping",
            branch, mount.mountpoint
        )));
    }
    let meta = MetaClient::connect(cfg)?;
    meta.ensure_meta_schema()?;
    meta.drop_branch(branch)?;
    println!("Dropped branch '{}'", branch);
    Ok(())
}

fn cmd_serve(cfg: &OceanConfig, parsed: &ParsedArgs) -> Result<()> {
    let branch = parsed
        .branch
        .clone()
        .ok_or_else(|| OceanError::InvalidArg("_serve requires --branch <branch>".to_string()))?;
    let db_name = parsed
        .db
        .clone()
        .ok_or_else(|| OceanError::InvalidArg("_serve requires --db <db_name>".to_string()))?;
    let mountpoint = parsed
        .mountpoint
        .clone()
        .ok_or_else(|| OceanError::InvalidArg("_serve requires --mountpoint <path>".to_string()))?;
    let ready_fd = parsed.ready_fd;

    eprintln!(
        "[oceanfs _serve] starting branch={} db={} mountpoint={} pid={}",
        branch,
        db_name,
        mountpoint,
        std::process::id()
    );

    let record = BranchRecord {
        name: branch.clone(),
        db_name: db_name.clone(),
        parent_branch: None,
        created_at_ms: 0,
    };
    let store = match BranchStore::connect_branch(cfg, &record) {
        Ok(store) => store,
        Err(err) => {
            if let Some(fd) = ready_fd {
                crate::fs::write_ready_fd(fd, &format!("ERR:{}\n", err));
            }
            return Err(err);
        }
    };

    let result = crate::fs::serve_mount(store, branch.clone(), Path::new(&mountpoint), ready_fd);
    match &result {
        Ok(()) => eprintln!("[oceanfs _serve] branch={} session ended", branch),
        Err(err) => eprintln!("[oceanfs _serve] branch={} failed: {}", branch, err),
    }
    result
}

/// Entry point for the `oceanfs` binary.
pub fn run() -> Result<()> {
    let parsed = parse_args(std::env::args().skip(1))?;
    if parsed.help {
        print_help();
        return Ok(());
    }
    if parsed.version {
        println!("oceanfs {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let subcommand = match parsed.subcommand.as_deref() {
        Some(subcommand) => subcommand.to_string(),
        None => {
            return Err(OceanError::InvalidArg(
                "missing command (try 'oceanfs --help')".to_string(),
            ));
        }
    };
    let cfg = build_config(&parsed.globals);
    match subcommand.as_str() {
        "import" => {
            expect_positionals(&parsed, 2, "import <src_dir> <branch>")?;
            cmd_import(&cfg, &parsed.positionals[0], &parsed.positionals[1])
        }
        "mount" => {
            expect_positionals(&parsed, 2, "mount <branch> <mountpoint>")?;
            cmd_mount(&cfg, &parsed.positionals[0], &parsed.positionals[1])
        }
        "fork" => {
            expect_positionals(&parsed, 2, "fork <src_branch> <dst_branch>")?;
            cmd_fork(&cfg, &parsed.positionals[0], &parsed.positionals[1])
        }
        "list" => {
            expect_positionals(&parsed, 0, "list [--json]")?;
            cmd_list(&cfg, parsed.json)
        }
        "unmount" => {
            expect_positionals(&parsed, 1, "unmount <mountpoint_or_branch>")?;
            cmd_unmount(&cfg, &parsed.positionals[0])
        }
        "drop" => {
            expect_positionals(&parsed, 1, "drop <branch>")?;
            cmd_drop(&cfg, &parsed.positionals[0])
        }
        "_serve" => {
            expect_positionals(
                &parsed,
                0,
                "_serve --branch <branch> --db <db> --mountpoint <path> --ready-fd <fd>",
            )?;
            cmd_serve(&cfg, &parsed)
        }
        other => Err(OceanError::InvalidArg(format!(
            "unknown command '{}' (try 'oceanfs --help')",
            other
        ))),
    }
}
