// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Drives whole workspaces through FUSE requests, as a kernel would, without a mount.
//!
//! The tests use an in-memory store with fault injection. With `OCEANFS_TEST_DATABASE=1`,
//! they use the server that the usual `OCEANFS_*` variables describe, one database per test.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use oceanfs::engine::{Engine, PackIds};
use oceanfs::fuse::{op, request, Session};
use oceanfs::import::Import;
use oceanfs::store::{Config, Memory, OceanSeek, Store, StoreError};
use oceanfs::volume::Volume;

struct Disk(Session);

type Outcome<T> = Result<T, i32>;

impl Disk {
    fn new(engine: &Arc<Engine>, name: &str) -> Disk {
        let session = Session::default();
        let volume = Volume { engine: engine.clone(), branch: engine.branch(name).unwrap() };
        assert!(session.volume.set(volume).is_ok());
        Disk(session)
    }

    fn call(&self, opcode: u32, node: u64, body: &[u8]) -> Outcome<Vec<u8>> {
        let mut out = Vec::new();
        assert!(self.0.handle(&request(opcode, 42, node, body), &mut out));
        assert_eq!(u32::from_ne_bytes(out[0..4].try_into().unwrap()) as usize, out.len());
        assert_eq!(out[8..16], 42u64.to_ne_bytes());
        match i32::from_ne_bytes(out[4..8].try_into().unwrap()) {
            0 => Ok(out.split_off(16)),
            e => Err(-e),
        }
    }

    fn lookup(&self, dir: u64, name: &str) -> Outcome<u64> {
        let entry = self.call(op::LOOKUP, dir, &zero_ended(&[name]))?;
        match u64::from_ne_bytes(entry[0..8].try_into().unwrap()) {
            0 => Err(libc::ENOENT),
            node => Ok(node),
        }
    }

    fn walk(&self, path: &str) -> Outcome<u64> {
        path.split('/').filter(|p| !p.is_empty()).try_fold(1, |dir, name| self.lookup(dir, name))
    }

    fn split<'a>(&self, path: &'a str) -> Outcome<(u64, &'a str)> {
        let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
        Ok((self.walk(dir)?, name))
    }

    fn node_of(entry: &[u8]) -> u64 {
        u64::from_ne_bytes(entry[0..8].try_into().unwrap())
    }

    fn create(&self, path: &str) -> Outcome<u64> {
        let (dir, name) = self.split(path)?;
        let mut body = words(&[0, 0o644, 0, 0]);
        body.extend(zero_ended(&[name]));
        Ok(Self::node_of(&self.call(op::CREATE, dir, &body)?))
    }

    fn mkdir(&self, path: &str) -> Outcome<u64> {
        let (dir, name) = self.split(path)?;
        let mut body = words(&[0o755, 0]);
        body.extend(zero_ended(&[name]));
        Ok(Self::node_of(&self.call(op::MKDIR, dir, &body)?))
    }

    fn truncate(&self, node: u64, size: u64) -> Outcome<()> {
        let mut body = vec![0u8; 88];
        body[0..4].copy_from_slice(&8u32.to_ne_bytes());
        body[16..24].copy_from_slice(&size.to_ne_bytes());
        self.call(op::SETATTR, node, &body).map(drop)
    }

    fn write_at(&self, node: u64, offset: u64, data: &[u8]) -> Outcome<()> {
        for (i, part) in data.chunks(1 << 20).enumerate() {
            let mut body = longs(&[0, offset + ((i as u64) << 20)]);
            body.extend(words(&[part.len() as u32, 0, 0, 0, 0, 0]));
            body.extend_from_slice(part);
            let reply = self.call(op::WRITE, node, &body)?;
            assert_eq!(reply[0..4], (part.len() as u32).to_ne_bytes());
        }
        Ok(())
    }

    /// Replace a file like a shell redirection does.
    fn put(&self, path: &str, data: &[u8]) -> Outcome<()> {
        let node = match self.walk(path) {
            Ok(node) => {
                self.truncate(node, 0)?;
                node
            }
            Err(_) => self.create(path)?,
        };
        self.write_at(node, 0, data)
    }

    fn read_at(&self, node: u64, offset: u64, size: u32) -> Outcome<Vec<u8>> {
        let mut body = longs(&[0, offset]);
        body.extend(words(&[size, 0, 0, 0, 0, 0]));
        self.call(op::READ, node, &body)
    }

    fn get(&self, path: &str) -> Outcome<Vec<u8>> {
        let node = self.walk(path)?;
        let size = self.size(node)?;
        let mut out = Vec::new();
        while (out.len() as u64) < size {
            out.extend(self.read_at(node, out.len() as u64, 128 * 1024)?);
        }
        assert!(self.read_at(node, size, 4096)?.is_empty());
        // The kernel may also ask for a part that starts anywhere.
        for offset in (0..size).step_by(12_288) {
            let end = size.min(offset + 4096);
            assert_eq!(self.read_at(node, offset, 4096)?, out[offset as usize..end as usize]);
        }
        Ok(out)
    }

    fn size(&self, node: u64) -> Outcome<u64> {
        let reply = self.call(op::GETATTR, node, &[0; 16])?;
        Ok(u64::from_ne_bytes(reply[24..32].try_into().unwrap()))
    }

    fn unlink(&self, path: &str) -> Outcome<()> {
        let (dir, name) = self.split(path)?;
        self.call(op::UNLINK, dir, &zero_ended(&[name])).map(drop)
    }

    fn rmdir(&self, path: &str) -> Outcome<()> {
        let (dir, name) = self.split(path)?;
        self.call(op::RMDIR, dir, &zero_ended(&[name])).map(drop)
    }

    fn rename(&self, from: &str, to: &str) -> Outcome<()> {
        let ((a, from), (b, to)) = (self.split(from)?, self.split(to)?);
        let mut body = longs(&[b, 0]);
        body.extend(zero_ended(&[from, to]));
        self.call(op::RENAME2, a, &body).map(drop)
    }

    /// Names and types in a directory, read in small pieces.
    fn list(&self, node: u64, plus: bool) -> Vec<(String, u32)> {
        let opened = self.call(op::OPENDIR, node, &[0; 8]).unwrap();
        let handle = u64::from_ne_bytes(opened[0..8].try_into().unwrap());
        let (mut offset, mut names) = (0u64, Vec::new());
        loop {
            let mut body = longs(&[handle, offset]);
            body.extend(words(&[700, 0, 0, 0, 0, 0]));
            let data = self.call(if plus { op::READDIRPLUS } else { op::READDIR }, node, &body).unwrap();
            if data.is_empty() {
                break;
            }
            let mut at = 0;
            while at < data.len() {
                at += if plus { 128 } else { 0 };
                offset = u64::from_ne_bytes(data[at + 8..at + 16].try_into().unwrap());
                let len = u32::from_ne_bytes(data[at + 16..at + 20].try_into().unwrap()) as usize;
                let kind = u32::from_ne_bytes(data[at + 20..at + 24].try_into().unwrap());
                names.push((String::from_utf8(data[at + 24..at + 24 + len].to_vec()).unwrap(), kind));
                at += (24 + len).next_multiple_of(8);
            }
        }
        self.call(op::RELEASEDIR, node, &longs(&[handle, 0, 0])).unwrap();
        assert_eq!(names[..2], [(".".to_string(), 4), ("..".to_string(), 4)]);
        names.split_off(2)
    }

    /// Every path with its content. Directories have no content.
    fn manifest(&self) -> BTreeMap<String, Option<Vec<u8>>> {
        let mut out = BTreeMap::new();
        let mut open = vec![String::new()];
        while let Some(dir) = open.pop() {
            for (name, kind) in self.list(self.walk(&dir).unwrap(), dir.len() % 2 == 0) {
                let path = format!("{dir}{name}");
                if kind == 4 {
                    open.push(format!("{path}/"));
                    out.insert(path, None);
                } else if kind == 8 {
                    out.insert(path.clone(), Some(self.get(&path).unwrap()));
                }
            }
        }
        out
    }
}

fn words(values: &[u32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_ne_bytes()).collect()
}

fn longs(values: &[u64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_ne_bytes()).collect()
}

fn zero_ended(names: &[&str]) -> Vec<u8> {
    names.iter().flat_map(|n| n.bytes().chain([0])).collect()
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        // Half of the content compresses well.
        let noise = self.below(2) == 0;
        (0..len).map(|i| if noise { self.next() as u8 } else { (i / 100) as u8 }).collect()
    }
}

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Folder {
        let path = std::env::temp_dir().join(format!("oceanfs-test-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Folder(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn database() -> bool {
    std::env::var_os("OCEANFS_TEST_DATABASE").is_some()
}

fn store(name: &str) -> Arc<dyn Store> {
    if !database() {
        return Arc::new(Memory::default());
    }
    let mut config = Config::from_env().unwrap();
    config.database = format!("oceanfs_test_{name}");
    let store = OceanSeek::new(config);
    store.execute("DROP TABLE IF EXISTS ofs_store").unwrap();
    Arc::new(store)
}

fn open(store: &Arc<dyn Store>) -> Arc<Engine> {
    Engine::open(store.clone(), PackIds::new()).unwrap()
}

fn import(engine: &Arc<Engine>, source: &Path, name: &str) -> Result<(), String> {
    let ids = PackIds::new();
    let import = Import::start(source, &ids)?;
    engine.create(name, || import.finish(engine))
}

/// A small project with nested, empty, binary, linked and multi-chunk files.
fn project(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut random = Random(7);
    let mut manifest = BTreeMap::new();
    for dir in ["src", "src/deep", "src/deep/er", "empty", "data"] {
        fs::create_dir(root.join(dir)).unwrap();
        manifest.insert(dir.to_string(), None);
    }
    for i in 0..300 {
        let dir = ["", "src/", "src/deep/", "src/deep/er/"][i % 4];
        let len = random.below(20_000) as usize;
        manifest.insert(format!("{dir}file-{i}.txt"), Some(random.bytes(len)));
    }
    manifest.insert("data/none".into(), Some(Vec::new()));
    manifest.insert("data/exact".into(), Some(random.bytes(128 * 1024)));
    manifest.insert("data/large".into(), Some(random.bytes(5_000_001)));
    manifest.insert("data/name with spaces ü".into(), Some(b"x".to_vec()));
    for (path, data) in &manifest {
        if let Some(data) = data {
            fs::write(root.join(path), data).unwrap();
        }
    }
    std::os::unix::fs::symlink("../src/file-1.txt", root.join("data/link")).unwrap();
    fs::hard_link(root.join("data/large"), root.join("data/twin")).unwrap();
    manifest.insert("data/twin".into(), manifest["data/large"].clone());
    manifest
}

#[test]
fn an_imported_project_no_longer_needs_its_source() {
    let folder = Folder::new("import");
    let manifest = project(&folder.0);
    let store = store("import");
    let engine = open(&store);
    import(&engine, &folder.0, "main").unwrap();
    fs::remove_dir_all(&folder.0).unwrap();
    for engine in [engine, open(&store)] {
        let disk = Disk::new(&engine, "main");
        assert_eq!(disk.manifest(), manifest);
        let link = disk.walk("data/link").unwrap();
        assert_eq!(disk.call(op::READLINK, link, &[]).unwrap(), b"../src/file-1.txt");
        assert_eq!(disk.walk("data/large"), disk.walk("data/twin"));
        let attributes = disk.call(op::GETATTR, disk.walk("data/twin").unwrap(), &[0; 16]).unwrap();
        assert_eq!(attributes[16 + 64..16 + 68], 2u32.to_ne_bytes(), "both names count");
    }
}

#[test]
fn a_failed_import_leaves_nothing_behind() {
    let engine = open(&store("failed_import"));
    assert!(import(&engine, Path::new("/does/not/exist"), "main").is_err());
    let folder = Folder::new("failed");
    import(&engine, &folder.0, "main").unwrap();
    assert!(import(&engine, &folder.0, "main").unwrap_err().contains("already exists"));
    assert_eq!(engine.branches().len(), 1);
}

#[test]
fn forks_are_snapshots_and_independent() {
    let store = store("forks");
    let engine = open(&store);
    let folder = Folder::new("forks");
    fs::write(folder.0.join("config"), "shared").unwrap();
    fs::write(folder.0.join("old"), "old").unwrap();
    import(&engine, &folder.0, "main").unwrap();
    let main = Disk::new(&engine, "main");
    main.put("added", b"before").unwrap();
    main.put("config", b"changed").unwrap();
    main.unlink("old").unwrap();
    engine.fork("main", "trial").unwrap();
    main.put("note", b"after the fork").unwrap();
    main.put("config", b"changed again").unwrap();

    let trial = Disk::new(&engine, "trial");
    let expected: BTreeMap<_, _> =
        [("added".to_string(), Some(b"before".to_vec())), ("config".to_string(), Some(b"changed".to_vec()))].into();
    assert_eq!(trial.manifest(), expected);
    let before = main.manifest();
    trial.unlink("config").unwrap();
    trial.put("added", b"trial").unwrap();
    trial.put("own", b"own").unwrap();
    assert_eq!(main.manifest(), before);
    let after = trial.manifest();
    main.unlink("added").unwrap();
    main.put("config", b"third").unwrap();
    assert_eq!(trial.manifest(), after);

    assert!(engine.fork("main", "trial").is_err());
    engine.drop_branch("trial").unwrap();
    assert!(engine.branch("trial").is_err());
    engine.fork("main", "trial").unwrap();
    assert_eq!(Disk::new(&engine, "trial").manifest(), main.manifest());
    // The parent may go first.
    engine.drop_branch("main").unwrap();
    let expected = Disk::new(&engine, "trial").manifest();
    let engine = open(&store);
    assert_eq!(engine.branches().len(), 1);
    assert_eq!(Disk::new(&engine, "trial").manifest(), expected);
}

#[test]
fn shorter_content_replaces_longer_content() {
    let engine = open(&store("overwrite"));
    let folder = Folder::new("overwrite");
    import(&engine, &folder.0, "main").unwrap();
    let disk = Disk::new(&engine, "main");
    let mut random = Random(3);
    disk.mkdir("new").unwrap();
    let (long, short) = (random.bytes(200_000), random.bytes(70_000));
    disk.put("new/blob", &long).unwrap();
    engine.flush().unwrap();
    assert_eq!(disk.get("new/blob").unwrap(), long);
    disk.put("new/blob", &short).unwrap();
    assert_eq!(disk.get("new/blob").unwrap(), short);
    // Bytes cut off by a truncation never come back.
    engine.flush().unwrap();
    let node = disk.walk("new/blob").unwrap();
    disk.truncate(node, 66_000).unwrap();
    disk.truncate(node, 150_000).unwrap();
    let mut expected = short[..66_000].to_vec();
    expected.resize(150_000, 0);
    assert_eq!(disk.get("new/blob").unwrap(), expected);
    engine.flush().unwrap();
    disk.write_at(node, 66_010, b"!").unwrap();
    expected[66_010] = b'!';
    assert_eq!(disk.get("new/blob").unwrap(), expected);
}

#[test]
fn an_unlinked_file_stays_readable_while_the_kernel_refers_to_it() {
    let engine = open(&store("unlinked"));
    let folder = Folder::new("unlinked");
    import(&engine, &folder.0, "main").unwrap();
    let disk = Disk::new(&engine, "main");
    let node = disk.create("temporary").unwrap();
    disk.write_at(node, 0, b"content").unwrap();
    disk.unlink("temporary").unwrap();
    disk.write_at(node, 7, b" more").unwrap();
    engine.flush().unwrap();
    assert_eq!(disk.read_at(node, 0, 100).unwrap(), b"content more");
    let mut out = Vec::new();
    assert!(!disk.0.handle(&request(op::FORGET, 1, node, &1u64.to_ne_bytes()), &mut out));
    assert_eq!(disk.read_at(node, 0, 100), Err(libc::ENOENT));
}

/// A plain model of a file system: paths with content, `None` for directories.
type Model = BTreeMap<String, Option<Vec<u8>>>;

fn random_step(random: &mut Random, disk: &Disk, model: &mut Model) {
    let dirs: Vec<String> =
        model.iter().filter(|(_, v)| v.is_none()).map(|(k, _)| format!("{k}/")).chain([String::new()]).collect();
    let files: Vec<String> = model.iter().filter(|(_, v)| v.is_some()).map(|(k, _)| k.clone()).collect();
    let dir = &dirs[random.below(dirs.len() as u64) as usize];
    let path = format!("{dir}n{}", random.below(12));
    let file = files.get(random.below(files.len().max(1) as u64) as usize).cloned();
    match (random.below(10), file) {
        (0 | 1, _) if model.get(&path) != Some(&None) => {
            let limit = [10, 5_000, 200_000][random.below(3) as usize];
            let len = random.below(limit) as usize;
            let data = random.bytes(len);
            disk.put(&path, &data).unwrap();
            model.insert(path, Some(data));
        }
        (2, _) => {
            let expected = if model.contains_key(&path) { Err(libc::EEXIST) } else { Ok(()) };
            assert_eq!(disk.mkdir(&path).map(drop), expected);
            model.entry(path).or_insert(None);
        }
        (3..=5, Some(file)) => {
            let data = model.get_mut(&file).unwrap().as_mut().unwrap();
            let offset = random.below(data.len() as u64 + 70_000) as usize;
            let len = random.below(90_000) as usize + 1;
            let new = random.bytes(len);
            if data.len() < offset + len {
                data.resize(offset + len, 0);
            }
            data[offset..offset + len].copy_from_slice(&new);
            disk.write_at(disk.walk(&file).unwrap(), offset as u64, &new).unwrap();
        }
        (6, Some(file)) => {
            let data = model.get_mut(&file).unwrap().as_mut().unwrap();
            let size = random.below(data.len() as u64 + 10_000);
            data.resize(size as usize, 0);
            disk.truncate(disk.walk(&file).unwrap(), size).unwrap();
        }
        (7, Some(file)) => {
            disk.unlink(&file).unwrap();
            model.remove(&file);
        }
        (8, Some(file)) if model.get(&path) != Some(&None) => {
            disk.rename(&file, &path).unwrap();
            let data = model.remove(&file).unwrap();
            model.insert(path, data);
        }
        (9, _) if model.get(&path) == Some(&None) => {
            let prefix = format!("{path}/");
            if model.keys().any(|k| k.starts_with(&prefix)) {
                assert_eq!(disk.rmdir(&path), Err(libc::ENOTEMPTY));
            } else {
                disk.rmdir(&path).unwrap();
                model.remove(&path);
            }
        }
        _ => {}
    }
}

#[test]
fn random_histories_match_a_model() {
    let steps = if database() { 600 } else { 3000 };
    for seed in 1..=4 {
        let store = store(&format!("random{seed}"));
        let mut engine = open(&store);
        let folder = Folder::new(&format!("random{seed}"));
        import(&engine, &folder.0, "w0").unwrap();
        let mut random = Random(seed * 7919);
        let mut models: Vec<(String, Model)> = vec![("w0".into(), Model::new())];
        let mut disks = vec![Disk::new(&engine, "w0")];
        for step in 0..steps {
            let i = random.below(models.len() as u64) as usize;
            random_step(&mut random, &disks[i], &mut models[i].1);
            match random.below(200) {
                0 | 1 if models.len() < 6 => {
                    let name = format!("w{}", step + 1);
                    engine.fork(&models[i].0, &name).unwrap();
                    let model = models[i].1.clone();
                    models.push((name.clone(), model));
                    disks.push(Disk::new(&engine, &name));
                }
                2 if models.len() > 1 => {
                    engine.drop_branch(&models[i].0).unwrap();
                    models.remove(i);
                    disks.remove(i);
                }
                3 => drop(engine.collect().unwrap()),
                4 => engine.checkpoint().unwrap(),
                5 => {
                    engine.flush().unwrap();
                    engine.stop();
                    engine = open(&store);
                    disks = models.iter().map(|(name, _)| Disk::new(&engine, name)).collect();
                }
                6 => assert_eq!(disks[i].manifest(), models[i].1, "seed {seed} step {step}"),
                _ => {}
            }
        }
        for (disk, (name, model)) in disks.iter().zip(&models) {
            assert_eq!(&disk.manifest(), model, "seed {seed} workspace {name}");
        }
        // Dropping everything releases all content.
        for (name, _) in &models {
            engine.drop_branch(name).unwrap();
        }
        engine.collect().unwrap();
        assert_eq!(store.pack_ids().unwrap(), Vec::<u64>::new());
    }
}

#[test]
fn interrupted_commits_are_repeated_without_loss_or_duplication() {
    let memory = Arc::new(Memory::default());
    let store: Arc<dyn Store> = memory.clone();
    let engine = open(&store);
    let folder = Folder::new("faults");
    import(&engine, &folder.0, "main").unwrap();
    let disk = Disk::new(&engine, "main");
    for (round, counter) in [&memory.fail_before, &memory.fail_after, &memory.fail_before].into_iter().enumerate() {
        *counter.lock().unwrap() = 2;
        disk.put("file", format!("round {round}").as_bytes()).unwrap();
        engine.fork("main", &format!("fork{round}")).unwrap();
    }
    let engine = open(&store);
    for round in 0..3 {
        let fork = Disk::new(&engine, &format!("fork{round}"));
        assert_eq!(fork.get("file").unwrap(), format!("round {round}").as_bytes());
    }
}

#[test]
fn a_crash_leaves_a_state_that_really_existed() {
    // Both files are always written in the same order, so `b` may lag behind but never lead.
    let memory = Arc::new(Memory::default());
    let store: Arc<dyn Store> = memory.clone();
    let engine = open(&store);
    let folder = Folder::new("crash");
    import(&engine, &folder.0, "main").unwrap();
    let disk = Disk::new(&engine, "main");
    disk.put("a", b"000").unwrap();
    disk.put("b", b"000").unwrap();
    let (a, b) = (disk.walk("a").unwrap(), disk.walk("b").unwrap());
    engine.flush().unwrap();
    for i in 0..200 {
        let text = format!("{i:03}");
        disk.write_at(a, 0, text.as_bytes()).unwrap();
        disk.write_at(b, 0, text.as_bytes()).unwrap();
        if i % 5 == 0 {
            std::thread::sleep(std::time::Duration::from_millis(3));
        }
        // What a process that dies now would find.
        let copy = Memory::default();
        *copy.log.lock().unwrap() = memory.log.lock().unwrap().clone();
        *copy.packs.lock().unwrap() = memory.packs.lock().unwrap().clone();
        let found = open(&(Arc::new(copy) as Arc<dyn Store>));
        let found = Disk::new(&found, "main");
        let number = |name: &str| String::from_utf8(found.get(name).unwrap()).unwrap().parse::<i32>().unwrap();
        let (a, b) = (number("a"), number("b"));
        assert!(a == b || a == b + 1, "a = {a}, b = {b}");
    }
}

#[test]
fn a_second_writer_is_refused_instead_of_corrupting_the_log() {
    let store = store("second");
    let folder = Folder::new("second");
    let first = open(&store);
    import(&first, &folder.0, "main").unwrap();
    let second = open(&store);
    Disk::new(&first, "main").put("first", b"1").unwrap();
    first.flush().unwrap();
    let late = Disk::new(&second, "main");
    late.put("second", b"2").unwrap();
    assert_eq!(second.flush(), Err(StoreError::Conflict.to_string()));
    assert_eq!(late.put("third", b"3"), Err(libc::EIO));
    let third = open(&store);
    assert_eq!(Disk::new(&third, "main").manifest().into_keys().collect::<Vec<_>>(), ["first"]);
}

#[test]
fn many_writers_and_forks_at_once() {
    let store = store("parallel");
    let engine = open(&store);
    let folder = Folder::new("parallel");
    import(&engine, &folder.0, "main").unwrap();
    let disk = Disk::new(&engine, "main");
    std::thread::scope(|scope| {
        for t in 0..4 {
            let disk = &disk;
            scope.spawn(move || {
                let mut random = Random(t + 1);
                for i in 0..50 {
                    let data = random.bytes(30_000);
                    disk.put(&format!("{t}-{i}"), &data).unwrap();
                    assert_eq!(disk.get(&format!("{t}-{i}")).unwrap(), data);
                }
            });
        }
        for f in 0..10 {
            engine.fork("main", &format!("fork{f}")).unwrap();
            engine.collect().unwrap();
        }
    });
    engine.flush().unwrap();
    let expected = disk.manifest();
    assert_eq!(expected.len(), 200);
    let engine = open(&store);
    assert_eq!(Disk::new(&engine, "main").manifest(), expected);
    for f in 0..10 {
        // A file in a fork is complete unless its write was still in progress.
        for (name, data) in Disk::new(&engine, &format!("fork{f}")).manifest() {
            let (found, full) = (data.unwrap(), expected[&name].clone().unwrap());
            assert!(found.is_empty() || found == full, "{name}");
        }
    }
}
