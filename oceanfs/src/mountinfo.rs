use crate::volume::Volume;
use anyhow::{Context, Result, ensure};
use std::{
    ffi::OsStr,
    fs,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
};
pub const PREFIX: &str = "oceanfs-";
// mountinfo escapes whitespace and backslash even in non-UTF-8 paths.
fn decode(raw: &[u8]) -> PathBuf {
    let mut path = Vec::with_capacity(raw.len());
    let mut bytes = raw;
    while !bytes.is_empty() {
        if let [
            b'\\',
            a @ b'0'..=b'3',
            b @ b'0'..=b'7',
            c @ b'0'..=b'7',
            rest @ ..,
        ] = bytes
        {
            path.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
            bytes = rest;
        } else {
            path.push(bytes[0]);
            bytes = &bytes[1..];
        }
    }
    OsStr::from_bytes(&path).into()
}

struct Mount<'a> {
    id: &'a [u8],
    device: &'a [u8],
    root: &'a [u8],
    path: PathBuf,
    volume: Option<Volume>,
}

fn parse(line: &[u8]) -> Option<Mount<'_>> {
    let mut fields = line.split(|b| *b == b' ');
    let id = fields.next()?;
    let device = fields.nth(1)?;
    let root = fields.next()?;
    let path = decode(fields.next()?);
    fields.find(|field| *field == b"-")?;
    let kind = fields.next()?;
    let source = fields.next()?;
    let volume = match source.strip_prefix(PREFIX.as_bytes()) {
        Some(id) if matches!(kind, b"fuse" | b"fuse.oceanfs") && id.starts_with(b"ofs_v_") => {
            Some(std::str::from_utf8(id).ok()?.parse().ok()?)
        }
        _ => None,
    };
    Some(Mount {
        id,
        device,
        root,
        path,
        volume,
    })
}

fn records(table: &[u8]) -> impl Iterator<Item = Result<Mount<'_>>> {
    table
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| parse(line).context("invalid Linux mount record"))
}

pub fn mounts() -> Result<Vec<(PathBuf, Option<Volume>)>> {
    records(&fs::read("/proc/self/mountinfo")?)
        .map(|m| m.map(|m| (m.path, m.volume)))
        .collect()
}

// Ordinary (non-block) FUSE uses an anonymous device with major zero.
// Its minor is the kernel's fusectl connection number. Do not stat the
// mounted root here, since no thread is serving filesystem requests yet.
fn connection(table: &[u8], path: &Path, volume: Volume) -> Result<(u64, u32)> {
    let mut found = None;
    for m in records(table) {
        let m = m?;
        if m.path != path {
            continue;
        }
        ensure!(
            found.is_none() && m.volume == Some(volume) && m.root == b"/",
            "expected a single OceanFS mount for this volume"
        );
        let minor = m
            .device
            .strip_prefix(b"0:")
            .context("expected an anonymous FUSE device")?;
        found = Some((
            std::str::from_utf8(m.id)?.parse()?,
            std::str::from_utf8(minor)?.parse()?,
        ));
    }
    found.context("OceanFS mount disappeared")
}

pub(crate) fn abort_handle(path: &Path, volume: Volume) -> Result<fs::File> {
    use nix::sys::statfs::{FsType, fstatfs};
    const FUSE_CTL_SUPER_MAGIC: FsType = FsType(0x65735543);
    let identify = || connection(&fs::read("/proc/self/mountinfo")?, path, volume);
    let identity = identify()?;
    let file = fs::File::options()
        .write(true)
        .open(format!("/sys/fs/fuse/connections/{}/abort", identity.1))
        .context("shared writable mounts require writable fusectl")?;
    ensure!(
        fstatfs(&file)?.filesystem_type() == FUSE_CTL_SUPER_MAGIC,
        "expected fusectl"
    );
    ensure!(
        identify()? == identity,
        "mount changed while opening fusectl"
    );
    Ok(file)
}

pub fn active() -> Result<std::collections::HashMap<Volume, PathBuf>> {
    Ok(mounts()?
        .into_iter()
        .filter_map(|(path, volume)| Some((volume?, path)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn match_only_oceanfs_and_decode_mountpoint() {
        assert!(parse(b"1 2 0:1 / /mnt ro - fuse oceanfs-ofs_v_bad ro").is_none());
        let line = br"9 1 0:1 / /a\040b\134c ro shared:1 - fuse.oceanfs oceanfs-ofs_v_01010101010101010101010101010101 ro";
        let volume = Volume([1; 16]);
        let path = Path::new(r"/a b\c");
        assert_eq!(connection(line, path, volume).unwrap(), (9, 1));
        assert!(connection(line, path, Volume([2; 16])).is_err());
        assert!(connection(line, Path::new("/other"), volume).is_err());
        assert!(connection(&[line.as_slice(), b"\n", line].concat(), path, volume).is_err());
        assert_eq!(
            parse(b"1 2 0:1 / /mnt ro - fuse.sshfs host ro")
                .unwrap()
                .volume,
            None
        );
    }
}
