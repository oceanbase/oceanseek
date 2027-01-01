//! Attaching and detaching mountpoints.

use std::ffi::CString;
use std::fs::File;
use std::io::{Error, Result};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};

/// The setuid programs that mount and unmount for ordinary users.
const HELPERS: [&str; 2] = ["fusermount3", "fusermount"];

const SUBTYPE: &str = "oceanfs";

/// What appears as the source of the mount.
fn source(branch: &str) -> String {
    format!("oceanfs:{branch}")
}

fn is_root() -> bool {
    unsafe { libc::geteuid() == 0 }
}

/// Mount and return the connection to the kernel, which holds back every access to the
/// files until a session is started on it.
///
/// Mounts made by root are open to all users.
pub fn attach(path: &Path, branch: &str) -> Result<OwnedFd> {
    if is_root() {
        match attach_directly(path, branch) {
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => {} // root of a container
            r => return r,
        }
    }
    attach_with_helper(path, branch)
}

fn attach_directly(path: &Path, branch: &str) -> Result<OwnedFd> {
    let mode = std::fs::metadata(path)?.mode() & libc::S_IFMT;
    let dev = File::options().read(true).write(true).open("/dev/fuse")?;
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let options = format!(
        "fd={},rootmode={mode:o},user_id={uid},group_id={gid},default_permissions,allow_other",
        dev.as_raw_fd()
    );
    let [source, kind, options] = [source(branch), format!("fuse.{SUBTYPE}"), options].map(CString::new);
    let (source, kind, options, path) = (source?, kind?, options?, CString::new(path.as_os_str().as_bytes())?);
    let flags = libc::MS_NOSUID | libc::MS_NODEV;
    match unsafe { libc::mount(source.as_ptr(), path.as_ptr(), kind.as_ptr(), flags, options.as_ptr().cast()) } {
        0 => Ok(dev.into()),
        _ => Err(Error::last_os_error()),
    }
}

/// `fuser` can do this too, but starts the helper twice with `fork`, which copies the page
/// tables of a process holding a large cache. Handing over the socket as standard input
/// needs no code between fork and exec, so the standard library can use `posix_spawn`.
fn attach_with_helper(path: &Path, branch: &str) -> Result<OwnedFd> {
    let source = source(branch).replace('\\', "\\\\").replace(',', "\\,");
    let access = if is_root() { ",allow_other" } else { "" };
    let mut last = Error::other("no helper");
    for helper in HELPERS {
        let (ours, theirs) = UnixStream::pair()?;
        let child = Command::new(helper)
            .args(["-o", &format!("fsname={source},subtype={SUBTYPE},default_permissions{access}"), "--"])
            .arg(path)
            .env("_FUSE_COMMFD", "0")
            .stdin(OwnedFd::from(theirs))
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match child {
            Ok(c) => c,
            Err(e) => {
                last = Error::new(e.kind(), format!("{helper}: {e}"));
                continue;
            }
        };
        // The descriptor arrives once the mount is complete, or never if the helper fails.
        return match receive_fd(&ours) {
            Ok(fd) => {
                std::thread::spawn(move || child.wait());
                Ok(fd)
            }
            Err(e) => match child.wait_with_output()?.stderr.as_slice() {
                [] => Err(e),
                text => Err(Error::other(String::from_utf8_lossy(text).trim().to_string())),
            },
        };
    }
    Err(last)
}

fn receive_fd(s: &UnixStream) -> Result<OwnedFd> {
    let mut byte = [0u8];
    let mut iov = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: 1 };
    let mut control = [0u64; 8]; // aligned, and more than enough for one descriptor
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = std::mem::size_of_val(&control) as _;
    loop {
        let n = unsafe { libc::recvmsg(s.as_raw_fd(), &mut msg, libc::MSG_CMSG_CLOEXEC) };
        if n > 0 {
            break;
        }
        let e = Error::last_os_error();
        if n == 0 {
            return Err(Error::other("the mount helper gave up"));
        } else if e.kind() != std::io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
    unsafe {
        let c = libc::CMSG_FIRSTHDR(&msg);
        if c.is_null() || (*c).cmsg_level != libc::SOL_SOCKET || (*c).cmsg_type != libc::SCM_RIGHTS {
            return Err(Error::other("the mount helper sent no descriptor"));
        }
        Ok(OwnedFd::from_raw_fd(libc::CMSG_DATA(c).cast::<i32>().read_unaligned()))
    }
}

/// Detach a mountpoint with the system call, or with the helper when not root.
pub fn detach(path: &Path, lazy: bool) -> Result<()> {
    let c = CString::new(path.as_os_str().as_bytes())?;
    if unsafe { libc::umount2(c.as_ptr(), if lazy { libc::MNT_DETACH } else { 0 }) } == 0 {
        return Ok(());
    }
    let mut last = Error::last_os_error();
    if last.raw_os_error() != Some(libc::EPERM) {
        return Err(last);
    }
    for helper in HELPERS {
        match Command::new(helper).arg(if lazy { "-uz" } else { "-u" }).arg("--").arg(path).output() {
            Ok(o) if o.status.success() => return Ok(()),
            Ok(o) => return Err(Error::other(String::from_utf8_lossy(&o.stderr).trim().to_string())),
            Err(e) => last = e,
        }
    }
    Err(last)
}

/// Whether the path is a mount whose daemon died.
///
/// `stat` may be answered from the kernel's cache, `statfs` always asks the daemon.
pub fn is_stale(path: &Path) -> bool {
    let Ok(c) = CString::new(path.as_os_str().as_bytes()) else { return false };
    let mut s = unsafe { std::mem::zeroed() };
    unsafe { libc::statfs(c.as_ptr(), &mut s) != 0 && *libc::__errno_location() == libc::ENOTCONN }
}
