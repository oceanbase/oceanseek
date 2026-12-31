// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Attaching FUSE sessions to the directory tree.
//!
//! With root privileges a mount is prepared ahead of time: the kernel object exists and the
//! protocol handshake is done before anyone asks for it. Mounting a workspace then only moves
//! it to its mount point. Without privileges `fusermount3` creates the mount on request.

use std::io;
use std::os::fd::OwnedFd;
use std::path::Path;

/// The kernel side of a session.
pub struct Device {
    pub fd: OwnedFd,
    /// A mount that is not attached to any path yet. Closing it discards the mount.
    pub detached: Option<OwnedFd>,
}

pub fn privileged() -> bool {
    unsafe { libc::geteuid() == 0 }
}

/// Whether a path is a mount whose serving process has died.
pub fn is_stale(path: &Path) -> bool {
    std::fs::metadata(path).is_err_and(|e| e.raw_os_error() == Some(libc::ENOTCONN))
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::ffi::{CStr, CString};
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::OnceLock;

    const FLAGS: libc::c_ulong = libc::MS_NOSUID | libc::MS_NODEV;
    const SET_FLAG: usize = 0;
    const SET_STRING: usize = 1;
    const CREATE: usize = 6;

    fn check(result: libc::c_long) -> io::Result<RawFd> {
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(result as RawFd)
    }

    fn owned(result: libc::c_long) -> io::Result<OwnedFd> {
        // The caller passes the result of a call that creates a descriptor.
        check(result).map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
    }

    fn text(path: &Path) -> io::Result<CString> {
        CString::new(path.as_os_str().as_bytes()).map_err(|_| io::ErrorKind::InvalidInput.into())
    }

    fn open_device() -> io::Result<OwnedFd> {
        owned(unsafe { libc::open(c"/dev/fuse".as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) }.into())
    }

    /// Create a mount that has no path yet. Needs root and Linux 5.2.
    pub fn prepare() -> io::Result<Device> {
        let fd = open_device()?;
        let context = owned(unsafe { libc::syscall(libc::SYS_fsopen, c"fuse".as_ptr(), 1usize) })?;
        let set = |command: usize, key: Option<&CStr>, value: Option<&str>| {
            let value = value.map(CString::new).transpose()?;
            let key = key.map_or(std::ptr::null(), CStr::as_ptr);
            let value = value.as_ref().map_or(std::ptr::null(), |v| v.as_ptr());
            check(unsafe { libc::syscall(libc::SYS_fsconfig, context.as_raw_fd(), command, key, value, 0usize) })
        };
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        set(SET_STRING, Some(c"source"), Some("oceanfs"))?;
        set(SET_STRING, Some(c"subtype"), Some("oceanfs"))?;
        set(SET_STRING, Some(c"fd"), Some(&fd.as_raw_fd().to_string()))?;
        set(SET_STRING, Some(c"rootmode"), Some("40000"))?;
        set(SET_STRING, Some(c"user_id"), Some(&uid.to_string()))?;
        set(SET_STRING, Some(c"group_id"), Some(&gid.to_string()))?;
        set(SET_FLAG, Some(c"allow_other"), None)?;
        set(SET_FLAG, Some(c"default_permissions"), None)?;
        set(CREATE, None, None)?;
        const NOSUID_NODEV: usize = 2 | 4;
        let detached = owned(unsafe { libc::syscall(libc::SYS_fsmount, context.as_raw_fd(), 1usize, NOSUID_NODEV) })?;
        Ok(Device { fd, detached: Some(detached) })
    }

    /// Open and close a file on a prepared mount. The kernel learns that this file system wants
    /// no OPEN and FLUSH requests, before the first real file is read.
    pub fn rehearse(device: &Device) {
        if let Some(mount) = &device.detached {
            let name = CString::new(crate::fuse::REHEARSAL).expect("no NUL");
            drop(owned(
                unsafe { libc::openat(mount.as_raw_fd(), name.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) }.into(),
            ));
        }
    }

    /// Move a prepared mount to its mount point.
    pub fn attach(device: &mut Device, path: &Path) -> io::Result<()> {
        const FROM_EMPTY_PATH: usize = 4;
        let Some(mount) = &device.detached else { return Ok(()) };
        let target = text(path)?;
        check(unsafe {
            libc::syscall(
                libc::SYS_move_mount,
                mount.as_raw_fd(),
                c"".as_ptr(),
                libc::AT_FDCWD,
                target.as_ptr(),
                FROM_EMPTY_PATH,
            )
        })?;
        device.detached = None;
        Ok(())
    }

    /// Create a mount directly at its mount point.
    pub fn mount(path: &Path) -> io::Result<Device> {
        if !privileged() {
            return helper(path);
        }
        let fd = open_device()?;
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let options = format!(
            "fd={},rootmode=40000,user_id={uid},group_id={gid},allow_other,default_permissions",
            fd.as_raw_fd()
        );
        let options = CString::new(options)?;
        let target = text(path)?;
        check(
            unsafe {
                libc::mount(
                    c"oceanfs".as_ptr(),
                    target.as_ptr(),
                    c"fuse.oceanfs".as_ptr(),
                    FLAGS,
                    options.as_ptr().cast(),
                )
            }
            .into(),
        )?;
        Ok(Device { fd, detached: None })
    }

    /// The helper, searched for once.
    fn fusermount() -> Command {
        static PROGRAM: OnceLock<PathBuf> = OnceLock::new();
        let program = PROGRAM.get_or_init(|| {
            let path = std::env::var_os("PATH").unwrap_or_default();
            let places: Vec<PathBuf> =
                ["/usr/bin".into(), "/bin".into()].into_iter().chain(std::env::split_paths(&path)).collect();
            let find = |name: &str| places.iter().map(|place| place.join(name)).find(|p| p.exists());
            find("fusermount3").or_else(|| find("fusermount")).unwrap_or_else(|| "fusermount3".into())
        });
        Command::new(program)
    }

    fn run(command: &mut Command) -> io::Result<()> {
        let output = command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped()).output()?;
        if output.status.success() {
            return Ok(());
        }
        Err(io::Error::other(String::from_utf8_lossy(&output.stderr).trim().to_string()))
    }

    /// Mount through the set-user-ID helper, which passes the device back over a socket.
    fn helper(path: &Path) -> io::Result<Device> {
        let (ours, theirs) = UnixStream::pair()?;
        // The helper inherits its end of the socket.
        check(unsafe { libc::fcntl(theirs.as_raw_fd(), libc::F_SETFD, 0) }.into())?;
        let mut command = fusermount();
        command.env("_FUSE_COMMFD", theirs.as_raw_fd().to_string());
        command.args(["-o", "nosuid,nodev,fsname=oceanfs,subtype=oceanfs", "--"]).arg(path);
        let mut child = command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped()).spawn()?;
        drop(theirs);
        // The device arrives once the mount exists. The end of the helper need not be awaited.
        let received = receive(&ours);
        if received.is_ok() {
            std::thread::spawn(move || child.wait_with_output());
            return Ok(Device { fd: received?, detached: None });
        }
        let mut message = String::new();
        if let Some(mut stderr) = child.stderr.take() {
            let _ = stderr.read_to_string(&mut message);
        }
        let _ = child.wait();
        Err(io::Error::other(format!("fusermount3: {}", message.trim())))
    }

    fn receive(socket: &UnixStream) -> io::Result<OwnedFd> {
        let mut byte = 0u8;
        let mut control = [0u64; 8];
        unsafe {
            let mut data = libc::iovec { iov_base: (&raw mut byte).cast(), iov_len: 1 };
            let mut message: libc::msghdr = std::mem::zeroed();
            message.msg_iov = &mut data;
            message.msg_iovlen = 1;
            message.msg_control = control.as_mut_ptr().cast();
            message.msg_controllen = std::mem::size_of_val(&control) as _;
            check(libc::recvmsg(socket.as_raw_fd(), &mut message, libc::MSG_CMSG_CLOEXEC) as libc::c_long)?;
            let header = libc::CMSG_FIRSTHDR(&message);
            if header.is_null() || (*header).cmsg_type != libc::SCM_RIGHTS {
                return Err(io::Error::other("fusermount3 did not return a device"));
            }
            Ok(OwnedFd::from_raw_fd(std::ptr::read_unaligned(libc::CMSG_DATA(header).cast())))
        }
    }

    /// Detach a mount. `lazy` also works while files are open.
    pub fn unmount(path: &Path, lazy: bool) -> io::Result<()> {
        if privileged() {
            let flags = libc::UMOUNT_NOFOLLOW | if lazy { libc::MNT_DETACH } else { 0 };
            check(unsafe { libc::umount2(text(path)?.as_ptr(), flags) }.into())?;
            return Ok(());
        }
        let mut command = fusermount();
        command.arg("-u");
        if lazy {
            command.arg("-z");
        }
        run(command.arg("--").arg(path))
    }
}

#[cfg(target_os = "linux")]
pub use linux::{attach, mount, prepare, rehearse, unmount};

#[cfg(not(target_os = "linux"))]
mod other {
    use super::*;

    fn unsupported<T>() -> io::Result<T> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "mounting needs Linux"))
    }

    pub fn prepare() -> io::Result<Device> {
        unsupported()
    }

    pub fn rehearse(_: &Device) {}

    pub fn attach(_: &mut Device, _: &Path) -> io::Result<()> {
        unsupported()
    }

    pub fn mount(_: &Path) -> io::Result<Device> {
        unsupported()
    }

    pub fn unmount(_: &Path, _: bool) -> io::Result<()> {
        unsupported()
    }
}

#[cfg(not(target_os = "linux"))]
pub use other::{attach, mount, prepare, rehearse, unmount};
