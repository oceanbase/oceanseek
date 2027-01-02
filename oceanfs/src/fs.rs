//! Shared Linux filesystem errors and timestamp conversion.
use nix::errno::Errno;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Failure(pub Errno);
pub(crate) type Result<T> = std::result::Result<T, Failure>;

impl From<mysql_async::Error> for Failure {
    fn from(error: mysql_async::Error) -> Self {
        let code = match error {
            mysql_async::Error::Server(e) => match e.code {
                1062 => Errno::EEXIST,
                1114 => Errno::ENOSPC,
                1153 | 1406 => Errno::EFBIG,
                _ => Errno::EIO,
            },
            _ => Errno::EIO,
        };
        Self(code)
    }
}

pub(crate) fn nanos(time: SystemTime) -> Result<i64> {
    let ns = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    ns.try_into().map_err(|_| Failure(Errno::EINVAL))
}
