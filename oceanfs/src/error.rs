//! Error types shared by the OceanFS database and FUSE layers.

/// All errors produced by OceanFS.
#[derive(Debug, thiserror::Error)]
pub enum OceanError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("directory not empty: {0}")]
    NotEmpty(String),
    #[error("is a directory: {0}")]
    IsDir(String),
    #[error("not a directory: {0}")]
    NotDir(String),
    #[error("invalid argument: {0}")]
    InvalidArg(String),
    #[error("busy: {0}")]
    Busy(String),
    #[error("database error: {0}")]
    Db(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl OceanError {
    /// Convert this error to a negative POSIX errno, suitable for FUSE replies.
    pub fn to_errno(&self) -> i32 {
        match self {
            OceanError::NotFound(_) => libc::ENOENT,
            OceanError::AlreadyExists(_) => libc::EEXIST,
            OceanError::NotEmpty(_) => libc::ENOTEMPTY,
            OceanError::IsDir(_) => libc::EISDIR,
            OceanError::NotDir(_) => libc::ENOTDIR,
            OceanError::InvalidArg(_) => libc::EINVAL,
            OceanError::Busy(_) => libc::EBUSY,
            OceanError::Db(_) => libc::EIO,
            OceanError::Io(err) => err.raw_os_error().unwrap_or(libc::EIO),
        }
    }
}

impl From<mysql::Error> for OceanError {
    fn from(err: mysql::Error) -> Self {
        OceanError::Db(err.to_string())
    }
}

/// Convenience result alias used across OceanFS.
pub type Result<T> = std::result::Result<T, OceanError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errno_mapping_matches_contract() {
        assert_eq!(OceanError::NotFound("x".into()).to_errno(), libc::ENOENT);
        assert_eq!(
            OceanError::AlreadyExists("x".into()).to_errno(),
            libc::EEXIST
        );
        assert_eq!(OceanError::NotEmpty("x".into()).to_errno(), libc::ENOTEMPTY);
        assert_eq!(OceanError::IsDir("x".into()).to_errno(), libc::EISDIR);
        assert_eq!(OceanError::NotDir("x".into()).to_errno(), libc::ENOTDIR);
        assert_eq!(OceanError::InvalidArg("x".into()).to_errno(), libc::EINVAL);
        assert_eq!(OceanError::Busy("x".into()).to_errno(), libc::EBUSY);
        assert_eq!(OceanError::Db("x".into()).to_errno(), libc::EIO);
    }

    #[test]
    fn io_error_preserves_os_errno() {
        let err = OceanError::Io(std::io::Error::from_raw_os_error(libc::EACCES));
        assert_eq!(err.to_errno(), libc::EACCES);
        let err = OceanError::Io(std::io::Error::new(std::io::ErrorKind::Other, "boom"));
        assert_eq!(err.to_errno(), libc::EIO);
    }

    #[test]
    fn mysql_errors_become_db_errors() {
        let err: OceanError = mysql::Error::DriverError(mysql::DriverError::Timeout).into();
        assert!(matches!(err, OceanError::Db(_)));
        assert_eq!(err.to_errno(), libc::EIO);
    }
}
