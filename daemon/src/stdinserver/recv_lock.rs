//! Cross-process admission lock for receive-side dataset mutations.
//!
//! Every SSH recv channel is a separate `arctern` process, so an in-memory
//! mutex cannot prevent two `zfs recv` processes from targeting the same
//! dataset. Advisory `flock(2)` locks survive for the lifetime of the open
//! file descriptor and are released by the kernel if a dispatcher dies.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use rustix::fs::{FlockOperation, OFlags};
use sha2::{Digest, Sha256};

#[derive(Debug, thiserror::Error)]
pub enum RecvLockError {
    #[error("receive already active for {dataset}")]
    Busy { dataset: String },
    #[error(
        "cannot create the receive lock for {dataset} in {}: {source}; the receiving user must own its state_dir (see \"Root or a dedicated user?\" in docs/install.md)",
        dir.display()
    )]
    LockDir {
        dataset: String,
        dir: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("flock receive lock for {dataset}: {source}")]
    Io {
        dataset: String,
        #[source]
        source: io::Error,
    },
}

#[derive(Debug, Clone)]
pub struct RecvLocks {
    dir: PathBuf,
}

impl RecvLocks {
    pub fn new(state_dir: &Path) -> Self {
        Self {
            dir: state_dir.join("recv-locks"),
        }
    }

    pub fn acquire(&self, dataset: &str) -> Result<RecvLock, RecvLockError> {
        let lock_dir_error = |source| RecvLockError::LockDir {
            dataset: dataset.to_string(),
            dir: self.dir.clone(),
            source,
        };
        fs::create_dir_all(&self.dir).map_err(lock_dir_error)?;
        let digest = Sha256::digest(dataset.as_bytes());
        let path = self.dir.join(format!("{digest:x}.lock"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags((OFlags::CLOEXEC | OFlags::NOFOLLOW).bits() as i32)
            .open(path)
            .map_err(lock_dir_error)?;
        match rustix::fs::flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(RecvLock { file }),
            Err(rustix::io::Errno::WOULDBLOCK) => Err(RecvLockError::Busy {
                dataset: dataset.to_string(),
            }),
            Err(errno) => Err(RecvLockError::Io {
                dataset: dataset.to_string(),
                source: io::Error::from(errno),
            }),
        }
    }
}

#[derive(Debug)]
pub struct RecvLock {
    file: File,
}

impl Drop for RecvLock {
    // Closing the descriptor does not release the lock while a copy of
    // it is open: a child forked by another thread holds one until it
    // execs, and an acquire in that window saw the dataset as busy.
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self.file, FlockOperation::Unlock);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "arctern-recv-lock-{name}-{}-{}",
            std::process::id(),
            getrandom::u64().expect("random suffix")
        ))
    }

    #[test]
    fn excludes_same_dataset_and_releases_on_drop() {
        let dir = test_dir("exclusive");
        let locks = RecvLocks::new(&dir);
        let first = locks.acquire("tank/backup/home").unwrap();
        assert!(matches!(
            locks.acquire("tank/backup/home"),
            Err(RecvLockError::Busy { .. })
        ));
        drop(first);
        locks.acquire("tank/backup/home").unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    // A receiving user that cannot write its state_dir got a bare
    // "Permission denied" for every receive, with no hint of which
    // directory or what to change.
    #[test]
    fn an_unusable_lock_dir_is_named_with_the_fix() {
        let state_dir = test_dir("unusable");
        // A file where the directory should be fails the same way for
        // root as for anyone, unlike a permission bit.
        fs::write(&state_dir, b"").unwrap();
        let err = RecvLocks::new(&state_dir)
            .acquire("tank/backup/home")
            .unwrap_err();
        let message = err.to_string();
        let lock_dir = state_dir.join("recv-locks");
        assert!(
            message.contains(&lock_dir.display().to_string()),
            "got: {message}"
        );
        assert!(message.contains("state_dir"), "got: {message}");
        fs::remove_file(state_dir).unwrap();
    }

    #[test]
    fn permits_different_datasets() {
        let dir = test_dir("parallel");
        let locks = RecvLocks::new(&dir);
        let _first = locks.acquire("tank/backup/home").unwrap();
        let _second = locks.acquire("tank/backup/root").unwrap();
        fs::remove_dir_all(dir).unwrap();
    }
}
