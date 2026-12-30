use std::fs::{File, TryLockError};
use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, bail};

/// Exclusive write access to a store.
pub(crate) struct WriterLock(File);

impl Drop for WriterLock {
    /// A child process that is starting shares the open lock file until it
    /// runs its program, and closing the file here would leave it locked.
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub(crate) fn acquire(path: &Path) -> Result<WriterLock> {
    let mut file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("open writer lock {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => bail!("another writer holds {}", path.display()),
        Err(TryLockError::Error(err)) => return Err(err).context("acquire writer lock"),
    }
    file.set_len(0)?;
    writeln!(file, "{}", std::process::id())?;
    Ok(WriterLock(file))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_released_lock_is_free_while_a_child_shares_its_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("writer.lock");
        let lock = acquire(&path)?;
        let _shared = lock.0.try_clone()?;
        drop(lock);
        acquire(&path)?;
        Ok(())
    }
}
