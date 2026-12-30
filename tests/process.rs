use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};

/// Kills the worker once it has created the marker file.
pub fn kill_after(worker: &mut Command, marker: &Path) -> Result<()> {
    let mut child = worker.stdout(Stdio::null()).spawn()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() {
        if let Some(status) = child.try_wait()? {
            bail!("worker exited before commit: {status}");
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            bail!("timed out waiting for commit");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill()?;
    child.wait()?;
    Ok(())
}
