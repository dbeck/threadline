use std::fmt::Write as _;
use std::fs;
use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

pub(crate) fn hash(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub(crate) fn hex(digest: &[u8]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in digest {
        write!(hex, "{byte:02x}").expect("writing to a String is infallible");
    }
    hex
}

pub(crate) fn validate_hash(hash: &str) -> Result<()> {
    ensure!(
        hash.len() == 64
            && hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "expected a lowercase SHA-256 digest"
    );
    Ok(())
}

pub(crate) fn relative_path(hash: &str) -> Result<String> {
    validate_hash(hash)?;
    Ok(format!("{}/{}/{}", &hash[..2], &hash[2..4], hash))
}

pub(crate) fn read(path: &Path, expected_hash: &str, expected_size: i64) -> Result<Vec<u8>> {
    let bytes = fs::read(path).with_context(|| format!("read blob {expected_hash}"))?;
    ensure!(
        i64::try_from(bytes.len())? == expected_size,
        "size mismatch for blob {expected_hash}"
    );
    ensure!(
        hash(&bytes) == expected_hash,
        "hash mismatch for blob {expected_hash}"
    );
    Ok(bytes)
}

pub(crate) fn publish(target: &Path, tmp: &Path, bytes: &[u8]) -> Result<()> {
    let parent = target
        .parent()
        .context("blob path has no parent directory")?;
    fs::create_dir_all(parent)?;
    let mut file = NamedTempFile::new_in(tmp)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(target)
        .with_context(|| format!("publish blob {}", target.display()))?;
    Ok(())
}

/// Makes a published file durable, including the directories that lead to it.
pub(crate) fn sync(path: &Path, root: &Path) -> Result<()> {
    // A published orphan may have survived a process crash before its directory was synced.
    for item in path.ancestors().take_while(|p| *p != root) {
        fs::File::open(item)?.sync_all()?;
    }
    Ok(())
}
