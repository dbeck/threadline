use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use tempfile::tempdir;
use threadline_store::Store;

fn verify(root: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_threadline"))
        .arg("--store")
        .arg(root)
        .args(["store", "verify"])
        .output()
        .unwrap()
}

#[test]
fn reports_committed_blobs_while_the_writer_is_open() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let assert_count = |count| {
        let output = verify(dir.path());
        assert_eq!(output.status.code(), Some(0));
        assert_eq!(
            output.stdout,
            format!("Verified indexed blobs: {count}\n").as_bytes()
        );
        assert!(output.stderr.is_empty());
    };
    assert_count(0);
    store.put("text", b"hello").unwrap();
    assert_count(1);
}

#[test]
fn a_missing_store_stays_absent() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("missing");
    let output = verify(&root);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(&root.display().to_string()), "{stderr}");
    assert!(!root.exists());
}

#[test]
fn reports_a_missing_file_and_same_length_corruption() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let missing = store.put("text", b"missing").unwrap();
    let damaged = store.put("text", b"hello").unwrap();
    drop(store);
    let blob = |hash: &str| {
        dir.path()
            .join("blobs")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(hash)
    };
    fs::remove_file(blob(&missing)).unwrap();
    fs::write(blob(&damaged), b"HELLO").unwrap();

    let output = verify(dir.path());
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(stderr.lines().count(), 2);
    assert!(stderr.contains(&format!("read blob {missing}")));
    assert!(stderr.contains(&format!("hash mismatch for blob {damaged}")));
    assert!(!blob(&missing).exists());
    assert_eq!(fs::read(blob(&damaged)).unwrap(), b"HELLO");
}

#[test]
fn invalid_arguments_report_a_usage_error() {
    for args in [
        vec!["store", "verify"],
        vec!["--store", ".", "store", "unknown"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_threadline"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr).unwrap().contains("Usage:"));
    }
}
