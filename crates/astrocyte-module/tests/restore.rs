//! Run the stopped program with isolated data and no service connection.

mod common;

use common::{ckdev_binary, entries_under, output_within_guard};
use cortexkit_restore::answer::Answer;
use std::{fs, path::Path, process::Command};

fn check(root: &Path, args: &[&str], exit: i32, code: &str) {
    let mut command = Command::new(ckdev_binary());
    command
        .env_clear()
        .env("XDG_DATA_HOME", root)
        .env("XDG_CONFIG_HOME", root)
        .env("SUBC_CONNECTION_FILE", root.join("no-service"))
        .arg("restore")
        .args(args);
    let output = output_within_guard(&mut command, "ckdev-astrocyte restore");
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    if exit == 2 {
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("usage: restore"));
    } else {
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(output.stdout.iter().filter(|&&b| b == b'\n').count(), 1);
        let answer: Answer = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer.code, code);
    }
}

#[test]
fn stopped_here_does_not_start_the_tracker_or_fall_back_to_an_empty_home() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    check(root, &["--here", "--json"], 0, "nothing");
    check(root, &["--here", "--run", "rr_1234"], 1, "run_unknown");
    check(root, &["--here", "--replace"], 2, "");
    assert!(entries_under(root).is_empty());

    let folder = root.join("cortexkit").join("astrocyte");
    fs::create_dir_all(&folder).unwrap();
    let db = folder.join("store.db");
    fs::write(&db, b"damaged").unwrap();
    let before = entries_under(root);
    check(root, &["--here"], 1, "here_unreadable");
    check(root, &["--run", "rr_1234", "--here"], 1, "run_unknown");
    assert_eq!(fs::read(db).unwrap(), b"damaged");
    assert_eq!(entries_under(root), before);
}
