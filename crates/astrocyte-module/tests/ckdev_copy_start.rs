//! Two test programs (or, before `ckdev_binary` cached the copy per process,
//! two tests of one program) can make the `ckdev-astrocyte` copy at the same
//! time. Each must then start the copy. While one thread writes
//! its copy, a child that the other thread starts keeps that copy open for
//! writing until it runs its own program. In that interval Linux refuses a
//! start of the copy with `ETXTBSY`, and `output_within` starts it again.
#![cfg(target_os = "linux")]

// This test uses only part of the shared helpers.
#[allow(dead_code)]
mod common;

use common::{output_within_guard, publish_ckdev_binary};
use std::process::Command;
use std::sync::Barrier;
use std::thread;

/// Small for the usual test run. Without the retry in `output_within`, 200
/// rounds gave `ETXTBSY` in 3 of 400 starts on a busy Linux runner.
const ROUNDS: usize = 20;

#[test]
fn two_threads_that_make_the_copy_both_start_it() {
    let directory = publish_ckdev_binary().parent().unwrap().to_path_buf();
    for round in 1..=ROUNDS {
        std::fs::remove_dir_all(&directory).unwrap();
        let ready = Barrier::new(2);
        thread::scope(|scope| {
            let copy_and_start = || {
                ready.wait();
                output_within_guard(
                    Command::new(publish_ckdev_binary()).arg("--version"),
                    &format!("ckdev-astrocyte --version in round {round}"),
                )
            };
            let first = scope.spawn(copy_and_start);
            let second = scope.spawn(copy_and_start);
            for output in [first.join().unwrap(), second.join().unwrap()] {
                assert!(output.status.success(), "round {round}: {output:?}");
            }
        });
    }
}
