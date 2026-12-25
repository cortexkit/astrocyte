//! A program without its name and icon builds and runs as before, so nobody would
//! notice if the build script stopped adding them.
#![cfg(windows)]

use cortexkit_windows_program_info::{check_program, module_name, Program};

#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    check_program(
        env!("CARGO_BIN_EXE_ck-astrocyte").as_ref(),
        &Program {
            file: "ck-astrocyte",
            description: module_name("astrocyte"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
