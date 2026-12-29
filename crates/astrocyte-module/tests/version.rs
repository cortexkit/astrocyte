//! `ck-astrocyte --version` is what SubC's placement script runs to warm a
//! freshly placed binary: unsupervised, with no `--subc`, no launch nonce and
//! no module id. It must answer and exit without starting any part of the
//! module, so the test drives the real binary in exactly that environment.

mod common;

use common::{ckdev_binary, entries_under, output_within_guard};
use std::process::Command;

#[cfg(target_os = "macos")]
#[test]
fn copy_root_follows_tmpdir_except_under_var_folders() {
    use common::macos_copy_root;
    use std::path::PathBuf;

    let worker = tempfile::tempdir_in("/tmp").unwrap();
    let real = std::fs::canonicalize(worker.path()).unwrap();
    assert_eq!(
        std::fs::canonicalize(macos_copy_root(Some(worker.path().into()))).unwrap(),
        real
    );
    assert_eq!(macos_copy_root(None), PathBuf::from("/tmp"));
    assert_eq!(
        macos_copy_root(Some("relative/dir".into())),
        PathBuf::from("/tmp")
    );
    assert_eq!(
        macos_copy_root(Some("/var/folders".into())),
        PathBuf::from("/tmp")
    );
}

#[test]
fn version_prints_one_line_and_starts_nothing() {
    let home = std::env::temp_dir().join(format!("astrocyte-version-{}", std::process::id()));
    std::fs::create_dir_all(&home).unwrap();
    let binary = ckdev_binary();
    let output = output_within_guard(
        Command::new(&binary)
            .arg("--version")
            .env_remove("SUBC_MODULE_ID")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env("HOME", &home)
            .env("XDG_DATA_HOME", home.join("data"))
            .env("XDG_CONFIG_HOME", home.join("config")),
        "ckdev-astrocyte --version",
    );
    // Logging, config hydration or the store would each create files under
    // the data or config home; a version answer creates none.
    let written = entries_under(&home);
    std::fs::remove_dir_all(&home).unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "exit {:?}\n{stdout}\n{stderr}",
        output.status
    );
    assert!(stderr.is_empty(), "--version wrote to stderr: {stderr}");
    assert!(written.is_empty(), "--version wrote files: {written:?}");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "--version must print one line: {stdout:?}");
    let fields = lines[0].strip_prefix("ck-astrocyte ").unwrap();
    let (version, provenance) = fields.split_once(" (commit ").unwrap();
    assert_eq!(version, env!("CARGO_PKG_VERSION"));
    let provenance = provenance.strip_suffix(')').unwrap();
    let (sha, suffix) = provenance.split_once(", ").unwrap_or((provenance, ""));
    let build_sha = env!("CK_ASTROCYTE_BUILD_GIT_SHA");
    assert_eq!(
        sha,
        if build_sha.is_empty() {
            "unknown"
        } else {
            build_sha
        }
    );
    assert_eq!(
        suffix,
        match (build_sha, env!("CK_ASTROCYTE_BUILD_TREE_STATE")) {
            ("", _) | (_, "clean") => "",
            (_, "dirty") => "built from a dirty tree",
            _ => "tree state unknown",
        }
    );
}

/// SubC's placement check runs `--manifest` with no supervisor and reads
/// `provenance.build_git_sha` to prove which commit the binary was built
/// from. The answer is the HELLO manifest as JSON, and it starts nothing.
#[test]
fn manifest_prints_the_hello_manifest_and_starts_nothing() {
    let home = std::env::temp_dir().join(format!("astrocyte-manifest-{}", std::process::id()));
    std::fs::create_dir_all(&home).unwrap();
    let output = output_within_guard(
        Command::new(ckdev_binary())
            .arg("--manifest")
            .env_remove("SUBC_MODULE_ID")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env("HOME", &home)
            .env("XDG_DATA_HOME", home.join("data"))
            .env("XDG_CONFIG_HOME", home.join("config")),
        "ckdev-astrocyte --manifest",
    );
    let written = entries_under(&home);
    std::fs::remove_dir_all(&home).unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "exit {:?}\n{stdout}\n{stderr}",
        output.status
    );
    assert!(stderr.is_empty(), "--manifest wrote to stderr: {stderr}");
    assert!(written.is_empty(), "--manifest wrote files: {written:?}");
    let manifest: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(manifest["module_id"], "astrocyte");
    assert_eq!(manifest["display_name"], "Spending Tracker");
    assert_eq!(manifest["module_name"], "Astrocyte");
    assert_eq!(manifest["hosts_third_party_code"], false);
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("doctor/v1")));
    assert_eq!(
        manifest["operation_requires"]["spend.first_recorded"],
        serde_json::json!(["spend.report"])
    );
    assert!(!manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("spend-overview/v1")));
    assert_eq!(
        manifest["operation_requires"]["spend.overview"],
        serde_json::json!(["spend.report"])
    );
    subc_protocol::manifest::validate_hello_provider_declarations(
        &serde_json::json!({"manifest":&manifest}),
    )
    .unwrap();
    // Pinned here is who may call what. The words that the pages show for each
    // operation may change freely; a test beside the manifest checks them.
    let mut declarations = manifest["provider_declarations"].clone();
    for operation in declarations["callosum"]["phone_operations"]
        .as_array_mut()
        .unwrap()
    {
        operation
            .as_object_mut()
            .unwrap()
            .retain(|member, _| member != "title" && member != "description");
    }
    assert_eq!(
        declarations,
        serde_json::json!({
            "claustrum": {
                "v": 1,
                "grants": [
                    {"category": "llm-provider", "operation": "list"},
                    {"category": "web-search", "operation": "list"},
                    {"category": "media-provider", "operation": "list"},
                    {"category": "embedding-provider", "operation": "list"}
                ]
            },
            "callosum": {
            "version": 1,
            "phone_operations": [
                {"surface": "management", "name": "usage.cache.sessions", "audience": ["app"]},
                {"surface": "management", "name": "usage.cache.steps", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.steps.read", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.steps.summary", "audience": ["app"]},
                {"surface": "management", "name": "usage.steps.hosts", "audience": ["app"]},
                {"surface": "management", "name": "usage.steps.context", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.steps.subscribe", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.speed.read", "audience": ["app"]},
                {"surface": "management", "name": "spend.limits.status", "audience": ["app", "phone"]},
                {"surface": "management", "name": "allowance.left", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.limits.media_check", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.limits.events", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.limits.subscribe", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.report", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.first_recorded", "audience": ["app"]},
                {"surface": "management", "name": "spend.overview", "audience": ["app"]},
                {"surface": "management", "name": "spend.quota.history", "audience": ["app", "phone"]},
                {"surface": "management", "name": "spend.multiplier.report", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.runs.list", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.runs.rows", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.runs.detail", "audience": ["app", "phone"]},
                {"surface": "management", "name": "usage.runs.subscribe", "audience": ["app", "phone"]}
            ]
        }})
    );
    assert_eq!(
        manifest["operation_requires"]["usage.steps.summary"],
        serde_json::json!(["usage.steps.read"])
    );
    assert_eq!(
        manifest["operation_requires"]["usage.steps.hosts"],
        serde_json::json!(["usage.steps.read", "usage.cache.steps"])
    );
    assert_eq!(
        manifest["operation_requires"]["usage.steps.context"],
        serde_json::json!(["usage.steps.read", "usage.cache.steps"])
    );
    for operation in manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap()
    {
        let name = operation["name"].as_str().unwrap();
        assert!(
            astrocyte_module::ops::PUBLIC_OPERATION_NAMES.contains(&name),
            "declared device operation {name} is not served"
        );
    }
    let build_sha = env!("CK_ASTROCYTE_BUILD_GIT_SHA");
    if env!("CK_ASTROCYTE_BUILD_TREE_STATE") == "clean" && !build_sha.is_empty() {
        assert_eq!(manifest["provenance"]["build_git_sha"], build_sha);
    } else {
        assert!(manifest["provenance"]["build_git_sha"].is_null());
    }
}

/// A person can close the reader early, as in `ck-astrocyte --version | true`. That
/// ends the output, not the command. A program that reads the manifest must learn
/// that it didn't get all of it.
#[test]
fn a_reader_that_is_gone_fails_the_manifest_but_not_the_version() {
    for (argument, answers) in [
        ("--version", true),
        ("--manifest", false),
        ("--causes", false),
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let output = Command::new(ckdev_binary())
            .arg(argument)
            .stdout(writer)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.success(), answers, "{argument}: {stderr}");
        assert!(!stderr.contains("panicked"), "{argument}: {stderr}");
    }
}
