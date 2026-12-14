use std::fmt::Write as _;
use std::path::PathBuf;

use sha2::{Digest, Sha256};

#[test]
fn settings_declaration_vectors_match_served_schema() {
    let home = tempfile::tempdir().unwrap();
    let declaration = super::super::declaration_under(home.path()).unwrap();
    let unreachable =
        &declaration.schema["properties"]["spend_limits"]["properties"]["when_unreachable"];
    assert_eq!(unreachable["x-ck-bound"], "raise_only");
    assert_eq!(
        unreachable["x-ck-ordering"],
        serde_json::json!(["keep_going", "stop"])
    );
    let charge_basis = &declaration.schema["properties"]["charge_basis"];
    assert_eq!(charge_basis["x-ck-level"], "advanced");
    assert_eq!(charge_basis["x-ck-layers"], serde_json::json!(["user"]));
    assert_eq!(charge_basis["x-ck-apply"], "live");
    assert!(charge_basis.get("default").is_none());
    let mut schema = serde_json::to_vec_pretty(&declaration.schema).unwrap();
    schema.push(b'\n');

    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/settings-declaration-v3");
    let mut hashes = String::new();
    for (name, bytes) in [
        ("README.md", std::fs::read(dir.join("README.md")).unwrap()),
        ("SOURCE.md", std::fs::read(dir.join("SOURCE.md")).unwrap()),
        ("schema.json", schema.clone()),
    ] {
        writeln!(hashes, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    let export = std::env::var_os("ASTROCYTE_WRITE_SETTINGS_VECTORS").map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    for (name, bytes) in [("schema.json", schema), ("SHA256SUMS", hashes.into_bytes())] {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    }
}
