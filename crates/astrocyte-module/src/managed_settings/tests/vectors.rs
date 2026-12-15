use std::fmt::Write as _;
use std::path::PathBuf;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn restore_local_wording(value: &mut Value) {
    match value {
        Value::Object(object) => object.values_mut().for_each(restore_local_wording),
        Value::String(text) => {
            let old = match text.as_str() {
                "Limit paid usage per day or month." => "Limit paid usage per local day or month.",
                "Maximum paid usage in a day, in US dollars." => {
                    "Maximum paid usage in a local day, in US dollars."
                }
                "Maximum paid usage in a month, in US dollars." => {
                    "Maximum paid usage in a local month, in US dollars."
                }
                _ => return,
            };
            *text = old.into();
        }
        _ => {}
    }
}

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
    let mut marked = super::super::document(true);
    let mut unmarked = marked.clone();
    let limits = &mut unmarked["properties"]["spend_limits"]["properties"];
    for path in [
        "/overall/properties/day_usd",
        "/overall/properties/month_usd",
        "/alfonso_default/properties/day_usd",
        "/alfonso_default/properties/month_usd",
        "/alfonso",
        "/project",
        "/sign_in",
        "/media",
        "/at_limit",
        "/when_unreachable",
        "/time_zone",
    ] {
        let unit = limits.pointer_mut(path).unwrap().as_object_mut().unwrap();
        assert_eq!(unit.remove("x-ck-fleet"), Some(json!(true)), "{path}");
    }
    let time_zone = &limits["time_zone"];
    assert_eq!(time_zone["type"], "string");
    assert_eq!(time_zone["x-ck-required"], false);
    assert_eq!(time_zone["x-ck-apply"], "live");
    assert_eq!(time_zone["x-ck-layers"], json!(["user"]));
    assert!(time_zone.get("default").is_none());
    let expected_live = if super::super::FLEET_MARKS {
        &marked
    } else {
        &unmarked
    };
    assert_eq!(expected_live, &declaration.schema);

    let mut old = unmarked;
    old["properties"]["spend_limits"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove("time_zone");
    restore_local_wording(&mut old);
    let mut old_bytes = serde_json::to_vec_pretty(&old).unwrap();
    old_bytes.push(b'\n');
    assert_eq!(
        &old_bytes,
        include_bytes!("../../../test-vectors/settings-declaration-v3/schema.json")
    );

    marked.sort_all_objects();
    let mut schema = serde_json::to_vec_pretty(&marked).unwrap();
    schema.push(b'\n');

    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/settings-declaration-v4");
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
