use std::fmt::Write as _;
use std::path::{Path, PathBuf};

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

fn restore_ingest_wording(value: &mut Value) {
    let ingest = &mut value["properties"]["harness_ingest"]["properties"];
    ingest["enabled"]["description"] = json!(
        "Read usage from local AI apps to show spending from those apps in your spending history."
    );
    ingest["exclude"]["description"] = json!(
        "Stop reading selected sources and remove their health rows. Usage already recorded stays in your spending history."
    );
}

fn restore_partner_wording(value: &mut Value) {
    let limits = &mut value["properties"]["spend_limits"]["properties"];
    limits["alfonso"]["title"] = json!("Alfonso overrides");
    limits["alfonso_default"]["title"] = json!("Default Alfonso limits");
    limits["media"]["title"] = json!("Alfonso media rules");
    limits["media"]["description"] =
        json!("Ask for approval or set an allowance for media an Alfonso requests.");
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
    let mut marked = declaration.schema;
    assert!(marked["properties"].get("charge_basis").is_none());
    let mut v6 = marked.clone();
    restore_ingest_wording(&mut v6);
    let mut v5 = v6.clone();
    // Older samples still declared the retired setting. Take that property
    // from the published schema instead of keeping a second builder for it.
    let published_v5: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/settings-declaration-v5/schema.json"
    ))
    .unwrap();
    v5["properties"]["charge_basis"] = published_v5["properties"]["charge_basis"].clone();
    let mut previous = v5.clone();
    restore_partner_wording(&mut previous);
    let mut old = previous.clone();
    let limits = &mut old["properties"]["spend_limits"]["properties"];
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

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
    check_vectors(&root.join("settings-declaration-v4"), None, &mut previous);
    check_vectors(&root.join("settings-declaration-v5"), None, &mut v5);
    check_vectors(&root.join("settings-declaration-v6"), None, &mut v6);
    let export = std::env::var_os("ASTROCYTE_WRITE_SETTINGS_VECTORS").map(PathBuf::from);
    check_vectors(
        &root.join("settings-declaration-v7"),
        export.as_deref(),
        &mut marked,
    );
}

fn check_vectors(dir: &Path, export: Option<&Path>, schema: &mut Value) {
    schema.sort_all_objects();
    let mut schema = serde_json::to_vec_pretty(schema).unwrap();
    schema.push(b'\n');

    let mut hashes = String::new();
    for (name, bytes) in [
        ("README.md", std::fs::read(dir.join("README.md")).unwrap()),
        ("SOURCE.md", std::fs::read(dir.join("SOURCE.md")).unwrap()),
        ("schema.json", schema.clone()),
    ] {
        writeln!(hashes, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    if let Some(output) = export {
        std::fs::create_dir_all(output).unwrap();
    }
    for (name, bytes) in [("schema.json", schema), ("SHA256SUMS", hashes.into_bytes())] {
        if let Some(output) = export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    }
}
