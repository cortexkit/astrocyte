//! Astrocyte's side of the daemon-owned settings gate.

use crate::{config, refresher, state::SharedState};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, sync::OnceLock};
use subc_client_rs::config::{
    ApplyKind, ConfigDeclareRequest, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest,
    FieldChange, Layer, LayerValue, RecordedValue, Schema, ValidationContext,
};

const ENABLED: &str = "/harness_ingest/enabled";
const EXCLUDE: &str = "/harness_ingest/exclude";

pub fn declaration() -> Option<ConfigDeclareRequest> {
    let home = cortexkit_store_types::resolve_config_home();
    declaration_under(Path::new(&home)).or_else(|| {
        tracing::warn!(target: "config", "cannot declare settings without an absolute config home");
        None
    })
}

fn declaration_under(home: &Path) -> Option<ConfigDeclareRequest> {
    home.is_absolute().then(|| {
        ConfigDeclareRequest::new(
            document(),
            home.join("cortexkit")
                .join("astrocyte.jsonc")
                .to_string_lossy(),
            vec![],
        )
    })
}

fn document() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "title": "Spending Tracker",
        "unevaluatedProperties": false,
        "properties": {
            "harness_ingest": {
                "type": "object",
                "title": "Local app usage",
                "description": "Choose which local AI apps contribute to your spending history.",
                "unevaluatedProperties": false,
                "properties": {
                    "enabled": {
                        "type": "boolean",
                        "title": "Read local app usage",
                        "description": "Read usage from local AI apps to show spending from those apps in your spending history.",
                        "default": true,
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"]
                    },
                    "exclude": {
                        "type": "array",
                        "title": "Skip usage sources",
                        "description": "Stop reading selected sources and remove their health rows. Usage already recorded stays in your spending history.",
                        "default": [],
                        "uniqueItems": true,
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"],
                        "items": {
                            "type": "string",
                            "title": "Usage source",
                            "description": "A local AI usage source to skip.",
                            "enum": config::INGEST_SOURCES,
                            "x-ck-required": false,
                            "x-ck-apply": "live",
                            "x-ck-layers": ["user"]
                        }
                    }
                }
            }
        }
    })
}

fn schema() -> &'static Schema {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    SCHEMA
        .get_or_init(|| Schema::new(document()).expect("Spending Tracker settings schema is valid"))
}

pub fn apply(state: &SharedState, effective: Value) -> Result<(), Vec<String>> {
    let refuse = |reason: String| {
        refresher::log_config_retained(&reason);
        record_apply_failure(state, reason.clone());
        vec![reason]
    };
    let desired =
        config::decode_view(effective).map_err(|error| refuse(error.settings_reason()))?;
    refresher::commit_desired(state, desired).map_err(|error| {
        tracing::error!(target: "config", %error, "could not commit settings");
        refuse("settings could not be committed to the ledger".into())
    })
}

pub fn record_apply_failure(state: &SharedState, reason: String) {
    state.mark_config_degraded(reason);
}

pub fn review(module_id: &str, request: ConfigReviewRequest) -> ConfigReviewReply {
    match review_fields(module_id, request) {
        Ok(fields) => ConfigReviewReply::new(fields, vec![]),
        Err(refusal) => ConfigReviewReply::new(vec![], vec![refusal]),
    }
}

fn decode_refusal(error: &config::ConfigError) -> ConfigReviewRefusal {
    let paths = match error {
        config::ConfigError::UnknownProducer(_) => vec![EXCLUDE.into()],
        config::ConfigError::ContradictoryIngest => vec![ENABLED.into(), EXCLUDE.into()],
        _ => vec![],
    };
    ConfigReviewRefusal::new("value_invalid", paths, vec![error.settings_reason()])
}

fn review_fields(
    module_id: &str,
    request: ConfigReviewRequest,
) -> Result<Vec<FieldChange>, ConfigReviewRefusal> {
    let mut layers = Vec::new();
    for snapshot in request.layers {
        let Some(bytes) = snapshot.bytes else {
            continue;
        };
        if snapshot.layer.known_layer() != Some(Layer::User) {
            return Err(ConfigReviewRefusal::new(
                "layer_forbidden",
                vec![],
                vec!["Spending Tracker only accepts settings in the user layer".into()],
            ));
        }
        // Check the original settings document: a JSON object in memory has
        // already discarded duplicates. The typed decode also checks fields together.
        let (document, _) =
            config::decode_document(&bytes).map_err(|error| decode_refusal(&error))?;
        layers.push(LayerValue::new(Layer::User, document));
    }
    let tuple = schema()
        .review_tuple(&layers, &ValidationContext::new(module_id, None))
        .map_err(|error| {
            ConfigReviewRefusal::new(
                "value_invalid",
                vec![error.path],
                vec!["settings do not match the Spending Tracker schema".into()],
            )
        })?;
    config::decode_view(tuple.effective.clone()).map_err(|error| decode_refusal(&error))?;

    let base = request.base.as_ref();
    let mut fields = Vec::new();
    for path in [ENABLED, EXCLUDE] {
        let old = base.and_then(|view| view.effective.pointer(path));
        let new = tuple.effective.pointer(path);
        let old_source = base.map_or(Layer::Default, |view| source(&view.sources, path));
        let new_source = source(&tuple.sources, path);
        if old != new || old_source != new_source {
            let mut field = FieldChange::new(
                module_id,
                path,
                RecordedValue::new(old.cloned().unwrap_or(Value::Null)),
                RecordedValue::new(new.cloned().unwrap_or(Value::Null)),
                ApplyKind::Live,
            );
            field.old_source = old_source;
            field.new_source = new_source;
            fields.push(field);
        }
    }
    Ok(fields)
}

fn source(sources: &BTreeMap<String, Layer>, path: &str) -> Layer {
    // Review reports a replacement array as one field even if the source map
    // attributes each item, then falls back to the nearest attributed parent.
    let prefix = format!("{path}/");
    sources
        .iter()
        .find_map(|(key, layer)| key.starts_with(&prefix).then_some(*layer))
        .or_else(|| sources.get(path).copied())
        .or_else(|| sources.get("/harness_ingest").copied())
        .unwrap_or(Layer::Default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_config_declaration_passes_the_schema_check_and_accepts_the_production_file() {
        let home = tempfile::tempdir().unwrap();
        let declaration = declaration_under(home.path()).unwrap();
        assert_eq!(
            Path::new(&declaration.user_file),
            home.path().join("cortexkit").join("astrocyte.jsonc")
        );
        assert!(declaration.project_dirs.is_empty());
        assert_eq!(declaration.schema["title"], "Spending Tracker");
        let schema = Schema::new(declaration.schema).unwrap();
        let bytes = include_bytes!("../../../docs/prod-config/astrocyte-v2.jsonc");
        let (document, desired) = config::decode_document(bytes).unwrap();
        assert_eq!(desired.config.poll_interval_secs, 30);
        let tuple = schema
            .review_tuple(
                &[LayerValue::new(Layer::User, document)],
                &ValidationContext::new(config::DEFAULT_MODULE_ID, None),
            )
            .unwrap();
        assert_eq!(config::decode_view(tuple.effective).unwrap(), desired);
        assert!(declaration_under(Path::new(".config")).is_none());
    }
}
