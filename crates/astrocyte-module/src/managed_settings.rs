//! Astrocyte's side of the daemon-owned settings gate.

use crate::{config, refresher, state::SharedState};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, sync::OnceLock};
use subc_client_rs::config::{
    ApplyKind, ConfigDeclareRequest, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest,
    FieldChange, Layer, LayerValue, RecordedValue,
};
use subc_config::{ReviewedTuple, Schema, ValidationContext};

const ENABLED: &str = "/harness_ingest/enabled";
const EXCLUDE: &str = "/harness_ingest/exclude";
const SPEND_LIMITS: &str = "/spend_limits";
// The fleet marks that share spend limits are live and require daemon 0.67.7
// or later on every computer.
const FLEET_MARKS: bool = true;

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
            document(FLEET_MARKS),
            home.join("cortexkit")
                .join("astrocyte.jsonc")
                .to_string_lossy(),
            vec![],
        )
    })
}

fn document(fleet_marks: bool) -> Value {
    let mut schema = json!({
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
                        "description": "Read usage from local AI apps to show spending from those apps in your spending history. Calls that CortexKit makes are always read, because spending limits need them.",
                        "default": true,
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"]
                    },
                    "exclude": {
                        "type": "array",
                        "title": "Skip usage sources",
                        "description": "Stop reading selected sources. Usage already recorded stays in your spending history. Calls of a skipped source no longer count toward spending limits.",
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
            },
            "spend_limits": {
                "type": "object",
                "title": "Spend limits",
                "description": "Limit paid usage per day or month.",
                "unevaluatedProperties": false,
                "properties": {
                    "overall": period_limits("Overall limits", true),
                    "alfonso_default": period_limits("Default Fonso limits", true),
                    "alfonso": scope_limits("Fonso overrides", false),
                    "project": scope_limits("Project limits", true),
                    "sign_in": scope_limits("Sign-in limits", true),
                    "media": media_rules(),
                    "time_zone": {
                        "type": "string",
                        "title": "Spend limit time zone",
                        "description": "Use this IANA time zone for daily and monthly resets. Leave it unset to use this computer's time zone.",
                        "x-ck-required": false,
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"]
                    },
                    "when_unreachable": {
                        "type": "string",
                        "title": "When this computer can't reach the others",
                        "description": "Keep checking spend with the last known totals, or refuse paid usage under a limit until this computer syncs.",
                        "enum": ["keep_going", "stop"],
                        "default": "keep_going",
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"],
                        "x-ck-bound": "raise_only",
                        "x-ck-ordering": ["keep_going", "stop"]
                    },
                    "at_limit": {
                        "type": "string",
                        "title": "At a spend limit",
                        "description": "Refuse paid usage or ask for approval when it would exceed a limit.",
                        "enum": ["refuse", "card"],
                        "default": "refuse",
                        "x-ck-apply": "live",
                        "x-ck-layers": ["user"],
                        "x-ck-bound": "raise_only",
                        "x-ck-ordering": ["refuse", "card"],
                        "x-ck-safety": {
                            "open": {"value": "refuse", "line": "Refuse spending above the limit."},
                            "balanced": {"value": "refuse", "line": "Refuse spending above the limit."},
                            "careful": {"value": "refuse", "line": "Refuse spending above the limit."},
                            "locked": {"value": "card", "line": "Ask for approval before spending above the limit."}
                        }
                    }
                }
            }
        }
    });
    if fleet_marks {
        let limits = &mut schema["properties"]["spend_limits"]["properties"];
        for unit in [
            "alfonso",
            "project",
            "sign_in",
            "media",
            "at_limit",
            "when_unreachable",
            "time_zone",
        ] {
            limits[unit]["x-ck-fleet"] = json!(true);
        }
        for unit in ["overall", "alfonso_default"] {
            for period in ["day_usd", "month_usd"] {
                limits[unit]["properties"][period]["x-ck-fleet"] = json!(true);
            }
        }
    }
    schema
}

fn media_rules() -> Value {
    let scope = |name: &str, value: Value| {
        json!({
            "type": "object", "additionalProperties": false,
            "required": [name], "properties": { (name): value }
        })
    };
    let allowance = |period: &str| {
        let mut properties = json!({
            "limit": {"type": "number", "minimum": 0, "maximum": config::MAX_LIMIT_USD},
            "period": {"const": period}
        });
        let mut required = vec!["limit", "period"];
        if period == "once" {
            properties["since_ms"] = json!({"type": "integer"});
            required.push("since_ms");
        }
        json!({
            "type": "object", "additionalProperties": false,
            "required": required, "properties": properties
        })
    };
    json!({
        "type": "array",
        "title": "Fonso media rules",
        "description": "Ask for approval or set an allowance for media a Fonso requests.",
        "x-ck-kind": "json",
        "x-ck-required": false,
        "x-ck-apply": "live",
        "x-ck-layers": ["user"],
        "items": {
            "type": "object", "additionalProperties": false,
            "required": ["id", "scope", "kind", "mode"],
            "properties": {
                "id": {"type": "string"},
                "scope": {"oneOf": [
                    scope("alfonso", json!({"type": "string"})),
                    scope("project", json!({"type": "string"})),
                    scope("workspace", json!({"type": "string"})),
                    scope("overall", json!({"const": true}))
                ]},
                "kind": {"enum": ["all", "image", "video", "speech", "transcription", "music"]},
                "mode": {"oneOf": [
                    {"const": "ask"}, allowance("day"), allowance("month"), allowance("once")
                ]}
            }
        }
    })
}

fn scope_limits(title: &str, absent_is_loosest: bool) -> Value {
    let mut schema = json!({
        "type": "object",
        "title": title,
        "unevaluatedProperties": false,
        "default": {},
        "patternProperties": {".*": period_limits("Limits by period", absent_is_loosest)}
    });
    if absent_is_loosest {
        schema["x-ck-absent"] = json!("loosest");
    }
    schema
}

fn period_limits(title: &str, absent_is_loosest: bool) -> Value {
    let dollars = |title: &str, description: &str| {
        json!({
            "type": "number",
            "title": title,
            "description": description,
            "minimum": 0,
            "maximum": config::MAX_LIMIT_USD,
            "x-ck-required": false,
            "x-ck-apply": "live",
            "x-ck-layers": ["user"],
            "x-ck-bound": "lower_only"
        })
    };
    let mut schema = json!({
        "type": "object",
        "title": title,
        "unevaluatedProperties": false,
        "properties": {
            "day_usd": dollars("Daily limit", "Maximum paid usage in a day, in US dollars."),
            "month_usd": dollars("Monthly limit", "Maximum paid usage in a month, in US dollars.")
        }
    });
    // An absent override inherits the default, which may be tighter than a new value.
    if absent_is_loosest {
        schema["x-ck-absent"] = json!("loosest");
    }
    schema
}

fn schema() -> &'static Schema {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    // With the fleet marks: a value for all computers is valid only at a marked
    // setting, and a review contains such values.
    SCHEMA.get_or_init(|| {
        Schema::new(document(FLEET_MARKS)).expect("Spending Tracker settings schema is valid")
    })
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

/// Why settings files are refused.
#[derive(Debug)]
pub enum SettingsRefusal {
    /// A file, or the settings that all files give together, cannot be decoded,
    /// or fields that exclude each other are set.
    Decode(config::ConfigError),
    /// The value at this path breaks the declared schema.
    Schema { path: String },
}

const SCHEMA_MISMATCH: &str = "settings do not match the Spending Tracker schema";

/// For the person who runs the check on their own file. It can repeat text from
/// that file, which a review reply must not.
impl std::fmt::Display for SettingsRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Decode(error) => write!(f, "could not be decoded: {error}"),
            Self::Schema { path } => write!(f, "was refused at {path}: {SCHEMA_MISMATCH}"),
        }
    }
}

impl From<SettingsRefusal> for ConfigReviewRefusal {
    fn from(refusal: SettingsRefusal) -> Self {
        let (paths, reason) = match refusal {
            SettingsRefusal::Decode(error) => {
                let paths = match error {
                    config::ConfigError::UnknownProducer(_) => vec![EXCLUDE.into()],
                    _ => vec![],
                };
                (paths, error.settings_reason())
            }
            SettingsRefusal::Schema { path } => (vec![path], SCHEMA_MISMATCH.into()),
        };
        Self::new("value_invalid", paths, vec![reason])
    }
}

/// Decode the original settings document: a JSON object in memory has already
/// discarded duplicates. The typed decode also checks fields together.
fn decode_layer(layer: Layer, bytes: &[u8]) -> Result<LayerValue, SettingsRefusal> {
    let (document, _) = config::decode_document(bytes).map_err(SettingsRefusal::Decode)?;
    Ok(LayerValue::new(layer, document))
}

/// Check every layer against the schema, and then the settings they give together.
fn check_layers(module_id: &str, layers: &[LayerValue]) -> Result<ReviewedTuple, SettingsRefusal> {
    let tuple = schema()
        .review_tuple(layers, &ValidationContext::new(module_id, None))
        .map_err(|error| SettingsRefusal::Schema { path: error.path })?;
    config::decode_view(tuple.effective.clone()).map_err(SettingsRefusal::Decode)?;
    Ok(tuple)
}

/// Whether a review would accept this file as the only settings of this
/// computer. Needs neither the daemon nor the store.
pub fn check_file(bytes: &[u8]) -> Result<(), SettingsRefusal> {
    let layer = decode_layer(Layer::User, bytes)?;
    check_layers(config::DEFAULT_MODULE_ID, &[layer]).map(drop)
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
        // The daemon sends the settings for all computers along with this
        // computer's own whenever such a value exists.
        let Some(layer @ (Layer::Fleet | Layer::User)) = snapshot.layer.known_layer() else {
            return Err(ConfigReviewRefusal::new(
                "layer_forbidden",
                vec![],
                vec![
                    "Spending Tracker only accepts settings for this computer or for all computers"
                        .into(),
                ],
            ));
        };
        layers.push(decode_layer(layer, &bytes)?);
    }
    let tuple = check_layers(module_id, &layers)?;

    let base = request.base.as_ref();
    let defaults = schema().defaults();
    let mut fields = Vec::new();
    for path in [ENABLED, EXCLUDE, SPEND_LIMITS] {
        let old = base.and_then(|view| view.effective.pointer(path));
        // Older approved views predate the optional limits.
        let old = if path == SPEND_LIMITS {
            old.or_else(|| defaults.pointer(path))
        } else {
            old
        };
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
    // The children of a group can come from different layers. The group takes
    // the strongest one, so a single own value makes it this computer's own,
    // even if the other children have defaults.
    let prefix = format!("{path}/");
    let child = |wanted: Layer| {
        sources
            .iter()
            .any(|(key, layer)| key.starts_with(&prefix) && *layer == wanted)
            .then_some(wanted)
    };
    child(Layer::User)
        .or_else(|| child(Layer::Fleet))
        .or_else(|| sources.get(path).copied())
        .or_else(|| {
            path.rsplit_once('/')
                .and_then(|(parent, _)| sources.get(parent).copied())
        })
        .unwrap_or(Layer::Default)
}

#[cfg(test)]
mod tests {
    mod vectors;
    use super::*;

    #[test]
    fn media_rules_settings_validate_shape_and_retain_the_committed_rules_on_refusal() {
        let state = crate::state::test_state();
        let valid = json!({"id":"first","scope":{"overall":true},"kind":"image",
            "mode":{"limit":1.129,"period":"once","since_ms":123}});
        let document = |rules| json!({"spend_limits":{"media":rules}});
        let accepted = document(vec![valid.clone()]);
        let ctx = ValidationContext::new(config::DEFAULT_MODULE_ID, None);
        schema()
            .review_tuple(&[LayerValue::new(Layer::User, accepted.clone())], &ctx)
            .unwrap();
        apply(&state, accepted).unwrap();
        let committed = state.desired_config();
        let config::MediaRuleMode::Limit(limit) = &committed.spend_limits.media[0].mode else {
            panic!("expected a media allowance");
        };
        assert_eq!(limit.amount().nanos(), 1_120_000_000);

        let mut bad_rules = vec![vec![valid.clone(), valid.clone()]];
        for (field, value) in [
            ("kind", json!("audio")),
            ("mode", json!("allow")),
            ("scope", json!({"overall":false})),
            ("scope", json!({"everyone":true})),
            ("scope", json!({"overall":true,"project":"other"})),
            ("scope", json!({"project":"other","extra":0})),
            ("mode", json!({"limit":1,"period":"once"})),
            ("mode", json!({"limit":1,"period":"day","since_ms":123})),
            ("mode", json!({"limit":1,"period":"month","since_ms":123})),
            ("mode", json!({"limit":1,"period":"week"})),
            ("mode", json!({"limit":1,"period":"day","extra":0})),
            ("mode", json!({"limit":-1,"period":"day"})),
            ("mode", json!({"limit":1_000_000.01,"period":"month"})),
            ("mode", json!({"limit":"1.00","period":"month"})),
            ("extra", json!(true)),
        ] {
            let mut rule = valid.clone();
            rule[field] = value;
            bad_rules.push(vec![rule]);
        }
        let mut same_id = valid.clone();
        same_id["kind"] = json!("video");
        bad_rules.push(vec![valid.clone(), same_id]);
        let mut same_target = valid.clone();
        same_target["id"] = json!("different");
        bad_rules.push(vec![valid, same_target]);
        for rules in bad_rules {
            let desired = document(rules);
            assert!(
                apply(&state, desired.clone()).is_err(),
                "accepted {desired}"
            );
            assert_eq!(state.desired_config(), committed);
        }
    }

    #[test]
    fn managed_config_spend_limits_schema_is_closed_and_checks_dollar_range() {
        let schema = schema();
        let ctx = ValidationContext::new(config::DEFAULT_MODULE_ID, None);
        let review = |limits| {
            schema.review_tuple(
                &[LayerValue::new(
                    Layer::User,
                    json!({"spend_limits": limits}),
                )],
                &ctx,
            )
        };
        review(json!({"overall": {"day_usd": 0.001, "month_usd": 1_000_000}})).unwrap();
        for mode in ["keep_going", "stop"] {
            let reviewed = review(json!({"when_unreachable": mode})).unwrap();
            assert_eq!(reviewed.effective["spend_limits"]["when_unreachable"], mode);
        }
        for value in [json!(-1), json!(1_000_000.01), json!(null)] {
            assert_eq!(
                review(json!({"overall": {"day_usd": value}}))
                    .unwrap_err()
                    .path,
                "/spend_limits/overall/day_usd",
            );
        }
        for (invalid, path) in [
            (json!({"unknown": {}}), "/spend_limits/unknown"),
            (
                json!({"when_unreachable": "ignore"}),
                "/spend_limits/when_unreachable",
            ),
            (
                json!({"project": {"p": {"week_usd": 1}}}),
                "/spend_limits/project/p/week_usd",
            ),
        ] {
            assert_eq!(review(invalid).unwrap_err().path, path);
        }

        let doc = document(false);
        let limits = &doc["properties"]["spend_limits"]["properties"];
        let day = &limits["overall"]["properties"]["day_usd"];
        assert_eq!(day["x-ck-apply"], "live");
        assert_eq!(day["x-ck-layers"], json!(["user"]));
        assert_eq!(day["x-ck-required"], false);
        assert_eq!(day["x-ck-bound"], "lower_only");
        assert!(day.get("multipleOf").is_none());
        assert_eq!(limits["project"]["x-ck-absent"], "loosest");
        assert_eq!(limits["sign_in"]["x-ck-absent"], "loosest");
        assert!(limits["alfonso"].get("x-ck-absent").is_none());
        let balanced = &limits["at_limit"]["x-ck-safety"]["balanced"]["value"];
        assert_eq!(&limits["at_limit"]["default"], balanced);
        let startup = config::default_desired().config.spend_limits;
        assert_eq!(&json!(startup.at_limit), balanced);
        for (level, expected) in [
            ("open", "refuse"),
            ("balanced", "refuse"),
            ("careful", "refuse"),
            ("locked", "card"),
        ] {
            assert_eq!(limits["at_limit"]["x-ck-safety"][level]["value"], expected);
        }
    }

    #[test]
    fn check_config_and_the_review_refuse_the_same_files_at_the_same_path() {
        use subc_client_rs::config::{ConfigLayer, ConfigLayerSnapshot};

        let overall = |amount: &str| {
            let path = "/spend_limits/overall/day_usd";
            let file = format!(r#"{{"spend_limits":{{"overall":{{"day_usd":{amount}}}}}}}"#);
            (file, path)
        };
        for (file, refused_at) in [
            (overall("0").0, None),
            (overall("1000000").0, None),
            (overall("-1").0, Some(overall("-1").1)),
            (overall("1000000.01").0, Some(overall("1000000.01").1)),
            (overall("null").0, Some(overall("null").1)),
            (
                r#"{"harness_ingest":{"exclude":["claude"]}}"#.into(),
                Some(EXCLUDE),
            ),
        ] {
            let request = ConfigReviewRequest::new(
                0,
                vec![ConfigLayerSnapshot::file(
                    config::DEFAULT_MODULE_ID,
                    ConfigLayer::User,
                    "never-read-this-file.jsonc",
                    Some(file.clone().into_bytes()),
                )],
                None,
            );
            let reply = review(config::DEFAULT_MODULE_ID, request);
            let paths: Vec<_> = reply.refusals.iter().flat_map(|r| &r.paths).collect();
            assert_eq!(paths, Vec::from_iter(refused_at), "{file}");
            let checked = check_file(file.as_bytes()).map_err(ConfigReviewRefusal::from);
            assert_eq!(checked.err().as_slice(), reply.refusals, "{file}");
        }
    }

    #[test]
    fn managed_config_spend_limits_use_the_pinned_tightening_classifier() {
        let schema = schema();
        let ctx = ValidationContext::new(config::DEFAULT_MODULE_ID, None);
        let effective = |limits| {
            schema
                .review_tuple(
                    &[LayerValue::new(
                        Layer::User,
                        json!({"spend_limits": limits}),
                    )],
                    &ctx,
                )
                .unwrap()
                .effective
        };
        let absent = effective(json!({}));
        for scope in [
            "overall",
            "alfonso_default",
            "alfonso",
            "project",
            "sign_in",
        ] {
            for period in ["day_usd", "month_usd"] {
                let with_limit = |dollars| {
                    let periods = json!({(period): dollars});
                    let scope_value = if ["overall", "alfonso_default"].contains(&scope) {
                        periods
                    } else {
                        json!({"test-id": periods})
                    };
                    effective(json!({(scope): scope_value}))
                };
                let ten = with_limit(10);
                let nine = with_limit(9);
                assert!(
                    schema.permits_tightening(&ten, &nine),
                    "lower {scope}/{period}"
                );
                assert!(
                    !schema.permits_tightening(&nine, &ten),
                    "raise {scope}/{period}"
                );
                assert!(
                    !schema.permits_tightening(&ten, &absent),
                    "remove {scope}/{period}"
                );
                assert_eq!(
                    schema.permits_tightening(&absent, &ten),
                    scope != "alfonso",
                    "add {scope}/{period}"
                );
            }
        }
        for scope in ["alfonso", "project", "sign_in"] {
            let day = effective(json!({(scope): {"test-id": {"day_usd": 10}}}));
            let both = effective(json!({(scope): {"test-id": {"day_usd": 10, "month_usd": 100}}}));
            assert_eq!(
                schema.permits_tightening(&day, &both),
                scope != "alfonso",
                "add period to {scope}"
            );
            assert!(
                !schema.permits_tightening(&both, &day),
                "remove period from {scope}"
            );
        }
    }

    #[test]
    fn managed_config_fleet_declaration_accepts_user_documents() {
        let home = tempfile::tempdir().unwrap();
        let declaration = declaration_under(home.path()).unwrap();
        let schema = Schema::new(declaration.schema).expect("daemon accepts the live declaration");
        let day = &schema.normalized()["properties"]["spend_limits"]["properties"]["overall"]
            ["properties"]["day_usd"];
        assert_eq!(day["x-ck-fleet"], true, "daily limit must be fleet-marked");
        assert_eq!(day["x-ck-bound"], "lower_only");

        let context = ValidationContext::new(config::DEFAULT_MODULE_ID, None);
        for (name, document) in [
            ("empty settings", json!({})),
            (
                "overall daily limit only",
                json!({"spend_limits": {"overall": {"day_usd": 10}}}),
            ),
            (
                "empty Fonso overrides",
                json!({"spend_limits": {"alfonso": {}}}),
            ),
        ] {
            schema
                .validate_layer(Layer::User, &document, &context)
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        }
    }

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
