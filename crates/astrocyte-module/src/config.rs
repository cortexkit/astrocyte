//! Desired-configuration decoding for metering.

use astrocyte_core::canon::jcs_serialize;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod spend_limits;
pub(crate) use spend_limits::ComparedLimits;
pub(crate) use spend_limits::MAX_LIMIT_USD;
pub use spend_limits::{AtLimit, LimitAmount, PeriodLimits, SpendLimits, WhenUnreachable};
pub use spend_limits::{MediaAllowance, MediaRule, MediaRuleKind, MediaRuleMode, MediaRuleScope};

pub use astrocyte_core::store::MODULE_ID as DEFAULT_MODULE_ID;

pub(crate) const PRODUCTION_POLL_INTERVAL_SECS: u64 = 30;
pub(crate) const MAX_POLL_INTERVAL_SECS: u64 = 2_305_843_009_213_693;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AstrocyteConfig {
    pub poll_interval_secs: u64,
    pub harness_ingest: HarnessIngest,
    #[serde(default, skip_serializing_if = "SpendLimits::is_default")]
    pub spend_limits: SpendLimits,
}

// Settings layers can omit members with defaults. Stored generations use the
// separate, complete types above and below, including the internal cadence.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    harness_ingest: IngestSettings,
    spend_limits: SpendLimits,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct IngestSettings {
    enabled: bool,
    exclude: Vec<String>,
}

impl Default for IngestSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            exclude: Vec::new(),
        }
    }
}

impl Settings {
    fn into_desired(self) -> Result<DesiredContent, ConfigError> {
        canonicalize(AstrocyteConfig {
            poll_interval_secs: PRODUCTION_POLL_INTERVAL_SECS,
            harness_ingest: HarnessIngest {
                enabled: self.harness_ingest.enabled,
                exclude: self.harness_ingest.exclude,
            },
            spend_limits: self.spend_limits,
        })
    }
}

/// Every producer `harness_ingest.exclude` may name, by its `source_runtime`
/// key: the local harness readers, BROCA's store and the media feed. A producer added
/// later joins this list and is ingested unless the operator excludes it.
pub(crate) const INGEST_SOURCES: [&str; 14] = [
    "claude-code",
    "claude-code-thalamus",
    "pi-thalamus",
    "codex",
    "opencode",
    "opencode-thalamus",
    "thalamus-payer",
    "pi",
    "gemini",
    "goose",
    "omp",
    "kimi",
    "broca",
    "colliculus",
];

/// The histories that AI apps keep themselves, also when CortexKit isn't used.
const APP_SOURCES: [&str; 8] = [
    "claude-code",
    "codex",
    "opencode",
    "pi",
    "gemini",
    "goose",
    "omp",
    "kimi",
];

/// Which producers the refresher drains. `enabled: false` turns the apps' own
/// histories off. CortexKit's calls are still read then, because spending limits
/// count nothing without them. Otherwise each producer named in `exclude` is
/// skipped. A skipped producer is not read at all, and its runtime row is removed
/// so it never reads as stale.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessIngest {
    pub enabled: bool,
    pub exclude: Vec<String>,
}

impl HarnessIngest {
    /// Every producer on. A stored generation that predates the
    /// `harness_ingest` column also hydrates as this, because it ingested
    /// every producer.
    pub fn all_on() -> Self {
        Self {
            enabled: true,
            exclude: Vec::new(),
        }
    }

    /// Whether the producer with this source key is drained.
    pub fn ingests(&self, source_key: &str) -> bool {
        (self.enabled || !APP_SOURCES.contains(&source_key))
            && !self.exclude.iter().any(|excluded| excluded == source_key)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let mut seen = std::collections::BTreeSet::new();
        for key in &self.exclude {
            if !INGEST_SOURCES.contains(&key.as_str()) {
                return Err(ConfigError::UnknownProducer(key.clone()));
            }
            if !seen.insert(key.as_str()) {
                return Err(ConfigError::Validation(format!(
                    "harness_ingest.exclude names producer '{key}' more than once"
                )));
            }
        }
        Ok(())
    }
}

impl AstrocyteConfig {
    /// Validation bounds the seconds value so both conversion to milliseconds
    /// and four consecutive poll intervals fit in a signed database integer.
    pub(crate) fn poll_interval_ms(&self) -> i64 {
        i64::try_from(self.poll_interval_secs)
            .expect("validated poll interval fits i64")
            .checked_mul(1_000)
            .expect("validated poll interval converts to milliseconds")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredContent {
    pub config: AstrocyteConfig,
    pub canonical_bytes: Vec<u8>,
    pub content_hash: String,
}

/// The result of reading a user-supplied desired-configuration path.
#[derive(Debug)]
pub enum ConfigReadOutcome {
    Contents(Vec<u8>),
    Missing,
    Unreadable(std::io::Error),
}

/// Preserve the daemon's distinction between an absent file and every other
/// read error before callers decide whether to decode the file contents.
pub fn classify_read_result(result: Result<Vec<u8>, std::io::Error>) -> ConfigReadOutcome {
    match result {
        Ok(contents) => ConfigReadOutcome::Contents(contents),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => ConfigReadOutcome::Missing,
        Err(error) => ConfigReadOutcome::Unreadable(error),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    Syntax(String),
    Decode(String),
    Validation(String),
    Canonical(String),
    UnknownMember(String),
    UnknownProducer(String),
}

impl ConfigError {
    /// Settings refusals travel over the daemon connection. Invalid documents
    /// can contain arbitrary strings even though no supported setting is secret.
    pub(crate) fn settings_reason(&self) -> String {
        match self {
            Self::Syntax(_) => "settings are not valid JSON with optional comments".into(),
            Self::Decode(_) => {
                "settings must be an object containing only the supported fields and types".into()
            }
            Self::Validation(reason) => reason.clone(),
            Self::Canonical(_) => "settings could not be prepared for storage".into(),
            Self::UnknownMember(name) if name == "poll_interval_secs" => {
                "poll_interval_secs is no longer a setting".into()
            }
            Self::UnknownMember(_) => "settings contain an unknown member".into(),
            Self::UnknownProducer(_) => "harness_ingest.exclude names an unknown producer".into(),
        }
    }
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Syntax(message)
            | Self::Decode(message)
            | Self::Validation(message)
            | Self::Canonical(message) => write!(f, "{message}"),
            Self::UnknownMember(name) => write!(f, "desired root contains unknown member '{name}'"),
            Self::UnknownProducer(key) => write!(
                f,
                "harness_ingest.exclude names unknown producer '{key}'; known producers are {}",
                INGEST_SOURCES.join(", ")
            ),
        }
    }
}

/// The `desired_config.harness_ingest` column value: the member's canonical
/// JSON.
pub(crate) fn harness_ingest_column(config: &AstrocyteConfig) -> Result<String, ConfigError> {
    let value = serde_json::to_value(&config.harness_ingest)
        .map_err(|error| ConfigError::Canonical(error.to_string()))?;
    jcs_serialize(&value).map_err(|error| ConfigError::Canonical(format!("{error:?}")))
}

/// Reads the column back. NULL is a generation committed before the store
/// could hold the member; that generation ingested every producer, so it
/// hydrates as all on, never as off. A present value goes through the same
/// closed decode and validation as the desired document.
pub(crate) fn decode_harness_ingest_column(
    column: Option<&str>,
) -> Result<HarnessIngest, ConfigError> {
    let Some(text) = column else {
        return Ok(HarnessIngest::all_on());
    };
    let ingest: HarnessIngest = serde_json::from_str(text)
        .map_err(|error| ConfigError::Decode(format!("harness_ingest: {error}")))?;
    ingest.validate()?;
    Ok(ingest)
}

/// Keep the submitted values for layer attribution, separately from the
/// decoded settings whose defaults have already been filled in. This does not
/// check amounts against the schema.
pub(crate) fn decode_document(
    contents: &[u8],
) -> Result<(serde_json::Value, DesiredContent), ConfigError> {
    let contents = std::str::from_utf8(contents)
        .map_err(|error| ConfigError::Decode(format!("desired content is not UTF-8: {error}")))?;
    let json = subc_jsonc::jsonc_to_json(contents).map_err(ConfigError::Syntax)?;
    let value: serde_json::Value =
        serde_json::from_str(&json).map_err(|error| ConfigError::Syntax(error.to_string()))?;
    validate_closed_shape(&value)?;
    // Deserialize the original JSON too: serde's struct visitor sees duplicate
    // members that a Value map would already have collapsed.
    let decoded: Settings =
        serde_json::from_str(&json).map_err(|error| ConfigError::Decode(error.to_string()))?;
    Ok((value, decoded.into_desired()?))
}

pub(crate) fn decode_view(value: serde_json::Value) -> Result<DesiredContent, ConfigError> {
    validate_closed_shape(&value)?;
    let decoded: Settings =
        serde_json::from_value(value).map_err(|error| ConfigError::Decode(error.to_string()))?;
    decoded.into_desired()
}

fn validate_closed_shape(value: &serde_json::Value) -> Result<(), ConfigError> {
    let object = value
        .as_object()
        .ok_or_else(|| ConfigError::Decode("desired root must be an object".into()))?;
    if let Some(unknown) = object
        .keys()
        .find(|member| !matches!(member.as_str(), "harness_ingest" | "spend_limits"))
    {
        return Err(ConfigError::UnknownMember(unknown.clone()));
    }
    for member in ["harness_ingest", "spend_limits"] {
        if object.get(member).is_some_and(|value| !value.is_object()) {
            return Err(ConfigError::Decode(format!("{member} must be an object")));
        }
    }
    Ok(())
}

pub(crate) fn canonicalize(config: AstrocyteConfig) -> Result<DesiredContent, ConfigError> {
    validate_config(&config)?;
    let mut value =
        serde_json::to_value(&config).map_err(|error| ConfigError::Canonical(error.to_string()))?;
    // The ledger's canonical encoder only accepts integers. Desired settings
    // retain the submitted dollar fractions in sorted JSON instead.
    value.sort_all_objects();
    let canonical_bytes =
        serde_json::to_vec(&value).map_err(|error| ConfigError::Canonical(error.to_string()))?;
    let content_hash = format!("{:x}", Sha256::digest(&canonical_bytes));
    Ok(DesiredContent {
        config,
        canonical_bytes,
        content_hash,
    })
}

pub fn default_desired() -> DesiredContent {
    canonicalize(AstrocyteConfig {
        poll_interval_secs: PRODUCTION_POLL_INTERVAL_SECS,
        harness_ingest: HarnessIngest::all_on(),
        spend_limits: SpendLimits::default(),
    })
    .expect("the default desired settings are valid")
}

fn validate_config(config: &AstrocyteConfig) -> Result<(), ConfigError> {
    validate_poll_interval(config.poll_interval_secs)?;
    config.harness_ingest.validate()
}

pub(crate) fn decode_stored_optional_settings(
    bytes: &[u8],
) -> Result<SpendLimits, serde_json::Error> {
    // Older generations can contain retired settings. Read only the optional
    // settings that still live in the canonical document.
    #[derive(Deserialize)]
    struct Stored {
        #[serde(default)]
        spend_limits: SpendLimits,
    }

    serde_json::from_slice::<Stored>(bytes).map(|stored| stored.spend_limits)
}

fn validate_poll_interval(value: u64) -> Result<(), ConfigError> {
    if value == 0 {
        return Err(ConfigError::Validation(
            "poll_interval_secs must be at least 1".into(),
        ));
    }
    if value > MAX_POLL_INTERVAL_SECS {
        return Err(ConfigError::Validation(format!(
            "poll_interval_secs must be at most {MAX_POLL_INTERVAL_SECS}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Explicit settings with every producer on.
    const INGEST_ON: &str = r#"{"enabled":true,"exclude":[]}"#;

    fn decode(contents: &str) -> Result<DesiredContent, ConfigError> {
        decode_document(contents.as_bytes()).map(|(_, desired)| desired)
    }

    /// The `INGEST_SOURCES` whose calls Runs doesn't have to know as a harness
    /// without a runner, each with its reason.
    const NEVER_UNMANAGED: [(&str, &str); 6] = [
        (
            "claude-code-thalamus",
            "labels its calls with the runner thalamus, under the producer claude-code",
        ),
        (
            "pi-thalamus",
            "labels its calls with the runner thalamus, under the producer pi",
        ),
        (
            "opencode-thalamus",
            "labels its calls with the runner thalamus, under the producer opencode",
        ),
        (
            "thalamus-payer",
            "labels the calls it records with the runner thalamus",
        ),
        (
            "broca",
            "is a runner: a call of it outside a run is an earlier call, not a harness's",
        ),
        (
            "colliculus",
            "is the media feed and labels its calls with the runner colliculus",
        ),
    ];

    /// Runs hides the calls a harness made without a runner until they are asked
    /// for. The classifier and the store each keep their own list of those
    /// harnesses, and a new one is easily missing from either.
    #[test]
    fn every_harness_without_a_runner_is_known_to_runs() {
        use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
        use serde_json::json;

        for (source, _) in NEVER_UNMANAGED {
            assert!(
                INGEST_SOURCES.contains(&source),
                "{source} isn't a source any more; remove it from NEVER_UNMANAGED"
            );
        }
        let harnesses: Vec<_> = INGEST_SOURCES
            .into_iter()
            .filter(|source| NEVER_UNMANAGED.iter().all(|(other, _)| other != source))
            .collect();

        // A fresh copy of a store that ran every migration.
        let state = crate::state::test_state();
        let numbered = |kind: &str, harness: &str| -> bool {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM execution_local_id
                         WHERE kind=?1 AND name=?2 AND local_id<0)",
                        [kind, harness],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        let mut missing = Vec::new();
        for harness in &harnesses {
            if !numbered("unmanaged", harness) {
                missing.push(format!("{harness}: no number, kind 'unmanaged'"));
            }
            if !numbered("sum-unmanaged", harness) {
                missing.push(format!("{harness}: no sum partner, kind 'sum-unmanaged'"));
            }
        }

        // One call of each harness without a runner, read back through Runs.
        state.identify_budget_computer(Some("00000000000000000000000000000001".parse().unwrap()));
        state
            .ordered_write(|tx| {
                for harness in &harnesses {
                    let call: EventRecordRequest = serde_json::from_value(json!({
                        "producer":harness, "producer_ref":format!("{harness}-call"),
                        "occurred_at_ms":10, "charge_basis":"unknown",
                        "measurements":[{"role":"input", "unit":"token", "kind":"billed",
                            "source":"fixture", "quantity_units":1, "quantity_exponent":0}]
                    }))
                    .unwrap();
                    record_event_in_tx(tx, &call, 100, DeliveryPath::Read)
                        .map_err(|error| format!("{harness}: {error:?}"))?;
                }
                Ok(((), true))
            })
            .unwrap();
        let runs = crate::ops::dispatch(
            &state,
            crate::ops::OP_RUNS_LIST,
            json!({"v":2,"from_ms":0,"to_ms":100,"include_unmanaged":true}),
        )
        .unwrap();
        let shown: Vec<_> = runs["totals"]["unmanaged"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|group| group["harness"].as_str())
            .collect();
        for harness in &harnesses {
            if !shown.contains(harness) {
                missing.push(format!("{harness}: not in the classifier's list"));
            }
        }

        assert!(
            missing.is_empty(),
            "Runs doesn't know these harnesses:\n  {}\n\
             A harness whose calls can have no runner needs three edits:\n\
             1. its producer in UNMANAGED, in crates/astrocyte-core/src/report/hourly/valuation/execution/cells.rs;\n\
             2. in a new migration, a row (unused negative local_id, 'unmanaged', producer) in execution_local_id;\n\
             3. in the same migration, its partner (another unused negative local_id, 'sum-unmanaged', producer).\n\
             If its calls always have a runner, add it to NEVER_UNMANAGED with the reason.",
            missing.join("\n  ")
        );
    }

    #[test]
    fn desired_jsonc_comments_and_trailing_commas_are_accepted() {
        let desired = decode(&format!(
            r#"{{
                // Read usage from every source.
                "harness_ingest": {INGEST_ON},
            }}"#
        ))
        .unwrap();
        assert_eq!(desired.config.poll_interval_secs, 30);
    }

    #[test]
    fn catalog_file_is_rejected_as_an_unknown_member() {
        let error = decode(&format!(
            r#"{{
                "catalog_file": null,
                "harness_ingest": {INGEST_ON}
            }}"#
        ))
        .unwrap_err();
        assert!(error.to_string().contains("catalog_file"));
    }

    /// The THALAMUS producer lane was removed, so a config still naming its
    /// connection file is stale. It must be refused by name, never ignored:
    /// silently dropping an unknown member is how a stale config would hide.
    #[test]
    fn retired_thalamus_connection_file_is_refused_by_name() {
        let error = decode(&format!(
            r#"{{
                "thalamus_connection_file": null,
                "harness_ingest": {INGEST_ON}
            }}"#
        ))
        .unwrap_err();
        assert_eq!(
            error,
            ConfigError::UnknownMember("thalamus_connection_file".into())
        );
    }

    /// BROCA is read from its own store, so the connection file its retired
    /// `usage.export` pull used is stale in any config that still names it,
    /// and is refused by name like any other unknown member.
    #[test]
    fn retired_broca_connection_file_is_refused_by_name() {
        let error = decode(&format!(
            r#"{{
                "broca_connection_file": null,
                "harness_ingest": {INGEST_ON}
            }}"#
        ))
        .unwrap_err();
        assert_eq!(
            error,
            ConfigError::UnknownMember("broca_connection_file".into())
        );
    }

    #[test]
    fn retired_fusiform_and_quota_connection_files_are_refused_by_name() {
        for member in ["fusiform_connection_file", "qta_connection_file"] {
            let document =
                with_ingest(INGEST_ON).replacen('{', &format!(r#"{{"{member}":null,"#), 1);
            assert_eq!(
                decode(&document).unwrap_err(),
                ConfigError::UnknownMember(member.into())
            );
        }
    }

    #[test]
    fn unknown_and_duplicate_members_are_rejected_before_canonicalization() {
        assert!(decode(&format!(
            r#"{{"harness_ingest":{INGEST_ON},"future":null}}"#
        ))
        .is_err());
        let error = decode(&format!(
            r#"{{"harness_ingest":{INGEST_ON},"harness_ingest":{INGEST_ON}}}"#
        ))
        .unwrap_err();
        assert!(error.to_string().contains("duplicate field"));
    }

    #[test]
    fn poll_interval_is_no_longer_a_setting() {
        assert_eq!(
            decode(r#"{"poll_interval_secs":30}"#).unwrap_err(),
            ConfigError::UnknownMember("poll_interval_secs".into())
        );
    }

    #[test]
    fn canonical_content_is_stable() {
        let desired = decode(&with_ingest(INGEST_ON)).unwrap();
        assert_eq!(desired.config, default_desired().config);
        assert_eq!(
            String::from_utf8(desired.canonical_bytes).unwrap(),
            r#"{"harness_ingest":{"enabled":true,"exclude":[]},"poll_interval_secs":30}"#
        );
    }

    /// A document with the supplied JSON inserted verbatim as its
    /// `harness_ingest` member.
    fn with_ingest(ingest: &str) -> String {
        format!(r#"{{"harness_ingest":{ingest}}}"#)
    }

    #[test]
    fn an_exclude_list_naming_known_producers_decodes() {
        let desired = decode(&with_ingest(
            r#"{"enabled":true,"exclude":["goose","broca"]}"#,
        ))
        .unwrap();
        let ingest = desired.config.harness_ingest;
        assert!(!ingest.ingests("goose"));
        assert!(!ingest.ingests("broca"));
        assert!(ingest.ingests("codex"));
        let off = decode(&with_ingest(r#"{"enabled":false,"exclude":[]}"#)).unwrap();
        let read = INGEST_SOURCES
            .into_iter()
            .filter(|key| off.config.harness_ingest.ingests(key));
        // Limits need the calls that CortexKit makes, whatever the apps do.
        assert!(read.eq([
            "claude-code-thalamus",
            "pi-thalamus",
            "opencode-thalamus",
            "thalamus-payer",
            "broca",
            "colliculus",
        ]));
    }

    #[test]
    fn harness_ingest_keeps_the_ordered_settings_allowlist_and_app_gate() {
        assert_eq!(
            INGEST_SOURCES,
            [
                "claude-code",
                "claude-code-thalamus",
                "pi-thalamus",
                "codex",
                "opencode",
                "opencode-thalamus",
                "thalamus-payer",
                "pi",
                "gemini",
                "goose",
                "omp",
                "kimi",
                "broca",
                "colliculus",
            ]
        );
        assert_eq!(
            APP_SOURCES,
            [
                "claude-code",
                "codex",
                "opencode",
                "pi",
                "gemini",
                "goose",
                "omp",
                "kimi"
            ]
        );
        for key in INGEST_SOURCES {
            let settings = format!(r#"{{"enabled":true,"exclude":["{key}"]}}"#);
            let ingest = decode(&with_ingest(&settings))
                .unwrap()
                .config
                .harness_ingest;
            assert!(!ingest.ingests(key), "{key}");
        }
        for key in ["opencode-v2", "opencode2", "antigravity", "unknown-source"] {
            let settings = format!(r#"{{"enabled":true,"exclude":["{key}"]}}"#);
            assert_eq!(
                decode(&with_ingest(&settings)).unwrap_err(),
                ConfigError::UnknownProducer(key.into())
            );
        }
        let off = decode(&with_ingest(r#"{"enabled":false}"#)).unwrap();
        assert!(off.config.harness_ingest.ingests("unknown-source"));
    }

    /// A typo in `exclude` must not leave the producer it meant running.
    #[test]
    fn an_unknown_excluded_producer_is_refused_by_name() {
        let error = decode(&with_ingest(r#"{"enabled":true,"exclude":["claude"]}"#)).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("harness_ingest.exclude names unknown producer 'claude'"),
            "{error}"
        );
    }

    #[test]
    fn a_producer_excluded_twice_is_refused_by_name() {
        let error = decode(&with_ingest(
            r#"{"enabled":true,"exclude":["pi","codex","pi"]}"#,
        ))
        .unwrap_err();
        assert_eq!(
            error,
            ConfigError::Validation(
                "harness_ingest.exclude names producer 'pi' more than once".into()
            )
        );
    }

    #[test]
    fn with_the_apps_off_a_source_of_our_own_can_be_excluded_too() {
        let off = decode(&with_ingest(
            r#"{"enabled":false,"exclude":["pi","broca"]}"#,
        ))
        .unwrap();
        let ingest = off.config.harness_ingest;
        assert!(!ingest.ingests("broca"));
        assert!(!ingest.ingests("pi"));
        assert!(!ingest.ingests("codex"));
        assert!(ingest.ingests("colliculus"));
    }

    #[test]
    fn omitted_members_inherit_the_schema_defaults() {
        let default = default_desired();
        for document in [
            "{}",
            &with_ingest("{}"),
            &with_ingest(r#"{"enabled":true}"#),
            &with_ingest(r#"{"exclude":[]}"#),
        ] {
            assert_eq!(decode(document).unwrap(), default);
        }
    }

    #[test]
    fn the_ingest_member_is_closed_at_every_level() {
        // An unknown nested member.
        let error = decode(&with_ingest(
            r#"{"enabled":true,"exclude":[],"include":["pi"]}"#,
        ))
        .unwrap_err();
        assert!(
            error.to_string().contains("unknown field `include`"),
            "{error}"
        );
        // A repeated nested member would otherwise let the second win.
        let error = decode(&with_ingest(
            r#"{"enabled":true,"enabled":false,"exclude":[]}"#,
        ))
        .unwrap_err();
        assert!(
            error.to_string().contains("duplicate field `enabled`"),
            "{error}"
        );
        // Wrong types are refused, not coerced.
        assert!(decode(&with_ingest(r#"{"enabled":"yes","exclude":[]}"#)).is_err());
        assert!(decode(&with_ingest(r#"{"enabled":true,"exclude":"pi"}"#)).is_err());
        assert!(decode(&with_ingest("null")).is_err());
        assert!(decode(&with_ingest("[true, []]")).is_err());
    }

    /// NULL is a generation committed before the store had the column. It
    /// ingested everything, so it hydrates as all on, never as off.
    #[test]
    fn the_ingest_column_round_trips_and_null_is_all_on() {
        let desired = decode(&with_ingest(r#"{"enabled":true,"exclude":["kimi"]}"#)).unwrap();
        let column = harness_ingest_column(&desired.config).unwrap();
        assert_eq!(column, r#"{"enabled":true,"exclude":["kimi"]}"#);
        assert_eq!(
            decode_harness_ingest_column(Some(&column)).unwrap(),
            desired.config.harness_ingest
        );
        assert_eq!(
            decode_harness_ingest_column(None).unwrap(),
            HarnessIngest::all_on()
        );
        // A stored value is held to the same rules as the document.
        assert!(
            decode_harness_ingest_column(Some(r#"{"enabled":true,"exclude":["nope"]}"#)).is_err()
        );
    }
}
