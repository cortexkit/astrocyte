use std::sync::{Mutex, OnceLock};

use rusqlite::backup::{Backup, StepResult};
use rusqlite::Connection;

use crate::ingest::MeasurementInput;
use crate::store::{initialize_connection, MIGRATIONS};

pub(crate) struct TempStoreDirectory(std::path::PathBuf);

impl TempStoreDirectory {
    pub(crate) fn new() -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "astrocyte-test-store-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempStoreDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A clock for the maintenance of hourly totals at which every hour of a test has
/// ended: 2100-01-01T00:00Z.
pub(crate) const AFTER_EVERY_HOUR_MS: i64 = 4_102_444_800_000;

/// An empty store with every migration applied, in memory.
///
/// Running all migrations takes longer than most tests, so they run once per
/// process and every caller gets its own copy of the result.
pub(crate) fn conn() -> Connection {
    static MIGRATED: OnceLock<Mutex<Connection>> = OnceLock::new();
    let migrated = MIGRATED.get_or_init(|| {
        let conn = Connection::open_in_memory().unwrap();
        initialize_connection(&conn).unwrap();
        for migration in MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        Mutex::new(conn)
    });
    let mut conn = Connection::open_in_memory().unwrap();
    let copied = Backup::new(&migrated.lock().unwrap(), &mut conn)
        .unwrap()
        .step(-1)
        .unwrap();
    assert_eq!(copied, StepResult::Done);
    initialize_connection(&conn).unwrap();
    conn
}

/// A migration fixture can still use today's summary builder without
/// applying unrelated data changes that came after the migration under test.
pub(crate) fn add_scope_schema_for_historical_summary(conn: &Connection) {
    for table in [
        "CREATE TABLE broca_scope_stamp (",
        "CREATE TABLE media_caller (",
    ] {
        let scope = MIGRATIONS
            .iter()
            .find(|step| step.statements.contains(table))
            .expect("attribution evidence schema belongs to a migration");
        conn.execute_batch(scope.statements).unwrap();
    }
}

/// Let today's attribution reader use old report fixtures without running
/// unrelated data migrations.
pub(crate) fn add_media_purpose_schema(conn: &Connection) {
    conn.execute_batch("ALTER TABLE media_caller ADD COLUMN purpose TEXT;")
        .unwrap();
}

/// Let today's pricing and subscription readers open a historical fixture
/// without running unrelated migrations that can change its ledger or summaries.
pub(crate) fn add_pricing_schema_for_historical_report(conn: &Connection) {
    conn.execute_batch(
        "ALTER TABLE credential_subscription ADD COLUMN account_alias_at_open TEXT;
         ALTER TABLE vault_plan_history ADD COLUMN person_id TEXT;
         ALTER TABLE rate_model ADD COLUMN refused_calls_due INTEGER NOT NULL DEFAULT 1;
         ALTER TABLE rate_cache_state ADD COLUMN legacy_absent_through_charge_key INTEGER NOT NULL DEFAULT 0;
         CREATE INDEX IF NOT EXISTS usage_event_budget_occurred ON usage_event(occurred_at_ms)
             WHERE charge_basis='metered_api';",
    )
    .unwrap();
    crate::store::add_requested_mode_schema(conn).unwrap();
    add_media_purpose_schema(conn);
    add_plan_credit_schema_for_historical_report(conn);
}

/// Historical report readers need the same evidence table as a current store,
/// without changes to the write schema for `thalamus_payer_record`.
pub(crate) fn add_plan_credit_schema_for_historical_report(conn: &Connection) {
    let migration = MIGRATIONS
        .iter()
        .find(|step| step.statements.contains("CREATE TABLE plan_credit ("))
        .expect("plan credit schema belongs to a migration");
    let (ledger, _) = migration
        .statements
        .split_once("ALTER TABLE thalamus_payer_record")
        .expect("plan credit schema comes before payer mirror changes");
    conn.execute_batch(ledger).unwrap();
}

/// A historical fixture using current Runs readers needs the sparse detail table.
pub(crate) fn add_runs_credit_schema_for_historical_report(conn: &Connection) {
    let (_, migration) = crate::store::migration_parts(120);
    conn.execute_batch(migration.statements).unwrap();
}

/// Cache dated rates on a historical schema that cannot mark a model for
/// retrying calls whose original catalog read had no row.
pub(crate) fn seed_historical_rates(conn: &Connection, model: &crate::rate_era::FetchedModel) {
    use rusqlite::params;
    assert!(model.reference.is_none());
    conn.execute(
        "INSERT INTO rate_model(provider,model,catalog_version) VALUES(?1,?2,1)",
        params![model.provider, model.model],
    )
    .unwrap();
    for (key, segments) in &model.segments {
        for segment in segments {
            conn.execute(
                "INSERT INTO rate_era(provider,model,fact_key,from_ms,until_ms,segment)
                 VALUES(?1,?2,?3,?4,?5,?6)",
                params![
                    model.provider,
                    model.model,
                    key,
                    segment.from_ms,
                    segment.until_ms,
                    serde_json::to_string(segment).unwrap()
                ],
            )
            .unwrap();
        }
    }
    conn.execute(
        "UPDATE rate_cache_state SET generation=generation+1 WHERE id=1",
        [],
    )
    .unwrap();
}

pub(crate) fn measurement(role: &str, units: Option<i64>) -> MeasurementInput {
    MeasurementInput {
        role: role.into(),
        unit: "token".into(),
        kind: "billed".into(),
        source: format!("usage.{role}"),
        quantity_units: units,
        quantity_exponent: units.map(|_| 0),
    }
}

pub(crate) fn reasoning_vector<T: serde::de::DeserializeOwned>(name: &str) -> T {
    use sha2::{Digest, Sha256};

    macro_rules! sample {
        ($name:literal) => {
            include_bytes!(concat!(
                "../test-vectors/fusiform-reasoning-billed-as/",
                $name
            ))
        };
    }
    const MANIFEST: &[u8] = sample!("SHA256SUMS");
    const FILES: &[(&str, &[u8])] = &[
        ("anthropic-current.json", sample!("anthropic-current.json")),
        ("anthropic-dated.json", sample!("anthropic-dated.json")),
        (
            "kimi-code-plan-global.json",
            sample!("kimi-code-plan-global.json"),
        ),
        ("openai-current.json", sample!("openai-current.json")),
        ("openai-dated.json", sample!("openai-dated.json")),
        ("openai-history.json", sample!("openai-history.json")),
        ("opencode-go.json", sample!("opencode-go.json")),
        ("README.md", sample!("README.md")),
    ];
    let manifest = std::str::from_utf8(MANIFEST).unwrap();
    assert_eq!(
        hex::encode(Sha256::digest(MANIFEST)),
        "02822546cd4362058b019c73bec51fa3f534e86074efaa2d8167658498044538"
    );
    assert_eq!(manifest.lines().count(), FILES.len());
    for (name, bytes) in FILES {
        let digest = hex::encode(Sha256::digest(bytes));
        assert!(manifest
            .lines()
            .any(|line| line == format!("{digest}  {name}")));
    }
    let (_, bytes) = FILES.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

#[cfg(test)]
pub(crate) const XAI_MODEL: &str = "grok-4.20-0309-non-reasoning";

#[cfg(test)]
pub(crate) const XAI_MODEL_KEY: &str = "xai/grok-4.20-0309-non-reasoning";

#[cfg(test)]
pub(crate) fn cache_write_vector() -> fusiform_protocol::CatalogGetResponse {
    use sha2::{Digest, Sha256};

    let reply = include_bytes!("../test-vectors/fusiform-cache-write-billed-as/xai-apikey.json");
    assert_eq!(
        include_str!("../test-vectors/fusiform-cache-write-billed-as/SHA256SUMS"),
        format!("{}  xai-apikey.json\n", hex::encode(Sha256::digest(reply)))
    );
    serde_json::from_slice(reply).unwrap()
}

/// A catalog that answers current, dated and history reads from one set of
/// rate timelines, keyed `provider/model`. As the live catalog does, it answers
/// a history read for a name it has no row for with one refused
/// `rate.reasoning` interval.
pub(crate) struct TimelineCatalog {
    pub rows: std::collections::BTreeMap<String, serde_json::Value>,
    /// Alias name and target, both `provider/model`.
    pub aliases: Vec<(String, String)>,
    /// Price window definitions. A dated read serves those established by then.
    pub windows: Vec<serde_json::Value>,
    pub reads: std::sync::atomic::AtomicUsize,
}

impl TimelineCatalog {
    pub(crate) fn client(
        rows: &[(&str, serde_json::Value)],
    ) -> crate::catalog_client::CatalogClient {
        crate::catalog_client::CatalogClient::new(Self::with_aliases(rows, &[]), 0)
    }

    pub(crate) fn with_aliases(
        rows: &[(&str, serde_json::Value)],
        aliases: &[(&str, &str)],
    ) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            rows: rows
                .iter()
                .map(|(name, segments)| ((*name).to_owned(), segments.clone()))
                .collect(),
            aliases: aliases
                .iter()
                .map(|(name, target)| ((*name).to_owned(), (*target).to_owned()))
                .collect(),
            windows: Vec::new(),
            reads: Default::default(),
        })
    }

    pub(crate) fn with_windows(
        rows: &[(&str, serde_json::Value)],
        windows: Vec<serde_json::Value>,
    ) -> crate::catalog_client::CatalogClient {
        let mut catalog = std::sync::Arc::into_inner(Self::with_aliases(rows, &[])).unwrap();
        catalog.windows = windows;
        crate::catalog_client::CatalogClient::new(std::sync::Arc::new(catalog), 0)
    }
}

impl crate::catalog_client::CatalogConnection for TimelineCatalog {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, crate::catalog_client::CatalogCallError> {
        unreachable!("the fixture supplies the history boundary")
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, crate::catalog_client::CatalogCallError>
    {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let name = format!(
            "{}/{}",
            request.provider_id.unwrap(),
            request.model_id.unwrap()
        );
        let alias = self
            .aliases
            .iter()
            .find(|(alias, _)| *alias == name && request.at_ms.is_none());
        let row = self.rows.get(&name);
        if row.is_none() && alias.is_none() {
            return Err(crate::catalog_client::CatalogCallError {
                code: "no_coverage".into(),
                message: "no such model".into(),
            });
        }
        let at = request.at_ms.unwrap_or(i64::MAX);
        let current = row
            .and_then(serde_json::Value::as_object)
            .into_iter()
            .flatten()
            .filter_map(|(key, eras)| {
                eras.as_array()?
                    .iter()
                    .find(|era| {
                        era["from_ms"].as_i64().unwrap() <= at
                            && era["until_ms"].as_i64().is_none_or(|until| at < until)
                    })
                    .map(|era| (key, era))
            });
        let facts: serde_json::Map<_, _> = current
            .clone()
            .filter(|(_, era)| era["state"] == "value")
            .map(|(key, era)| (key.clone(), era["value"].clone()))
            .collect();
        let withheld: Vec<_> = current
            .filter(|(_, era)| era["state"] == "refused" && era["reason"] == "correction")
            .map(|(key, _)| serde_json::json!({"model":name,"fact_key":key,"corrections":[]}))
            .collect();
        let aliased: Vec<_> = alias
            .map(|(name, target)| {
                let (provider, model) = target.split_once('/').unwrap();
                serde_json::json!({"model":name,"target_provider_id":provider,
                    "target_model_id":model,"source_ref":"synthetic"})
            })
            .into_iter()
            .collect();
        let windows: Vec<_> = self
            .windows
            .iter()
            .filter(|window| window["established_at_ms"].as_i64().unwrap() <= at)
            .collect();
        Ok(serde_json::from_value(serde_json::json!({
            "source":"synthetic","resolved_at_ms":at,"catalog_version":1,
            "models":{(name):facts},"withheld":withheld,"uncertain":[],"fact_overrides":[],
            "aliased":aliased,"time_windows":windows,
        }))
        .unwrap())
    }

    fn catalog_history(
        &self,
        request: fusiform_protocol::HistoryRequest,
        _: std::time::Duration,
    ) -> Result<fusiform_protocol::HistoryResponse, crate::catalog_client::CatalogCallError> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let name = format!("{}/{}", request.provider_id, request.model_id);
        let mut segments = self.rows.get(&name).cloned().unwrap_or_else(|| {
            serde_json::json!({"rate.reasoning":[
                {"from_ms":0,"until_ms":null,"state":"refused","reason":"no_coverage"}
            ]})
        });
        segments
            .as_object_mut()
            .unwrap()
            .retain(|key, _| key.starts_with("rate."));
        Ok(serde_json::from_value(serde_json::json!({
            "source":"synthetic","provider_id":request.provider_id,
            "model_id":request.model_id,"fact_prefix":"rate.",
            "served_by_key":segments,"eras":[],"time_windows":self.windows,
        }))
        .unwrap())
    }
}

/// One priced interval in nanodollars per million tokens.
pub(crate) fn priced_era(
    from_ms: i64,
    until_ms: Option<i64>,
    nanos_per_million: i64,
) -> serde_json::Value {
    serde_json::json!({"from_ms":from_ms,"until_ms":until_ms,"state":"value","value":{
        "state":"priced","units":nanos_per_million,"exponent":9,"currency":"USD",
        "unit_provenance":{"kind":"stated"}}})
}

/// 2026-09-01 00:00 UTC, a Tuesday.
pub(crate) const SEPTEMBER_1_MS: i64 = 1_788_220_800_000;

/// The rate history of a model with price windows, built from a pinned dated
/// reply: its base rates since time zero, its window rates since the first
/// definition took effect, and the reply's definitions.
pub(crate) fn window_history(provider: &str, model: &str) -> fusiform_protocol::HistoryResponse {
    let case: serde_json::Value = serde_json::from_str(match provider {
        "deepseek" => {
            include_str!("../test-vectors/fusiform-62368b98/deepseek-peak-both-schedules.json")
        }
        "ollama-cloud" => {
            include_str!("../test-vectors/fusiform-62368b98/ollama-cloud-deepseek-rows.json")
        }
        other => panic!("no pinned reply for {other}"),
    })
    .unwrap();
    let reply = &case["response"];
    let first = &reply["time_windows"][0]["established_at_ms"];
    let segments: serde_json::Map<_, _> = reply["models"][format!("{provider}/{model}")]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| {
            let since = |from: &serde_json::Value| {
                serde_json::json!({"from_ms":from,"until_ms":null,"state":"value","value":value})
            };
            let eras = if key.contains(".window.") {
                serde_json::json!([
                    {"from_ms":0,"until_ms":first,"state":"absent"},
                    since(first)
                ])
            } else {
                serde_json::json!([since(&0.into())])
            };
            (key.clone(), eras)
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "source":"synthetic","provider_id":provider,"model_id":model,"fact_prefix":"rate.",
        "served_by_key":segments,"eras":[],"time_windows":reply["time_windows"],
    }))
    .unwrap()
}

/// Caches that history as the refresher does.
pub(crate) fn publish_windows(
    conn: &rusqlite::Connection,
    history: fusiform_protocol::HistoryResponse,
) {
    let (provider, model) = (history.provider_id.clone(), history.model_id.clone());
    let fetched = crate::rate_era::fetched(history, &provider, &model, None).unwrap();
    crate::rate_era::publish(conn, &fetched, 1).unwrap();
}
