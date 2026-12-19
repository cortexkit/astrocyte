// Time-of-day price windows, replayed from fusiform's golden served payloads
// (`test-vectors/fusiform-62368b98`) through the catalog client and the
// pricing read, resolve and commit steps.

/// One stored charge row: (role, outcome, charge_nanos, unpriced_reason,
/// catalog_entry fact key).
type WindowRow = (String, String, Option<i64>, Option<String>, Option<String>);

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;
/// 2026-09-01 00:00 UTC, a Tuesday.
const SEPTEMBER_1: i64 = 1_788_220_800_000;
const DEEPSEEK_FLASH: (&str, &str) = ("deepseek", "deepseek-flash");
const ONE_MILLION: i64 = 1_000_000;

/// The instant at `hour`:00 UTC on September `day`, 2026.
fn september(day: i64, hour: i64) -> i64 {
    SEPTEMBER_1 + (day - 1) * DAY_MS + hour * HOUR_MS
}

/// One case of the time-window vectors, after checking every file against
/// `SHA256SUMS`.
fn time_window_case(name: &str) -> Value {
    use sha2::{Digest, Sha256};

    macro_rules! vector {
        ($name:literal) => {
            (
                $name,
                include_bytes!(concat!("../../test-vectors/fusiform-62368b98/", $name)).as_slice(),
            )
        };
    }
    let files: [(&str, &[u8]); 7] = [
        vector!("deepseek-before-first-schedule.json"),
        vector!("deepseek-saturday-every-day.json"),
        vector!("deepseek-saturday-weekday.json"),
        vector!("deepseek-peak-both-schedules.json"),
        vector!("ollama-cloud-deepseek-rows.json"),
        vector!("deepseek-history-peak-input.json"),
        vector!("catalog-status.json"),
    ];
    let manifest = include_str!("../../test-vectors/fusiform-62368b98/SHA256SUMS");
    assert_eq!(manifest.lines().count(), files.len());
    for (file, bytes) in files {
        let line = format!("{}  {file}", hex::encode(Sha256::digest(bytes)));
        assert!(manifest.lines().any(|listed| listed == line), "{file}");
    }
    let (_, bytes) = files.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

fn served_reply(name: &str) -> CatalogGetResponse {
    serde_json::from_value(time_window_case(name)["response"].clone()).unwrap()
}

/// Records a metered call of `model` at `at_ms` with a million input and a
/// million output tokens, then prices it through the catalog client against
/// `reply`.
fn price_window_call(
    conn: &mut Connection,
    producer_ref: &str,
    model: (&str, &str),
    at_ms: i64,
    reply: CatalogGetResponse,
) -> (String, Arc<FakeCatalog>) {
    let event_id = record_for_model(
        conn,
        producer_ref,
        model,
        ChargeBasis::MeteredApi,
        Some(at_ms),
        vec![
            measurement("input", Some(ONE_MILLION)),
            measurement("output", Some(ONE_MILLION)),
        ],
    );
    let fake = FakeCatalog::new(BTreeMap::new());
    *fake.response.lock().unwrap() = reply;
    reprice_event(
        conn,
        &event_id,
        &client(fake.clone()),
        at_ms + 1,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    (event_id, fake)
}

/// Every charge row of the event, by role and then in the order written.
fn window_rows(conn: &Connection, event_id: &str) -> Vec<WindowRow> {
    conn.prepare(
        "SELECT role,outcome,charge_nanos,unpriced_reason,json_extract(catalog_entry,'$.fact_key')
         FROM priced_charge
         WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)
         ORDER BY role,charge_key",
    )
    .unwrap()
    .query_map([event_id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn priced_row(role: &str, nanos: i64, key: &str) -> WindowRow {
    (
        role.into(),
        "priced".into(),
        Some(nanos),
        None,
        Some(key.into()),
    )
}

fn refused_row(role: &str, reason: &str, key: Option<&str>) -> WindowRow {
    (
        role.into(),
        "unpriced".into(),
        None,
        Some(reason.into()),
        key.map(str::to_owned),
    )
}

/// DeepSeek Flash's rows for a million input and output tokens: $0.15 and
/// $0.60 at the base rate, twice that at peak.
fn deepseek_base() -> Vec<WindowRow> {
    vec![
        priced_row("input", 150_000_000, "rate.input"),
        priced_row("output", 600_000_000, "rate.output"),
    ]
}

fn deepseek_peak() -> Vec<WindowRow> {
    vec![
        priced_row("input", 300_000_000, "rate.input.window.peak"),
        priced_row("output", 1_200_000_000, "rate.output.window.peak"),
    ]
}

fn assert_window_rows(
    vector: &str,
    model: (&str, &str),
    at_ms: i64,
    expected: Vec<WindowRow>,
) {
    let mut conn = conn();
    let (event_id, fake) = price_window_call(&mut conn, "call", model, at_ms, served_reply(vector));
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        window_rows(&conn, &event_id),
        expected,
        "{vector} {model:?} at {at_ms}"
    );
}

#[test]
fn deepseek_prices_its_peak_hours_from_the_window_key_in_both_schedules() {
    let both = "deepseek-peak-both-schedules.json";
    // The every-day schedule, on a Tuesday: 01:00-04:00 and 06:00-10:00 are
    // peak, starts inclusive and ends exclusive.
    for hour in [1, 2, 3, 6, 9] {
        assert_window_rows(both, DEEPSEEK_FLASH, september(1, hour), deepseek_peak());
    }
    for hour in [0, 4, 5, 10, 23] {
        assert_window_rows(both, DEEPSEEK_FLASH, september(1, hour), deepseek_base());
    }
    // The weekday schedule from 2026-09-10 04:00 UTC, on a Monday.
    assert_window_rows(both, DEEPSEEK_FLASH, september(14, 2), deepseek_peak());
    assert_window_rows(both, DEEPSEEK_FLASH, september(14, 7), deepseek_peak());
    assert_window_rows(both, DEEPSEEK_FLASH, september(14, 11), deepseek_base());
}

#[test]
fn a_saturday_is_peak_under_the_every_day_schedule_and_base_under_the_weekday_one() {
    assert_window_rows(
        "deepseek-saturday-every-day.json",
        DEEPSEEK_FLASH,
        september(5, 2),
        deepseek_peak(),
    );
    assert_window_rows(
        "deepseek-saturday-weekday.json",
        DEEPSEEK_FLASH,
        september(12, 2),
        deepseek_base(),
    );
}

/// The Mid-Autumn Festival exception runs from 2026-09-24 16:00 UTC to
/// 2026-09-27 16:00 UTC: Friday the 25th is off-peak all day, while the same
/// hour a week earlier, and the Thursday morning before the exception starts,
/// are peak.
#[test]
fn a_holiday_exception_prices_its_peak_hours_at_the_base_rate() {
    let both = "deepseek-peak-both-schedules.json";
    assert_window_rows(both, DEEPSEEK_FLASH, september(25, 2), deepseek_base());
    assert_window_rows(both, DEEPSEEK_FLASH, september(18, 2), deepseek_peak());
    assert_window_rows(both, DEEPSEEK_FLASH, september(24, 9), deepseek_peak());
}

/// Before DeepSeek's first schedule the catalog serves no window, and the
/// call prices at its base rate. After it, a reply with no definition in
/// force at the call (here the same reply, read for a later call) still
/// leaves the call's band unknown, so its tokens stay refused.
#[test]
fn deepseek_before_its_first_schedule_prices_at_base_and_an_unscheduled_reply_refuses() {
    let before = "deepseek-before-first-schedule.json";
    assert_eq!(
        served_reply(before).resolved_at_ms,
        CATALOG_COVERAGE_GAPS[0].3 - 1
    );
    assert_window_rows(before, DEEPSEEK_FLASH, CATALOG_COVERAGE_GAPS[0].3 - 1, deepseek_base());
    assert_window_rows(
        before,
        DEEPSEEK_FLASH,
        september(1, 2),
        vec![
            refused_row("input", "rate_time_banded", None),
            refused_row("output", "rate_time_banded", None),
        ],
    );
    // The refusal still records no catalog source or instant.
    let mut conn = conn();
    let (event_id, _) =
        price_window_call(&mut conn, "unscheduled", DEEPSEEK_FLASH, september(1, 2), served_reply(before));
    let columns: Vec<(Option<String>, Option<i64>, Option<String>)> = conn
        .prepare(
            "SELECT catalog_source,resolved_at_ms,catalog_entry FROM priced_charge
             WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
        )
        .unwrap()
        .query_map([&event_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(columns, vec![(None, None, None); 2]);
}

/// Ollama Cloud's window lists its DeepSeek models: a DeepSeek row at 13:00
/// UTC on a weekday is peak, while Kimi on the same provider at the same
/// instant prices at its base rate, as do the DeepSeek row on a Saturday and
/// before the schedule took effect on 2026-09-23.
#[test]
fn ollama_cloud_windows_only_the_models_its_definition_lists() {
    let ollama = "ollama-cloud-deepseek-rows.json";
    let deepseek = ("ollama-cloud", "deepseek-v4.1-flash");
    assert_window_rows(ollama, deepseek, september(28, 13), deepseek_peak());
    assert_window_rows(
        ollama,
        ("ollama-cloud", "kimi-k3"),
        september(28, 13),
        vec![
            priced_row("input", 3_000_000_000, "rate.input"),
            priced_row("output", 15_000_000_000, "rate.output"),
        ],
    );
    assert_window_rows(ollama, deepseek, september(26, 13), deepseek_base());
    assert_window_rows(ollama, deepseek, september(22, 13), deepseek_base());
}

/// A reply whose `deepseek/deepseek-flash` row is edited by `edit`.
fn edited_deepseek_reply(edit: impl FnOnce(&mut BTreeMap<String, Value>)) -> CatalogGetResponse {
    let mut reply = served_reply("deepseek-peak-both-schedules.json");
    edit(reply.models.get_mut("deepseek/deepseek-flash").unwrap());
    reply
}

fn assert_edited_rows(reply: CatalogGetResponse, at_ms: i64, expected: Vec<WindowRow>) {
    let mut conn = conn();
    let (event_id, _) = price_window_call(&mut conn, "edited", DEEPSEEK_FLASH, at_ms, reply);
    assert_eq!(window_rows(&conn, &event_id), expected);
}

/// In a window, only the window key prices: a reply without it leaves the
/// measurement `no_rate` and never charges the base rate.
#[test]
fn a_missing_window_key_inside_the_window_is_no_rate_not_the_base_rate() {
    let reply = edited_deepseek_reply(|row| {
        row.remove("rate.output.window.peak");
    });
    assert_edited_rows(
        reply,
        september(1, 2),
        vec![
            priced_row("input", 300_000_000, "rate.input.window.peak"),
            refused_row("output", "no_rate", Some("rate.output.window.peak")),
        ],
    );
}

/// A window rate that is not exactly the base rate times the multiplier, or a
/// multiplier the window rates do not match, is refused as `rate_uncertain`
/// rather than charging either price; outside the window the base rate still
/// prices.
#[test]
fn a_window_rate_off_its_multiplier_is_refused_as_uncertain() {
    let off_by_one = || {
        edited_deepseek_reply(|row| {
            row.get_mut("rate.input.window.peak").unwrap()["units"] = json!(299_999_999);
        })
    };
    assert_edited_rows(
        off_by_one(),
        september(1, 2),
        vec![
            refused_row("input", "rate_uncertain", Some("rate.input.window.peak")),
            priced_row("output", 1_200_000_000, "rate.output.window.peak"),
        ],
    );
    assert_edited_rows(off_by_one(), september(1, 5), deepseek_base());

    // The refused row keeps both served rates it compared.
    let mut conn = conn();
    let (event_id, _) =
        price_window_call(&mut conn, "uncertain", DEEPSEEK_FLASH, september(1, 2), off_by_one());
    let entry: String = conn
        .query_row(
            "SELECT catalog_entry FROM priced_charge
             WHERE role='input' AND event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
            [&event_id],
            |row| row.get(0),
        )
        .unwrap();
    let entry: Value = serde_json::from_str(&entry).unwrap();
    assert_eq!(entry["base"]["fact_key"], "rate.input");
    assert_eq!(entry["base"]["value"]["units"], 150_000_000);
    assert_eq!(entry["value"]["units"], 299_999_999);
    assert_eq!(entry["multiplier"], json!({"numerator": 2, "denominator": 1}));

    let mut tripled = served_reply("deepseek-peak-both-schedules.json");
    for window in &mut tripled.time_windows {
        window.multiplier.numerator = 3;
    }
    assert_edited_rows(
        tripled,
        september(1, 2),
        vec![
            refused_row("input", "rate_uncertain", Some("rate.input.window.peak")),
            refused_row("output", "rate_uncertain", Some("rate.output.window.peak")),
        ],
    );
}

/// Spans stated in a timezone other than UTC cannot be placed, so neither
/// rate is taken for a call the definition covers.
#[test]
fn a_definition_in_another_timezone_refuses_rather_than_guessing() {
    let mut reply = served_reply("deepseek-peak-both-schedules.json");
    for window in &mut reply.time_windows {
        window.timezone = "Asia/Shanghai".into();
    }
    assert_edited_rows(
        reply,
        september(1, 5),
        vec![
            refused_row("input", "rate_uncertain", None),
            refused_row("output", "rate_uncertain", None),
        ],
    );
}

/// Rows with no window price exactly as before windows were served: the
/// stored entry is the served value under its fact key and nothing else.
#[test]
fn ordinary_rows_decode_and_price_byte_identically() {
    let reply = served_reply("ollama-cloud-deepseek-rows.json");
    let served = reply.models["ollama-cloud/kimi-k3"]["rate.input"].clone();
    let mut conn = conn();
    let (event_id, _) =
        price_window_call(&mut conn, "kimi", ("ollama-cloud", "kimi-k3"), september(28, 13), reply);
    let (nanos, entry): (i64, String) = conn
        .query_row(
            "SELECT charge_nanos,catalog_entry FROM priced_charge
             WHERE role='input' AND event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
            [&event_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(nanos, 3_000_000_000);
    assert_eq!(
        entry,
        serde_json::to_string(&json!({"fact_key": "rate.input", "value": served, "overridden": null}))
            .unwrap()
    );
}

/// The charge explanation shows the window key a peak call priced from.
#[test]
fn the_charge_explanation_names_the_window_key() {
    let mut conn = conn();
    let (event_id, _) = price_window_call(
        &mut conn,
        "explained",
        DEEPSEEK_FLASH,
        september(1, 2),
        served_reply("deepseek-peak-both-schedules.json"),
    );
    let explanation = crate::report::explain_charge(
        &conn,
        &crate::report::ChargeExplainRequest {
            event_id: event_id.clone(),
        },
    )
    .unwrap();
    let keys: Vec<(String, Value)> = explanation
        .measurements
        .iter()
        .map(|measurement| {
            (
                measurement.measurement.role.clone(),
                measurement.charges[0].catalog_entry.as_ref().unwrap()["fact_key"].clone(),
            )
        })
        .collect();
    assert_eq!(
        keys,
        vec![
            ("input".into(), json!("rate.input.window.peak")),
            ("output".into(), json!("rate.output.window.peak")),
        ]
    );
}

fn queued_event_ids(conn: &Connection) -> Vec<String> {
    conn.prepare(
        "SELECT event_id FROM pricing_pending JOIN usage_event USING(event_key) ORDER BY event_id",
    )
    .unwrap()
    .query_map([], |row| row.get(0))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

/// A call refused `rate_time_banded` before fusiform served DeepSeek's
/// schedule is put back in the queue once a read serves a definition covering
/// it, repriced at its window rate by heads that supersede the refusals, and
/// never queued again.
#[test]
fn a_call_refused_before_its_schedule_was_served_is_requeued_and_repriced_once() {
    let mut conn = conn();
    let (old, _) = price_window_call(
        &mut conn,
        "old",
        DEEPSEEK_FLASH,
        september(1, 2),
        served_reply("deepseek-before-first-schedule.json"),
    );
    // A call before every served definition keeps its base-rate head and is
    // not queued.
    let (before, _) = price_window_call(
        &mut conn,
        "before",
        DEEPSEEK_FLASH,
        CATALOG_COVERAGE_GAPS[0].3 - 1,
        served_reply("deepseek-before-first-schedule.json"),
    );
    assert_eq!(window_rows(&conn, &before), deepseek_base());
    assert!(queued_event_ids(&conn).is_empty());

    let both = served_reply("deepseek-peak-both-schedules.json");
    let plan = read_reprice(&conn, &old).unwrap();
    let fake = FakeCatalog::new(BTreeMap::new());
    *fake.response.lock().unwrap() = both;
    let eras = resolve_reprice(&plan, &client(fake.clone()))
        .unwrap()
        .scheduled_eras()
        .to_vec();
    assert_eq!(
        eras,
        vec![
            ScheduledEra {
                provider: "deepseek".into(),
                established_at_ms: 1_786_896_000_000,
                until_ms: Some(1_789_012_800_000),
            },
            ScheduledEra {
                provider: "deepseek".into(),
                established_at_ms: 1_789_012_800_000,
                until_ms: None,
            },
        ]
    );
    assert_eq!(enqueue_rescheduled_in_tx(&conn, "ollama-cloud", &eras, 512).unwrap(), 0);
    assert_eq!(enqueue_rescheduled_in_tx(&conn, "deepseek", &eras, 512).unwrap(), 1);
    assert_eq!(queued_event_ids(&conn), vec![old.clone()]);

    reprice_event(
        &mut conn,
        &old,
        &client(fake),
        september(30, 0),
        PricingOrigin::PricingPass,
    )
    .unwrap();
    assert!(queued_event_ids(&conn).is_empty());
    let mut expected = vec![refused_row("input", "rate_time_banded", None)];
    expected.push(deepseek_peak()[0].clone());
    expected.push(refused_row("output", "rate_time_banded", None));
    expected.push(deepseek_peak()[1].clone());
    assert_eq!(window_rows(&conn, &old), expected);
    let superseding: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM priced_charge child JOIN priced_charge parent
               ON child.supersedes=parent.charge_key
             WHERE parent.unpriced_reason='rate_time_banded'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(superseding, 2);
    assert_eq!(enqueue_rescheduled_in_tx(&conn, "deepseek", &eras, 512).unwrap(), 0);
}

/// The catch-up queues at most its bound per call.
#[test]
fn the_rescheduled_catch_up_queues_at_most_its_bound() {
    let mut conn = conn();
    for (index, day) in [1, 2, 3].into_iter().enumerate() {
        price_window_call(
            &mut conn,
            &format!("old-{index}"),
            DEEPSEEK_FLASH,
            september(day, 2),
            served_reply("deepseek-before-first-schedule.json"),
        );
    }
    let eras = time_window::scheduled_eras(&served_reply("deepseek-peak-both-schedules.json").time_windows);
    assert_eq!(enqueue_rescheduled_in_tx(&conn, "deepseek", &eras, 2).unwrap(), 2);
    assert_eq!(enqueue_rescheduled_in_tx(&conn, "deepseek", &eras, 2).unwrap(), 1);
    assert_eq!(queued_event_ids(&conn).len(), 3);
}

/// The time-band seed queues only the newest DeepSeek call still refused
/// `rate_time_banded`, none once that call is queued, and none once no
/// refusal is left; it reads the provider's calls through the provider-first
/// index, never every call or charge in the store.
#[test]
fn the_time_band_seed_queues_the_newest_refused_call_through_the_provider_index() {
    let mut conn = conn();
    assert_eq!(enqueue_time_band_seed_in_tx(&conn).unwrap(), 0);
    let mut refused = Vec::new();
    for (index, day) in [1, 3, 2].into_iter().enumerate() {
        let (event_id, _) = price_window_call(
            &mut conn,
            &format!("old-{index}"),
            DEEPSEEK_FLASH,
            september(day, 2),
            served_reply("deepseek-before-first-schedule.json"),
        );
        refused.push(event_id);
    }
    // A call before the gap keeps its base-rate head and is never a pick.
    price_window_call(
        &mut conn,
        "before",
        DEEPSEEK_FLASH,
        CATALOG_COVERAGE_GAPS[0].3 - 1,
        served_reply("deepseek-before-first-schedule.json"),
    );
    assert!(queued_event_ids(&conn).is_empty());

    assert_eq!(enqueue_time_band_seed_in_tx(&conn).unwrap(), 1);
    assert_eq!(queued_event_ids(&conn), vec![refused[1].clone()]);
    // The newest refused call is already queued: nothing more is added.
    assert_eq!(enqueue_time_band_seed_in_tx(&conn).unwrap(), 0);
    assert_eq!(queued_event_ids(&conn), vec![refused[1].clone()]);

    let plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", time_window::TIME_BAND_SEED_SQL))
        .unwrap()
        .query_map(
            params!["deepseek", CATALOG_COVERAGE_GAPS[0].3, time_window::time_band_seed_token_units()],
            |row| row.get::<_, String>(3),
        )
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    println!("time-band seed plan:\n{}", plan.join("\n"));
    assert!(
        plan.iter().any(|step| step.starts_with("SEARCH event USING INDEX usage_event_statement_match (provider=?)")),
        "{plan:#?}"
    );
    // The only scan should be of the short list of token units, not a table
    // of stored facts.
    assert!(
        !plan.iter().any(|step| step.starts_with("SCAN") && !step.starts_with("SCAN json_each VIRTUAL TABLE")),
        "{plan:#?}"
    );
}

/// An edit to a served `deepseek/deepseek-flash` row.
type RowEdit = fn(&mut BTreeMap<String, Value>);

/// The catch-up cannot loop: whatever a reply serves beside a definition
/// covering the call (window rates, none, or ones off their multiplier), the
/// call is never refused `rate_time_banded`, so it never matches the catch-up
/// again.
#[test]
fn a_call_a_served_schedule_covers_is_never_refused_time_banded() {
    let variants: [(&str, RowEdit); 3] = [
        ("as served", |_| {}),
        ("without window keys", |row| {
            row.retain(|key, _| !key.contains(".window."));
        }),
        ("off its multiplier", |row| {
            row.get_mut("rate.input.window.peak").unwrap()["units"] = json!(1);
        }),
    ];
    let eras = time_window::scheduled_eras(&served_reply("deepseek-peak-both-schedules.json").time_windows);
    for (name, edit) in variants {
        for at_ms in [
            september(1, 2),
            september(1, 5),
            september(5, 2),
            september(12, 2),
            september(14, 2),
            september(25, 2),
        ] {
            let mut conn = conn();
            let (event_id, _) = price_window_call(
                &mut conn,
                "covered",
                DEEPSEEK_FLASH,
                at_ms,
                edited_deepseek_reply(edit),
            );
            let rows = window_rows(&conn, &event_id);
            assert!(
                rows.iter().all(|row| row.3.as_deref() != Some("rate_time_banded")),
                "{name} at {at_ms}: {rows:?}"
            );
            assert_eq!(enqueue_rescheduled_in_tx(&conn, "deepseek", &eras, 512).unwrap(), 0);
        }
    }
}

struct ServedHistory;

impl CatalogConnection for ServedHistory {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(time_window_case("catalog-status.json")["response"].clone()).unwrap())
    }

    fn catalog_get(&self, _: CatalogGetRequest) -> Result<CatalogGetResponse, CatalogCallError> {
        unreachable!("only status and history are read")
    }

    fn catalog_history(
        &self,
        _: fusiform_protocol::HistoryRequest,
        _: std::time::Duration,
    ) -> Result<fusiform_protocol::HistoryResponse, CatalogCallError> {
        Ok(serde_json::from_value(
            time_window_case("deepseek-history-peak-input.json")["response"].clone(),
        )
        .unwrap())
    }
}

/// `catalog.status` lists the window key among its served facts, and
/// `catalog.history` serves the window rate with source `time_window` and both
/// of DeepSeek's dated definitions.
#[test]
fn catalog_status_and_history_decode_with_the_window_members() {
    let status: fusiform_protocol::StatusResponse =
        serde_json::from_value(time_window_case("catalog-status.json")["response"].clone()).unwrap();
    assert!(status
        .served_facts
        .iter()
        .any(|fact| fact == "rate.<role>.window.<name>"));
    let client = CatalogClient::new(Arc::new(ServedHistory), 500);
    assert_eq!(
        client.rates_version().unwrap(),
        i64::try_from(status.rates_version)
            .ok()
            .filter(|version| *version > 0)
            .unwrap_or(status.catalog_version)
    );
    let history = client.history(DEEPSEEK_FLASH.0, DEEPSEEK_FLASH.1).unwrap();
    let served = history.served.as_ref().unwrap();
    assert_eq!(served[1].source, Some(fusiform_protocol::HistorySource::TimeWindow));
    assert_eq!(served[1].from_ms, 1_786_896_000_000);
    assert_eq!(served[1].value.as_ref().unwrap()["units"], 300_000_000);
    let windows: Vec<(i64, Option<i64>, usize)> = history
        .time_windows
        .iter()
        .map(|window| {
            (
                window.established_at_ms,
                window.until_ms,
                window.exceptions.len(),
            )
        })
        .collect();
    assert_eq!(
        windows,
        vec![
            (1_786_896_000_000, Some(1_789_012_800_000), 0),
            (1_789_012_800_000, None, 9),
        ]
    );
}
