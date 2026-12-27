use astrocyte_core::{
    ingest, rate_era,
    report::{overview::OverviewPart, valuation::ValuationMaintenance, SummaryMaintenance},
};
use rusqlite::Transaction;

use super::*;

pub(super) const HOUR: i64 = 3_600_000;
pub(super) const CURRENT: i64 = AT - 36 * HOUR; // January 14 midnight UTC.
pub(super) const WINNER: &str = "/shared/winner";

pub(super) fn unpack(result: &Value) -> OverviewPart {
    OverviewPart::decode_compact(result["overview_v1"].as_str().unwrap()).unwrap()
}

pub(super) fn pack(part: &OverviewPart) -> Value {
    json!({"overview_v1":part.encode_compact().unwrap()})
}

pub(super) fn selection(split: &str) -> Value {
    json!({
        "computers":"fleet", "timezone":"UTC", "grain":"day", "split":split,
        "current":{"from_ms":CURRENT+1,"to_ms":CURRENT+2*DAY,"compare_to_ms":CURRENT+2*DAY},
        "previous":{"from_ms":NOVEMBER+1,"to_ms":NOVEMBER+DAY,"compare_to_ms":NOVEMBER+DAY},
        "compare_grain":"hour", "lists":["provider","model"],
    })
}

struct Call<'a> {
    id: String,
    at: i64,
    path: Option<&'a str>,
    currency: &'a str,
    tokens: i64,
    covered: bool,
    allowance: bool,
}

impl Call<'_> {
    fn record(self, tx: &Transaction<'_>) {
        let basis = if self.covered {
            "subscription_included"
        } else {
            "metered_api"
        };
        let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":"broca", "producer_ref":self.id, "provider":"anthropic",
            "model":"sample-model", "project_root":self.path, "account_ref":"fixture-account",
            "occurred_at_ms":self.at, "charge_basis":basis,
            "measurements":[{"role":"input","unit":"token","kind":"billed",
                "source":"fixture","quantity_units":self.tokens,"quantity_exponent":0}]
        }))
        .unwrap();
        event.resolved_credential = self.allowance.then(|| KEY.into());
        let id = ingest::record_event_in_tx(tx, &event, NOW, ingest::DeliveryPath::Read)
            .unwrap()
            .event_id;
        let key: i64 = tx.query_row(
            "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1 RETURNING event_key",
            (&id, self.currency), |row| row.get(0),
        ).unwrap();
        if self.covered {
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
                VALUES(?1,'input','token',1,'covered',?2,1,'USD',0,'pricing_pass',?3)",
                (key, basis, NOW)).unwrap();
        } else {
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                VALUES(?1,'input','token',1,'priced',?2,0,?3,?4,1000000000,9,'none','fixture',?5,'{}','pricing_pass',?5)",
                (key, basis, self.currency, self.tokens * 1_000, NOW)).unwrap();
        }
    }
}

pub(super) fn seed_computers(
    state: &SharedState,
    allowance: Option<&str>,
    computers: &[&str],
    paths: bool,
) {
    state.reconcile_budget_in_utc_for_test(NOW);
    state.ordered_write(|tx| {
        if let Some(allowance) = allowance {
            tx.execute("INSERT INTO vault_allowance_history VALUES(?1,'2025-01',?2,'usd',?3)", (KEY, allowance, AT)).unwrap();
        }
        // The same monthly plan on both computers costs ten million nanos for
        // the one active day. The two covered calls split that day's fee 1:3.
        let plan_start = CURRENT + DAY;
        tx.execute("INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,effective_to_ms)
            VALUES('fixture-account','anthropic','shared',31,'USD',2,'month',?1,?2)",
            (plan_start, plan_start + DAY)).unwrap();
        let history = serde_json::from_value(json!({
            "source":"fixture", "provider_id":"anthropic", "model_id":"sample-model",
            "fact_prefix":"rate.", "eras":[], "served_by_key":{"rate.input":[{
                "from_ms":0, "until_ms":null, "state":"value", "value":{
                    "state":"priced", "units":1000000000, "exponent":9, "currency":"USD",
                    "unit_provenance":{"kind":"stated"}
                }
            }]}
        })).unwrap();
        let fetched = rate_era::fetched(history, "anthropic", "sample-model", None).unwrap();
        rate_era::publish(tx, &fetched, 1).unwrap();
        for &name in computers {
            record_computer(tx, name, paths);
        }
        Ok(((), true))
    }).unwrap();
    refresh(state);
}

pub(super) fn seed_prior_usage(state: &SharedState) {
    state
        .ordered_write(|tx| {
            Call {
                id: "used-before-the-report".into(),
                at: CURRENT - HOUR,
                path: None,
                currency: "USD",
                tokens: 5_000,
                covered: false,
                allowance: true,
            }
            .record(tx);
            Ok(((), true))
        })
        .unwrap();
    refresh(state);
}

fn record_computer(tx: &Transaction<'_>, name: &str, paths: bool) {
    let local = name == "local";
    let fee_path = format!("/{name}/fee");
    for (id, at, path, currency, tokens, covered, allowance) in [
        (
            "previous",
            NOVEMBER + if local { 2 * HOUR } else { HOUR },
            None,
            "USD",
            2,
            false,
            false,
        ),
        (
            "first-day",
            CURRENT + HOUR,
            None,
            if local { "USD" } else { "EUR" },
            5,
            false,
            false,
        ),
        (
            "second-day",
            CURRENT + DAY + HOUR,
            None,
            "USD",
            4,
            false,
            false,
        ),
        (
            "allowance",
            AT,
            Some("/shared/allowance"),
            "USD",
            6_000,
            false,
            true,
        ),
        (
            "fee",
            AT + 1,
            Some(fee_path.as_str()),
            "USD",
            if local { 1 } else { 3 },
            true,
            false,
        ),
    ] {
        Call {
            id: format!("{name}-{id}"),
            at,
            path,
            currency,
            tokens,
            covered,
            allowance,
        }
        .record(tx);
    }
    if !local {
        Call {
            id: format!("{name}-first-day-usd"),
            at: CURRENT + HOUR + 1,
            path: None,
            currency: "USD",
            tokens: 1,
            covered: false,
            allowance: false,
        }
        .record(tx);
    }
    if paths {
        for (index, tokens) in (0..6).zip(11_000..11_006).chain([(6, 9_000)]) {
            let private_path = format!("/{name}/rank-{index}");
            Call {
                id: format!("{name}-rank-{index}"),
                at: AT + index,
                path: Some(if index == 6 { WINNER } else { &private_path }),
                currency: "USD",
                tokens,
                covered: false,
                allowance: false,
            }
            .record(tx);
        }
    }
}

fn refresh(state: &SharedState) {
    state
        .with_conn(|conn| {
            let mut summaries = SummaryMaintenance::default();
            for step in 0.. {
                assert!(step < 64, "fixture summaries did not drain");
                if !summaries.read_chunk(conn, NOW).unwrap() {
                    break;
                }
                let tx = conn.unchecked_transaction().unwrap();
                summaries.publish(&tx, NOW).unwrap();
                tx.commit().unwrap();
            }
            let tx = conn.unchecked_transaction().unwrap();
            ValuationMaintenance::prepare(&tx).unwrap();
            tx.commit().unwrap();
            let mut valuation = ValuationMaintenance::default();
            for step in 0.. {
                assert!(step < 64, "fixture valuations did not drain");
                if valuation.read_chunk(conn, NOW).unwrap() {
                    let tx = conn.unchecked_transaction().unwrap();
                    valuation.publish(&tx).unwrap();
                    tx.commit().unwrap();
                } else if !valuation.has_pending() {
                    break;
                }
            }
            Ok(())
        })
        .unwrap();
}

pub(super) async fn serve(peer: SharedState, request: Value) -> Value {
    tokio::task::spawn_blocking(move || dispatch_share_read(&peer, request))
        .await
        .unwrap()
        .unwrap()
}
