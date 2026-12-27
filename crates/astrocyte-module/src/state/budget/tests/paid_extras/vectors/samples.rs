use super::*;
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, path::Path};

fn exchange(state: &SharedState, method: &str, params: Value) -> Value {
    let reply = read(state, method, params.clone(), NOW);
    json!({"request":{"method":method,"params":params},"reply":{"result":reply}})
}

fn result(sample: &Value) -> &Value {
    &sample["reply"]["result"]
}

pub(super) fn collect(state: &SharedState, fleet: bool) -> BTreeMap<&'static str, Value> {
    let report = |grouping: &[&str]| {
        let mut params = json!({"grain":"range","timezone":"UTC","grouping":grouping,
            "from_ms":START,"to_ms":END});
        if fleet {
            params["computers"] = json!("fleet");
        }
        exchange(state, OP_REPORT, params)
    };
    let mut list = json!({"v":2,"from_ms":START,"to_ms":END});
    if fleet {
        list["computers"] = json!("fleet");
    }
    let mut budget = exchange(state, OP_LIMITS_STATUS, json!({}));
    let token = &mut budget["reply"]["result"]["status_revision"];
    assert!(token.is_u64());
    *token = json!(NOW);
    let mut out = BTreeMap::from([
        ("spend-report.json", report(&["model"])),
        ("attributed-report.json", report(&["alfonso", "model"])),
        ("runs-list.json", exchange(state, OP_RUNS_LIST, list)),
        ("budget-status.json", budget),
    ]);
    if !fleet {
        let key = json!({"computer":OWN,"kind":"run","id":{"runner":"broca","run_id":"mixed"}});
        out.insert(
            "runs-rows.json",
            exchange(
                state,
                OP_RUNS_ROWS,
                json!({"v":2,"keys":[key],"from_ms":START,"to_ms":END}),
            ),
        );
        out.insert(
            "runs-detail.json",
            exchange(
                state,
                OP_RUNS_DETAIL,
                json!({"v":2,"key":key,"from_ms":TODAY,"to_ms":END}),
            ),
        );
    }
    out
}

fn currency_total<'a>(totals: &'a Value, currency: Option<&str>) -> &'a Value {
    totals
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["currency"].as_str() == currency)
        .unwrap_or_else(|| panic!("missing {currency:?} in {totals}"))
}

pub(super) fn check(values: &BTreeMap<&str, Value>, report_peer: bool, budget_peer: bool) {
    let usd = if report_peer {
        extras(226_000_000, 102_000_000, 8, 4, 1)
    } else {
        extras(179_000_000, 102_000_000, 7, 4, 1)
    };
    let unknown = if report_peer {
        extras(0, 0, 3, 1, 2)
    } else {
        extras(0, 0, 2, 1, 1)
    };
    let month = if budget_peer {
        extras(226_000_000, 102_000_000, 11, 5, 3)
    } else {
        extras(179_000_000, 102_000_000, 9, 5, 2)
    };
    let day = if budget_peer {
        extras(213_000_000, 102_000_000, 10, 5, 3)
    } else {
        extras(166_000_000, 102_000_000, 8, 5, 2)
    };
    for name in ["spend-report.json", "attributed-report.json"] {
        let report = result(&values[name]);
        let totals = &report["totals"];
        assert_eq!(currency_total(totals, Some("USD"))["paid_extras"], usd);
        assert_eq!(
            currency_total(totals, Some("USD"))["total_nanos"],
            if report_peer {
                212_000_000
            } else {
                165_000_000
            }
        );
        assert_eq!(currency_total(totals, None)["paid_extras"], unknown);
        assert_eq!(
            currency_total(totals, Some("EUR"))["paid_extras"],
            extras(43_000_000, 43_000_000, 1, 1, 0)
        );
        let adjusted = report["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["model"] == "adjusted" && row["currency"] == "USD")
            .unwrap();
        assert_eq!(adjusted["paid_extras"], extras(41_000_000, 0, 1, 0, 0));
        assert_eq!(adjusted["total_nanos"], -4_000_000);
        if name == "attributed-report.json" {
            assert_eq!(adjusted["alfonso"], AGENT);
        }
        if report_peer {
            for (id, subset) in [
                (OWN, extras(179_000_000, 102_000_000, 7, 4, 1)),
                (PEER, extras(47_000_000, 0, 1, 0, 0)),
            ] {
                let computer = report["computers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["computer"] == id)
                    .unwrap();
                assert_eq!(
                    currency_total(&computer["totals"], Some("USD"))["paid_extras"],
                    subset
                );
            }
        }
    }

    let runs = result(&values["runs-list.json"]);
    if report_peer {
        assert_eq!(
            runs["totals"]["paid_extras"],
            extras(226_000_000, 102_000_000, 11, 5, 3)
        );
        assert_eq!(
            runs["totals"]["earlier_calls"][0]["paid_extras"],
            extras(0, 0, 1, 0, 1)
        );
    } else {
        assert_eq!(
            runs["totals"]["paid_extras"],
            extras(179_000_000, 102_000_000, 9, 5, 2)
        );
    }
    if let Some(detail) = values.get("runs-detail.json") {
        check_runs(runs, result(&values["runs-rows.json"]), result(detail));
    }

    let status = result(&values["budget-status.json"]);
    for row in [
        &status["overall"],
        &status["alfonso"][AGENT],
        &status["project"][PROJECT],
        &status["sign_in"][SIGN_IN],
    ] {
        for (period, sum, local) in [
            ("day", &day, extras(166_000_000, 102_000_000, 8, 5, 2)),
            ("month", &month, extras(179_000_000, 102_000_000, 9, 5, 2)),
        ] {
            assert_eq!(row[period]["paid_extras"], *sum, "{row}");
            assert_eq!(row[period]["by_computer"][OWN]["paid_extras"], local);
            assert_eq!(row[period]["estimated_nanos"], 59_000_000, "{row}");
            assert_eq!(row[period]["held_nanos"], 0);
            let local_priced = if period == "day" {
                197_000_000
            } else {
                210_000_000
            };
            assert_eq!(
                row[period]["priced_nanos"],
                local_priced + if budget_peer { 47_000_000 } else { 0 },
                "{row}"
            );
            if budget_peer {
                assert_eq!(
                    row[period]["by_computer"][PEER]["paid_extras"],
                    extras(47_000_000, 0, 2, 0, 1)
                );
            }
        }
    }
}

fn check_runs(runs: &Value, refreshed: &Value, detail: &Value) {
    let mixed = &runs["rows"][0];
    assert_eq!(refreshed["totals"], runs["totals"]);
    assert_eq!(refreshed["rows"][0], *mixed);
    for row in [mixed, &detail["row"]] {
        assert_eq!(
            row["whole"]["paid_extras"],
            extras(179_000_000, 102_000_000, 9, 5, 2)
        );
        let model = row["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|model| model["model"] == "mixed")
            .unwrap();
        assert_eq!(
            model["whole"]["paid_extras"],
            extras(138_000_000, 102_000_000, 8, 5, 2)
        );
    }
    let row = &detail["row"];
    assert_eq!(
        row["range"]["paid_extras"],
        extras(166_000_000, 102_000_000, 8, 5, 2)
    );
    let model = row["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["model"] == "mixed")
        .unwrap();
    assert_eq!(
        model["range"]["paid_extras"],
        extras(125_000_000, 102_000_000, 7, 5, 2)
    );

    let items = detail["items"].as_array().unwrap();
    assert_eq!(items.len(), 13);
    for (minute, payer, price) in [
        (-600, false, false),
        (-111, true, false),
        (-110, false, true),
        (-109, true, true),
        (-107, true, false),
        (-106, false, true),
        (-105, false, false),
        (-104, true, true),
        (-103, false, false),
        (-102, false, false),
    ] {
        let item = items
            .iter()
            .find(|item| item["occurred_at_ms"] == NOW + minute * MINUTE)
            .unwrap();
        assert_eq!(
            item["paid_extra"],
            json!({"payer_is_estimated":payer,"price_is_estimated":price})
        );
    }
    for minute in [-108, -101, -65] {
        let item = items
            .iter()
            .find(|item| item["occurred_at_ms"] == NOW + minute * MINUTE)
            .unwrap();
        assert!(item.get("paid_extra").is_none(), "{item}");
    }
}

pub(super) fn stripped(mut value: Value) -> Value {
    fn remove(value: &mut Value) {
        match value {
            Value::Object(object) => {
                object.remove("paid_extras");
                object.remove("paid_extra");
                object.values_mut().for_each(remove);
            }
            Value::Array(values) => values.iter_mut().for_each(remove),
            _ => {}
        }
    }
    remove(&mut value);
    value
}

pub(super) fn same(left: &Value, right: &Value, path: &str) {
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            assert!(
                a.keys().eq(b.keys()),
                "{path}: {:?} != {:?}",
                a.keys(),
                b.keys()
            );
            for (key, value) in a {
                same(value, &b[key], &format!("{path}/{key}"));
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            assert_eq!(a.len(), b.len(), "{path}");
            for (index, (a, b)) in a.iter().zip(b).enumerate() {
                same(a, b, &format!("{path}/{index}"));
            }
        }
        _ => assert_eq!(left, right, "{path}"),
    }
}

pub(super) fn pin(samples: BTreeMap<&str, Value>) {
    let dir = Path::new(DIR);
    let export = std::env::var_os("ASTROCYTE_EXPORT_PAID_EXTRAS_VECTORS");
    let check = |file: &str, bytes: &[u8]| {
        if let Some(path) = &export {
            std::fs::write(Path::new(path).join(file), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(file)).unwrap(), bytes, "{file}");
        }
    };
    let mut hashes = String::new();
    let mut hash = |file, bytes: &[u8]| {
        writeln!(hashes, "{:x}  {file}", Sha256::digest(bytes)).unwrap();
    };
    for doc in ["README.md", "SOURCE.md"] {
        hash(doc, &std::fs::read(dir.join(doc)).unwrap());
    }
    hash("ledger.json", LEDGER);
    for (name, sample) in samples {
        let mut bytes = serde_json::to_vec(&sample).unwrap();
        bytes.push(b'\n');
        hash(name, &bytes);
        check(name, &bytes);
    }
    check("SHA256SUMS", hashes.as_bytes());
}
