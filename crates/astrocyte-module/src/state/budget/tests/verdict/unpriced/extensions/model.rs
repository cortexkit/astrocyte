use super::*;

const GRACE: i64 = 120_000;

struct Report {
    event: String,
    priced: Option<i64>,
}

struct ModelHold {
    id: String,
    // Usage reports name the first grant's request ID. Later grants have step IDs.
    grants: Vec<(String, Option<i64>)>,
    idle_deadline: i64,
    release_deadline: Option<i64>,
    report: Option<Report>,
    // Estimates of an expired hold that was asked for again. They only cover the price
    // of a call that belongs to it.
    lapsed: i64,
}

impl ModelHold {
    fn deadline(&self) -> i64 {
        self.idle_deadline
            .min(self.release_deadline.unwrap_or(i64::MAX))
    }

    fn estimates(&self) -> i64 {
        let estimates = self.grants.iter().filter_map(|(_, estimate)| *estimate);
        estimates.sum()
    }

    fn reservation(&self) -> i64 {
        let total = self.estimates();
        (self.lapsed + total - self.priced().unwrap_or_default()).clamp(0, total)
    }

    /// Without a reported call, a repeat after the hold's end is a new question. So is
    /// that of a placement that was given back.
    fn repeated(&mut self, grant: usize, now: i64) -> bool {
        let given_back = grant == 0 && self.release_deadline.is_some();
        if self.report.is_some() || (now < self.deadline() && !given_back) {
            return false;
        }
        if grant == 0 {
            self.lapsed = if given_back {
                0
            } else {
                self.lapsed + self.estimates()
            };
            self.grants.truncate(1);
        } else {
            self.lapsed += self.grants[grant].1.unwrap_or_default();
        }
        self.release_deadline = None;
        self.idle_deadline = now + IDLE;
        true
    }

    fn priced(&self) -> Option<i64> {
        self.report.as_ref().and_then(|report| report.priced)
    }

    fn assert_reply(&self, reply: &Value) {
        assert_eq!(hold(reply), self.id);
        assert_eq!(reply["hold_expires_at_ms"], self.deadline());
    }
}

fn assert_totals(state: &SharedState, model: &[ModelHold], now: i64) {
    let (mut priced, mut held, mut estimated, mut unknown) = (0, 0, 0, 0);
    for run in model {
        priced += run.priced().unwrap_or_default();
        if now < run.deadline() {
            held += run.reservation();
        } else if run.priced().is_none() {
            if run.report.is_some() {
                estimated += run.reservation();
            }
            if (run.report.is_some() || run.release_deadline.is_none())
                && run.grants.iter().any(|(_, estimate)| estimate.is_none())
            {
                unknown += 1;
            }
        }
    }
    let status = status(state, now);
    assert_eq!(
        status["unknown_cost_requests"].as_i64().unwrap_or_default(),
        unknown
    );
    for period in ["day", "month"] {
        let row = &status["overall"][period];
        assert_eq!(row["priced_nanos"], priced, "{period} at {now}");
        assert_eq!(row["held_nanos"], held, "{period} at {now}");
        assert_eq!(row["estimated_nanos"], estimated, "{period} at {now}");
    }
}

#[test]
fn budget_unpriced_extension_random_sequences_follow_the_hold_model() {
    let state = five_dollar_limit("refuse", 0);
    let mut model = Vec::<ModelHold>::new();
    let mut now = NOW;
    // Fixed seed for reproducibility. Use the high bits rather than the low
    // bits, which repeat on a shorter cycle in this generator.
    let mut seed = 0xfe82_b2a2_f231_8c95_u64;
    let mut draws = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        seed >> 32
    };
    let mut exercised = [0; 8];
    for n in 0..96 {
        now += 1;
        let action = if model.is_empty() {
            0
        } else {
            usize::try_from(draws() % 8).unwrap()
        };
        exercised[action] += 1;
        let request_id = format!("request-{n}");
        if action == 0 {
            let estimate = (draws() & 1 == 0).then_some(100);
            let params =
                estimate.map_or_else(|| unpriced(&request_id), |n| with_estimate(&request_id, n));
            let reply = verdict(&state, params, now);
            let run = ModelHold {
                id: hold(&reply).to_owned(),
                grants: vec![(request_id, estimate)],
                idle_deadline: now + IDLE,
                release_deadline: None,
                report: None,
                lapsed: 0,
            };
            run.assert_reply(&reply);
            model.push(run);
        } else {
            let index = usize::try_from(draws()).unwrap() % model.len();
            let run = &mut model[index];
            match action {
                1 | 2 => {
                    let estimate = (action == 1).then_some(100);
                    let before = run.reservation();
                    let reply = verdict(&state, step(&request_id, &run.id, estimate), now);
                    run.grants.push((request_id, estimate));
                    run.release_deadline = None;
                    run.idle_deadline = now + IDLE;
                    run.assert_reply(&reply);
                    if estimate.is_none() {
                        assert_eq!(run.reservation(), before);
                    }
                }
                3 => {
                    let index = usize::try_from(draws()).unwrap() % run.grants.len();
                    let (id, estimate) = &run.grants[index];
                    let params = if index == 0 {
                        estimate.map_or_else(|| unpriced(id), |n| with_estimate(id, n))
                    } else {
                        step(id, &run.id, *estimate)
                    };
                    let reply = verdict(&state, params, now);
                    if run.repeated(index, now) && index == 0 {
                        assert_ne!(hold(&reply), run.id);
                        run.id = hold(&reply).to_owned();
                    }
                    run.assert_reply(&reply);
                }
                4 => {
                    let released = dispatch_with_clock(
                        &state,
                        OP_BUDGET_RELEASE,
                        json!({"hold_id":run.id}),
                        || now,
                    )
                    .unwrap();
                    assert_eq!(released["released"], true);
                    if now < run.deadline() && run.release_deadline.is_none() {
                        run.release_deadline = Some(now + GRACE);
                    }
                }
                5 => now = now.max(run.deadline()),
                6 if run.priced().is_none() => {
                    if let Some(report) = &mut run.report {
                        let amount = i64::try_from(draws() % 250).unwrap() + 1;
                        price_amount(&state, &report.event, amount);
                        report.priced = Some(amount);
                    } else {
                        run.report = Some(Report {
                            event: report(&state, &run.grants[0].0, now),
                            priced: None,
                        });
                    }
                    state.reconcile_budget_at(now, zone("UTC"));
                }
                7 => {
                    let before = status(&state, now)["overall"]["day"]["held_nanos"].clone();
                    state.flush_budget_mirror().unwrap();
                    state.reload_budget().unwrap();
                    assert_eq!(status(&state, now)["overall"]["day"]["held_nanos"], before);
                }
                _ => {}
            }
        }
        assert_totals(&state, &model, now);
    }
    assert!(exercised.iter().all(|count| *count > 0), "{exercised:?}");
}
