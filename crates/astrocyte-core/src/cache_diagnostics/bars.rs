use rusqlite::Connection;
use serde::Serialize;
use serde_json::{json, Value};

use super::{
    hydrate_recorded, hydrate_step_estimates, steps_window_from_store, CacheError, StepsQuery,
    StepsReply,
};
use crate::{rewrite_evidence as evidence, step_feed::bars};

#[derive(Debug, Serialize)]
pub struct BarsReply {
    harness: String,
    session: String,
    steps: Vec<Value>,
    earlier_steps: bool,
    undated_steps: u64,
}

/// Project the same history window as the full read, using only the facts
/// that fit a bar. Both the memory and the store path finish here.
pub fn bars_reply(
    conn: &Connection,
    mut reply: StepsReply,
    now_ms: i64,
) -> rusqlite::Result<BarsReply> {
    hydrate_recorded(conn, &reply.harness, &mut reply.steps)?;
    hydrate_step_estimates(conn, &mut reply.steps)?;
    let mut steps = Vec::with_capacity(reply.steps.len());
    let mut facts = evidence::BarFacts::new(conn, now_ms);
    for step in reply.steps {
        let (cause, version) = facts.read(&reply.harness, &step.step_ref)?;
        let mut bar = json!({
            "harness": reply.harness,
            "cursor": step.cursor,
            "step_ref": step.step_ref,
            "occurred_at_ms": step.occurred_at_ms,
            "prompt": step.prompt,
            "verdict": step.verdict,
        });
        if let Some(value) = step.cache_read {
            bar["cache_read"] = json!(value);
        }
        if !step.estimated.is_empty() {
            bar["estimated"] = json!(step.estimated);
        }
        if let Some(turn) = bars::turn(step.run_id.as_deref()) {
            bar["turn"] = json!(turn);
        }
        if bars::show_tiers(
            step.service_tier_applied.as_deref(),
            step.service_tier_served.as_deref(),
        ) {
            if let Some(level) = step.service_tier_applied {
                bar[bars::APPLIED] = json!(level);
            }
            if let Some(level) = step.service_tier_served {
                bar[bars::SERVED] = json!(level);
            }
        }
        if let Some(cause) = cause {
            bar["cause"] = json!(cause);
        }
        if let Some(version) = version.filter(|version| !version.is_null()) {
            bar["view_version"] = version;
        }
        steps.push(bar);
    }
    Ok(BarsReply {
        harness: reply.harness,
        session: reply.session,
        steps,
        earlier_steps: reply.earlier_steps,
        undated_steps: reply.undated_steps,
    })
}

pub fn bars_from_store(
    conn: &Connection,
    query: &StepsQuery,
    now_ms: i64,
) -> Result<BarsReply, CacheError> {
    Ok(bars_reply(
        conn,
        steps_window_from_store(conn, query)?,
        now_ms,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache_diagnostics::{steps_reply, Lead, StepRow};
    use crate::test_support::conn;
    use crate::usage_origin::Origin;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    #[test]
    fn step_bars_v2_history_reads_evidence_only_for_a_view_change() {
        let mut db = conn();
        let now = 2 * evidence::EVIDENCE_WINDOW_MS;
        let query = StepsQuery {
            producer: "pi".into(),
            session: "chat".into(),
            origin: Origin::CortexKit,
            limit: 1,
            after_cursor: None,
            before_cursor: None,
        };
        let reply = steps_reply(
            &query,
            vec![StepRow {
                cursor: 1,
                step_ref: "demo".into(),
                occurred_at_ms: now,
                input: Some(5_000),
                cache_read: Some(0),
                cache_write: None,
                output: None,
                reasoning: None,
                provider: None,
                model: None,
                finish: None,
                context_limit: None,
                request_body_len: None,
                several_turns: false,
            }],
            Lead::default(),
            true,
            0,
        );
        db.execute(
            "INSERT INTO step_evidence(harness,step_ref,recorded_at_ms,facts_json)
             VALUES ('pi','demo',?1,?2)",
            rusqlite::params![
                now,
                json!({"view_version":u64::MAX,"warm_up":true}).to_string()
            ],
        )
        .unwrap();
        let add_cause = |db: &Connection, cause| {
            db.execute(
                "INSERT INTO step_cause(harness,step_ref,cause) VALUES ('pi','demo',?1)",
                [cause],
            )
            .unwrap();
        };
        let deny_lookups = |db: &mut Connection, all_evidence| {
            db.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "step_digest",
                    ..
                } => Authorization::Deny,
                AuthAction::Read {
                    table_name: "step_evidence",
                    ..
                } if all_evidence => Authorization::Deny,
                _ => Authorization::Allow,
            }))
            .unwrap();
        };
        add_cause(&db, "cache_expired");
        deny_lookups(&mut db, true);
        let no_view = bars_reply(&db, reply.clone(), now).unwrap();
        assert_eq!(no_view.steps[0]["cause"], "cache_expired");
        assert!(no_view.steps[0].get("view_version").is_none());

        add_cause(&db, "view_changed");
        deny_lookups(&mut db, false);
        let boundary = now + evidence::EVIDENCE_WINDOW_MS;
        let with_view = bars_reply(&db, reply.clone(), boundary).unwrap();
        assert_eq!(with_view.steps[0]["cause"], "view_changed");
        assert_eq!(with_view.steps[0]["view_version"], u64::MAX);
        assert!(with_view.steps[0].get("warm_up").is_none());
        let expired = bars_reply(&db, reply, boundary + 1).unwrap();
        assert_eq!(expired.steps[0]["cause"], "view_changed");
        assert!(expired.steps[0].get("view_version").is_none());
    }
}
