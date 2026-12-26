use super::RunnerKind;
use crate::app_rules::{App, ChatReference};
use crate::report::ReportError;
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

const MODEL_RUNNER_CHAT: &str = match App::ModelRunner.rules().chat {
    Some(ChatReference::ModelRunner(name)) => name,
    _ => panic!("Model Runner must have its own chat reference name"),
};

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Chat {
    harness: String,
    session: String,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct References {
    #[serde(skip_serializing_if = "Option::is_none")]
    chat: Option<Chat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    system_mid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_mid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_reply_mid: Option<String>,
}

impl References {
    fn from_body(runner: &RunnerKind, body: &[u8], header_session: Option<String>) -> Self {
        let Ok(body) = serde_json::from_slice::<Value>(body) else {
            return Self::default();
        };
        let text = |field: &str| body.get(field).and_then(Value::as_str).map(str::to_owned);
        match runner {
            RunnerKind::Broca => Self {
                chat: text("session").or(header_session).map(|session| Chat {
                    harness: MODEL_RUNNER_CHAT.into(),
                    session,
                }),
                system_mid: text("system_mid"),
                start_mid: text("start_mid"),
                first_reply_mid: None,
            },
            // Only hosts whose chats an app can open by (harness, session) get
            // a chat reference. Antigravity's `session` is the session the app
            // opens (`alfonso:bg_…`), not Google's own conversation id, which
            // the payer row carries as `host_session`.
            RunnerKind::Thalamus => Self {
                chat: text("harness")
                    .filter(|harness| {
                        App::ALL.iter().any(|app| {
                            matches!(app.rules().chat, Some(ChatReference::Thalamus(name)) if name == harness.as_str())
                        })
                    })
                    .zip(text("session"))
                    .map(|(harness, session)| Chat { harness, session }),
                system_mid: None,
                start_mid: text("start_message"),
                first_reply_mid: text("first_reply"),
            },
        }
    }

    pub(super) fn read(
        conn: &Connection,
        runner: &RunnerKind,
        atom_id: &str,
    ) -> Result<Self, ReportError> {
        let mut stmt = conn.prepare_cached(match runner {
            RunnerKind::Broca => {
                "SELECT body,session FROM run_event
                 WHERE runner='broca' AND run_id=?1 AND kind='started'"
            }
            RunnerKind::Thalamus => {
                "SELECT body,NULL FROM run_event
                 WHERE runner='thalamus' AND turn_id=?1 AND kind='ended'"
            }
        })?;
        let mut rows = stmt.query([atom_id])?;
        let decode = |row: &rusqlite::Row<'_>| -> rusqlite::Result<Self> {
            let body: Vec<u8> = row.get(0)?;
            Ok(Self::from_body(runner, &body, row.get(1)?))
        };
        let mut refs = rows.next()?.map(decode).transpose()?.unwrap_or_default();
        // Distinct lifecycle events can state different references. Keep only
        // fields they agree on, rather than picking an event by its timestamp.
        while let Some(row) = rows.next()? {
            let other = decode(row)?;
            agree(&mut refs.chat, other.chat);
            agree(&mut refs.system_mid, other.system_mid);
            agree(&mut refs.start_mid, other.start_mid);
            agree(&mut refs.first_reply_mid, other.first_reply_mid);
        }
        if matches!(runner, RunnerKind::Broca) {
            refs.first_reply_mid = broca_first_reply(conn, atom_id)?;
        }
        Ok(refs)
    }
}

fn agree<T: Eq>(reference: &mut Option<T>, other: Option<T>) {
    if *reference != other {
        *reference = None;
    }
}

fn broca_first_reply(conn: &Connection, run_id: &str) -> rusqlite::Result<Option<String>> {
    // Attempts without a stored reply cannot supply the first assistant entry.
    // One attempt may report usage for several models. Their stored message
    // IDs must agree before the earliest attempt can supply an exact link.
    Ok(conn
        .prepare_cached(concat!(
            "SELECT CASE WHEN min(m.message_id)=max(m.message_id) THEN min(m.message_id) END
             FROM usage_event e INDEXED BY usage_event_run_time
             CROSS JOIN broca_attempt_detail a ON a.event_key=e.event_key
             CROSS JOIN step_message m ON m.event_key=e.event_key
             WHERE e.run_ref=?1 AND e.producer='",
            app_sql!(producer ModelRunner),
            "'\n             GROUP BY a.step_id,a.attempt ORDER BY a.step_id,a.attempt LIMIT 1",
        ))?
        .query_row([run_id], |row| row.get(0))
        .optional()?
        .flatten())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn execution_chat_links_use_runner_specific_harness_names() {
        for (harness, linked) in [
            ("claude-code", true),
            ("codex", false),
            ("opencode", false),
            ("opencode-v2", false),
            ("opencode2", true),
            ("pi", true),
            ("gemini", false),
            ("goose", false),
            ("omp", false),
            ("kimi", false),
            ("antigravity", true),
            ("broca", false),
            ("thalamus-harness", false),
            ("unknown-app", false),
        ] {
            let body = serde_json::to_vec(&json!({
                "harness": harness, "session": "app-session", "host_session": "host-session",
                "system_mid": "runner-system", "start_mid": "runner-start",
                "start_message": "host-start", "first_reply": "host-reply"
            }))
            .unwrap();
            let refs = References::from_body(&RunnerKind::Thalamus, &body, Some("header".into()));
            let mut expected = json!({"start_mid": "host-start", "first_reply_mid": "host-reply"});
            if linked {
                expected["chat"] = json!({"harness": harness, "session": "app-session"});
            }
            assert_eq!(serde_json::to_value(refs).unwrap(), expected, "{harness}");
            let runner = References::from_body(&RunnerKind::Broca, &body, Some("header".into()));
            assert_eq!(
                serde_json::to_value(runner).unwrap(),
                json!({"chat": {"harness": "broca", "session": "app-session"},
                    "system_mid": "runner-system", "start_mid": "runner-start"})
            );
        }
        let body = br#"{"harness":"pi"}"#;
        let host = References::from_body(&RunnerKind::Thalamus, body, Some("header".into()));
        let runner = References::from_body(&RunnerKind::Broca, body, Some("header".into()));
        assert_eq!(serde_json::to_value(host).unwrap(), json!({}));
        assert_eq!(
            serde_json::to_value(runner).unwrap(),
            json!({"chat": {"harness": "broca", "session": "header"}})
        );
    }
}
