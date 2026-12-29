//! The request/reply adapter between Astrocyte operations and the serve helper.

use crate::ops;
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::json;
use subc_client_rs::HandlerOutcome;
use subc_protocol::ErrorBody;

pub(crate) const BODY_LIMIT: usize =
    subc_protocol::MAX_DELIVERED_FRAME_LEN - subc_protocol::HEADER_LEN;
const OVERSIZE_MESSAGE: &str = "Read reply exceeds the frame limit; narrow the request";

pub fn from_dispatch(method: &str, outcome: ops::OpResult) -> HandlerOutcome {
    match outcome {
        Ok(result) => match encode(&result) {
            Ok(body) => HandlerOutcome::Response(body),
            Err(error) => {
                tracing::error!(target: "astrocyte", method, %error,
                    "route reply could not be encoded");
                HandlerOutcome::Error {
                    code: "internal".into(),
                    message: "request could not be completed".into(),
                }
            }
        },
        Err((code, field))
            if ops::is_budget_operation(method) && code == cortexkit_role_budget::MALFORMED =>
        {
            budget_malformed(&field)
        }
        Err((code, message)) => HandlerOutcome::Error { code, message },
    }
}

/// The body of a successful reply. It borrows `result`: `json!` would copy the
/// whole reply into a second tree first.
#[derive(Serialize)]
struct Reply<'a, T: Serialize> {
    result: &'a T,
}

fn encode(result: &impl Serialize) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&Reply { result })
}

#[derive(Debug)]
pub(crate) struct OversizeRead {
    reply_bytes: usize,
    limit_bytes: usize,
}

impl OversizeRead {
    fn new(reply_bytes: usize, limit_bytes: usize) -> Option<Self> {
        (reply_bytes > limit_bytes).then_some(Self {
            reply_bytes,
            limit_bytes,
        })
    }

    pub(crate) fn into_outcome(self, rows: Option<usize>) -> HandlerOutcome {
        let mut detail = json!({"reply_bytes":self.reply_bytes,"limit_bytes":self.limit_bytes});
        if let Some(rows) = rows {
            detail["rows"] = json!(rows);
        }
        HandlerOutcome::ErrorWithDetail {
            code: "reply_too_large".into(),
            message: OVERSIZE_MESSAGE.into(),
            detail,
        }
    }
}

/// Count the full encoded reply without copying a new share into JSON values.
pub(crate) fn preflight_read_reply(
    result: &impl Serialize,
) -> serde_json::Result<Option<OversizeRead>> {
    Ok(OversizeRead::new(
        encoded_len(&Reply { result })?,
        BODY_LIMIT,
    ))
}

pub(crate) fn encoded_len(value: &impl Serialize) -> serde_json::Result<usize> {
    #[derive(Default)]
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(buf.len())
                .ok_or_else(|| std::io::Error::other("JSON byte count overflow"))?;
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut count = Count::default();
    serde_json::to_writer(&mut count, value)?;
    Ok(count.0)
}

pub fn budget_malformed(field: &str) -> HandlerOutcome {
    HandlerOutcome::ErrorWithDetail {
        code: cortexkit_role_budget::MALFORMED.into(),
        message: "Malformed budget request".into(),
        detail: json!({"field": field}),
    }
}

pub fn finish(method: &str, outcome: HandlerOutcome) -> HandlerOutcome {
    let outcome = finish_with_limit(method, outcome, BODY_LIMIT);
    add_read_cause(method, outcome, BODY_LIMIT)
}

// Causes are optional. Never lose the original error or its recovery fields
// just because the extra detail would push it over the frame limit.
fn add_read_cause(method: &str, outcome: HandlerOutcome, limit: usize) -> HandlerOutcome {
    let (code, message, original) = match &outcome {
        HandlerOutcome::Error { code, message } => (code, message, None),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } if detail.is_object() && detail.get("causes").is_none() => (code, message, Some(detail)),
        _ => return outcome,
    };
    let Some(problem) = crate::causes::Problem::read(method, code) else {
        return outcome;
    };
    let causes = cortexkit_causes::Causes::from(problem.cause());
    let detail = causes.add_to_detail(original.cloned());
    let enriched = ErrorBody::new(code, message).with_detail(detail.clone());
    if error_len(enriched).is_none_or(|bytes| bytes > limit) {
        return outcome;
    }
    HandlerOutcome::ErrorWithDetail {
        code: code.clone(),
        message: message.clone(),
        detail,
    }
}

pub(crate) fn finish_with_limit(
    method: &str,
    outcome: HandlerOutcome,
    limit_bytes: usize,
) -> HandlerOutcome {
    if !ops::PUBLIC_OPERATION_NAMES.contains(&method)
        || ops::LEDGER_WRITE_OPERATIONS.contains(&method)
        || matches!(
            method,
            ops::OP_STEPS_SUBSCRIBE | ops::OP_RUNS_SUBSCRIBE | ops::OP_LIMITS_SUBSCRIBE
        )
    {
        return outcome;
    }

    // The serve helper forwards Response bytes as-is. For an Error it encodes
    // ErrorBody itself; use the same type and encoder to count those bytes.
    let reply_bytes = match &outcome {
        HandlerOutcome::Response(body) => Some(body.len()),
        HandlerOutcome::Error { code, message } => error_len(ErrorBody::new(code, message)),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => error_len(ErrorBody::new(code, message).with_detail(detail.clone())),
        HandlerOutcome::Streamed => None,
    };
    let Some(oversize) = reply_bytes.and_then(|bytes| OversizeRead::new(bytes, limit_bytes)) else {
        return outcome;
    };

    let rows = if let HandlerOutcome::Response(body) = outcome {
        // Only oversized replies need to be inspected. Skip row contents
        // rather than allocating a second copy of the report.
        serde_json::from_slice::<Envelope>(&body)
            .ok()
            .and_then(|envelope| envelope.result.rows.map(|rows| rows.len()))
    } else {
        None
    };
    oversize.into_outcome(rows)
}

fn error_len(error: ErrorBody) -> Option<usize> {
    serde_json::to_vec(&error).ok().map(|body| body.len())
}

#[derive(Deserialize)]
struct Envelope {
    result: Rows,
}

#[derive(Deserialize)]
struct Rows {
    rows: Option<Vec<IgnoredAny>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translation_keeps_the_cursor_even_when_only_the_original_error_fits() {
        let detail = json!({"through":"c7"});
        let error = ErrorBody::new("cursor_expired", "expired").with_detail(detail.clone());
        let original_len = error_len(error).unwrap();
        let reply = |limit| {
            add_read_cause(
                ops::OP_STEPS_READ,
                HandlerOutcome::ErrorWithDetail {
                    code: "cursor_expired".into(),
                    message: "expired".into(),
                    detail: detail.clone(),
                },
                limit,
            )
        };
        let HandlerOutcome::ErrorWithDetail { detail: full, .. } = reply(BODY_LIMIT) else {
            panic!()
        };
        assert_eq!(full["through"], "c7");
        assert_eq!(full["causes"][0]["code"], "step_position_expired");
        let size = error_len(ErrorBody::new("cursor_expired", "expired").with_detail(full.clone()))
            .unwrap();
        assert!(size > original_len);
        for (limit, expected) in [(original_len, &detail), (size - 1, &detail), (size, &full)] {
            let HandlerOutcome::ErrorWithDetail { detail: actual, .. } = reply(limit) else {
                panic!()
            };
            assert_eq!(&actual, expected);
        }
    }

    #[test]
    fn read_causes_are_more_specific_than_the_error_code() {
        let list = crate::causes::list();
        list.check().unwrap();
        let original = || HandlerOutcome::ErrorWithDetail {
            code: "not_found".into(),
            message: "unchanged".into(),
            detail: json!({"existing":42}),
        };
        for (method, expected) in [
            (ops::OP_RUNS_DETAIL, "run_not_found"),
            (ops::OP_CHARGE_EXPLAIN, "call_not_found"),
        ] {
            let HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } = finish(method, original())
            else {
                panic!("lost error")
            };
            assert_eq!(code, "not_found");
            assert_eq!(message, "unchanged");
            assert_eq!(
                detail,
                json!({"existing":42,"causes":[{"code":expected,"group":"not_found"}]})
            );
            let causes = cortexkit_causes::Causes::from_detail(&detail).unwrap();
            list.allows(causes.first()).unwrap();
        }
        for method in [ops::OP_VERDICT, ops::OP_EVENT_INGEST, ops::OP_SHARE_READ] {
            let HandlerOutcome::ErrorWithDetail { detail, .. } = finish(method, original()) else {
                panic!("lost detail")
            };
            assert_eq!(detail, json!({"existing":42}));
        }
    }

    #[test]
    fn read_reply_uses_exact_body_size_and_keeps_refusal_code() {
        let method = ops::OP_REPORT;
        let result = json!({"rows": [{"model": "µ\nquoted\""}, {"model": null}]});
        let body = serde_json::to_vec(&json!({"result": result})).unwrap();
        let reply = || from_dispatch(method, Ok(result.clone()));
        for limit in [body.len() + 1, body.len()] {
            let HandlerOutcome::Response(actual) = finish_with_limit(method, reply(), limit) else {
                panic!("a reply at or under the limit must fit");
            };
            assert_eq!(actual, body);
        }
        let limit = body.len() - 1;
        let HandlerOutcome::ErrorWithDetail { code, detail, .. } =
            finish_with_limit(method, reply(), limit)
        else {
            panic!("a read reply one byte over the limit must be refused");
        };
        assert_eq!(code, "reply_too_large");
        assert_eq!(
            detail,
            json!({"reply_bytes": body.len(), "limit_bytes": limit, "rows": 2})
        );
    }

    #[test]
    fn shared_credit_share_preflight_counts_the_result_envelope_and_escapes() {
        // The result wrapper, string quotes and escaped newline take 15 bytes.
        let mut result = "x".repeat(BODY_LIMIT - 15);
        result.push('\n');
        assert_eq!(encode(&result).unwrap().len(), BODY_LIMIT);
        assert!(preflight_read_reply(&result).unwrap().is_none());
        result.push_str("more");
        let oversize = preflight_read_reply(&result).unwrap().unwrap();
        assert_eq!(oversize.reply_bytes, BODY_LIMIT + 4);
        assert_eq!(oversize.limit_bytes, BODY_LIMIT);
    }

    /// Serializes as the name of the serializer that it is given.
    struct NamesItsSerializer;

    impl Serialize for NamesItsSerializer {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(std::any::type_name::<S>())
        }
    }

    /// `json!` would turn the result into a second tree, with serde_json's
    /// serializer for values, before anything is written.
    #[test]
    fn a_reply_is_written_from_the_result_without_a_copy_of_it() {
        let body = String::from_utf8(encode(&NamesItsSerializer).unwrap()).unwrap();
        assert!(body.starts_with(r#"{"result":"#), "{body}");
        assert!(body.contains("serde_json::ser::Serializer"), "{body}");
        assert!(!body.contains("value::ser"), "{body}");
    }

    #[test]
    fn read_reply_bounds_special_unary_reads_but_not_writes_or_watches() {
        let refusal = ErrorBody::new("malformed", "\"escaped\"").with_detail(json!({"error": "µ"}));
        let bytes = serde_json::to_vec(&refusal).unwrap().len();
        let reply = || HandlerOutcome::ErrorWithDetail {
            code: refusal.code.clone(),
            message: refusal.message.clone(),
            detail: refusal.detail.clone().unwrap(),
        };
        for method in [
            ops::OP_STEPS_READ,
            ops::OP_WATERMARK_GET,
            ops::OP_QUOTA_HISTORY,
            ops::OP_VERDICT,
        ] {
            let HandlerOutcome::ErrorWithDetail { code, detail, .. } =
                finish_with_limit(method, reply(), bytes - 1)
            else {
                panic!("expected a sized refusal for {method}");
            };
            assert_eq!(code, "reply_too_large");
            assert_eq!(
                detail,
                json!({"reply_bytes": bytes, "limit_bytes": bytes - 1})
            );
        }
        for method in [
            ops::OP_EVENT_INGEST,
            ops::OP_STEPS_SUBSCRIBE,
            ops::OP_RUNS_SUBSCRIBE,
            ops::OP_LIMITS_SUBSCRIBE,
        ] {
            let HandlerOutcome::ErrorWithDetail { code, .. } =
                finish_with_limit(method, reply(), bytes - 1)
            else {
                panic!("expected original refusal for {method}");
            };
            assert_eq!(code, "malformed");
        }
    }
}
