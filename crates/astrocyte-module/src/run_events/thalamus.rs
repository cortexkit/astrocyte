use super::{header, CachedRoute, Kind, PeerAccess, RouteError, RunEvent, Runner};
use cortexkit_bus_trait::ContentDigest;
use serde::Deserialize;
use serde_json::json;

pub(super) const MODULE: &str = "thalamus-harness";

pub(super) struct ThalamusFetcher(CachedRoute);

impl ThalamusFetcher {
    pub(super) fn new(access: Option<PeerAccess>) -> Self {
        Self(CachedRoute::new(access, MODULE))
    }

    pub(super) async fn fetch<'a>(
        &self,
        message: &'a async_nats::jetstream::Message,
        kind: Kind,
    ) -> Result<Turn<'a>, &'static str> {
        let claim = TurnClaim::decode(message, kind)?;
        let name = event_name(kind);
        let params = json!({"event_key":claim.key,"event_name":name,"version":1});
        let reply = self
            .0
            .request("events_get", params)
            .await
            .map_err(reply_error)?;
        decode_reply(&reply, claim, kind)
    }
}

pub(super) fn event_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Started => "turn_started",
        Kind::Ended => "turn_ended",
    }
}

pub(super) fn reply_error(error: RouteError) -> &'static str {
    match error {
        RouteError::Module(error) if error.code == "event_not_visible" => "run_event_absent",
        RouteError::Module(_) => "run_event_unreadable_reply",
        RouteError::Unavailable(reason) => reason,
    }
}

struct TurnClaim<'a> {
    key: &'a str,
    digest: ContentDigest,
    session_ref: &'a str,
    seq: u64,
    budget_run_header: Option<&'a str>,
}

impl<'a> TurnClaim<'a> {
    fn decode(
        message: &'a async_nats::jetstream::Message,
        kind: Kind,
    ) -> Result<Self, &'static str> {
        const INVALID: &str = "run_event_invalid_claim";
        let headers = message.headers.as_ref().ok_or(INVALID)?;
        let key = header(headers, "Nats-Msg-Id").ok_or(INVALID)?;
        let session_ref = header(headers, "session_ref").ok_or(INVALID)?;
        let (prefix, seq) = key.rsplit_once(':').ok_or(INVALID)?;
        let (key_session, name) = prefix.rsplit_once(':').ok_or(INVALID)?;
        if key_session != session_ref || name != event_name(kind) {
            return Err(INVALID);
        }
        let seq: u64 = seq.parse().map_err(|_| INVALID)?;
        i64::try_from(seq).map_err(|_| INVALID)?;
        Ok(Self {
            key,
            digest: header(headers, "Ck-Content-Digest")
                .ok_or(INVALID)?
                .parse()
                .map_err(|_| INVALID)?,
            session_ref,
            seq,
            budget_run_header: header(headers, "run_id"),
        })
    }
}

#[derive(Deserialize)]
struct Reply {
    result: ReplyBody,
}

#[derive(Deserialize)]
struct ReplyBody {
    body: String,
    digest: String,
    event_key: String,
    event_name: String,
}

fn decode_reply<'a>(
    bytes: &[u8],
    claim: TurnClaim<'a>,
    kind: Kind,
) -> Result<Turn<'a>, &'static str> {
    const UNREADABLE: &str = "run_event_unreadable_reply";
    let reply: Reply = serde_json::from_slice(bytes).map_err(|_| UNREADABLE)?;
    let reply = reply.result;
    if reply.event_key != claim.key || reply.event_name != event_name(kind) {
        return Err("run_event_key_mismatch");
    }
    let digest: ContentDigest = reply.digest.parse().map_err(|_| UNREADABLE)?;
    let bytes = reply.body.into_bytes();
    if digest != claim.digest || ContentDigest::of_bytes(&bytes) != digest {
        return Err("run_event_digest_mismatch");
    }
    let body: Body = serde_json::from_slice(&bytes).map_err(|_| "run_event_invalid_body")?;
    if body.session_ref != claim.session_ref || body.seq != claim.seq {
        return Err("run_event_body_identity_mismatch");
    }
    Ok(Turn {
        claim,
        kind,
        epoch: body.scope.epoch.to_string(),
        body,
        bytes,
    })
}

#[derive(Deserialize)]
struct Scope {
    epoch: u64,
}

#[derive(Deserialize)]
struct Body {
    session_ref: String,
    scope: Scope,
    harness: String,
    seq: u64,
    at_ms: i64,
    turn_id: String,
    outcome: Option<String>,
    ended_at_ms: Option<i64>,
    error_class: Option<String>,
}

pub(super) struct Turn<'a> {
    claim: TurnClaim<'a>,
    kind: Kind,
    body: Body,
    epoch: String,
    bytes: Vec<u8>,
}

impl Turn<'_> {
    pub(super) fn budget_run_header(&self) -> Option<&str> {
        self.claim.budget_run_header
    }

    pub(super) fn event(&self) -> RunEvent<'_> {
        RunEvent {
            event_key: self.claim.key,
            runner: Runner::Thalamus {
                turn_id: &self.body.turn_id,
                harness: &self.body.harness,
                ended_at_ms: self.body.ended_at_ms,
            },
            kind: self.kind,
            session_ref: self.claim.session_ref,
            epoch: Some(&self.epoch),
            seq: Some(self.claim.seq),
            at_ms: self.body.at_ms,
            terminal: self.body.outcome.as_deref(),
            error_class: self.body.error_class.as_deref(),
            body: &self.bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_reply_checks_original_bytes_both_digests_and_the_request_echo() {
        const KEY: &str = "session:turn_started:1";
        // Producer field order is part of the digest, even for an equivalent JSON object.
        const BODY: &str = r#"{"turn_id":"turn","session_ref":"session","scope":{"epoch":7},"harness":"pi","seq":1,"at_ms":1000}"#;
        let hex = ContentDigest::of_bytes(BODY.as_bytes()).to_string();
        let other_hex = ContentDigest::of_bytes(b"other body").to_string();
        let read = |key, name, body: &str, reply_digest, notice_digest: &str| {
            let reply = json!({"result": {
                "event_key": key, "event_name": name, "body": body, "digest": reply_digest
            }});
            decode_reply(
                reply.to_string().as_bytes(),
                TurnClaim {
                    key: KEY,
                    digest: notice_digest.parse().unwrap(),
                    session_ref: "session",
                    seq: 1,
                    budget_run_header: None,
                },
                Kind::Started,
            )
        };
        let turn = read(KEY, "turn_started", BODY, &hex, &hex).unwrap();
        assert_eq!(turn.event().body, BODY.as_bytes());
        for (result, reason) in [
            (
                read("wrong", "turn_started", BODY, &hex, &hex),
                "run_event_key_mismatch",
            ),
            (
                read(KEY, "turn_ended", BODY, &hex, &hex),
                "run_event_key_mismatch",
            ),
            (
                read(KEY, "turn_started", BODY, &hex, &other_hex),
                "run_event_digest_mismatch",
            ),
            (
                read(KEY, "turn_started", "{}", &hex, &hex),
                "run_event_digest_mismatch",
            ),
        ] {
            assert_eq!(result.err(), Some(reason));
        }
    }

    #[test]
    fn turn_ended_accepts_and_preserves_chat_and_message_references() {
        const KEY: &str = "bind:turn_ended:2";
        const BODY: &str = r#"{"turn_id":"turn","session_ref":"bind","scope":{"epoch":7},"harness":"pi","seq":2,"at_ms":1000,"session":"chat","start_message":"fc101000","first_reply":"fc101001"}"#;
        let digest = ContentDigest::of_bytes(BODY.as_bytes());
        let reply = json!({"result": {
            "event_key": KEY, "event_name": "turn_ended", "body": BODY, "digest": digest.to_string()
        }});
        let turn = decode_reply(
            reply.to_string().as_bytes(),
            TurnClaim {
                key: KEY,
                digest,
                session_ref: "bind",
                seq: 2,
                budget_run_header: Some("budget/run"),
            },
            Kind::Ended,
        )
        .unwrap();
        assert_eq!(turn.event().body, BODY.as_bytes());
        assert_eq!(turn.budget_run_header(), Some("budget/run"));
    }
}
