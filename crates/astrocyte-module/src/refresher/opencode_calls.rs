//! What a message of either OpenCode generation becomes in the ledger.

use std::borrow::Cow;

use astrocyte_core::app_rules::TranscriptApp;
use astrocyte_core::ingest::{EventRecordRequest, StepDetail};
use astrocyte_core::opencode_compaction;
use astrocyte_core::transcript_call::TranscriptCall;
use astrocyte_readers::sessions::opencode::OpenCodeMessage;

use super::harness_drain;

/// The reference a call is recorded under: the message id, which for a
/// compaction also says what it is.
pub(super) fn producer_ref(message: &OpenCodeMessage) -> Cow<'_, str> {
    if message.compaction {
        opencode_compaction::reference(&message.id).into()
    } else {
        message.id.as_str().into()
    }
}

pub(super) fn map_message(message: OpenCodeMessage) -> Result<EventRecordRequest, String> {
    let producer_ref = producer_ref(&message).into_owned();
    let measurements = [
        ("input", "usage.input", message.tokens.input),
        ("output", "usage.output", message.tokens.output),
        ("cache_read", "usage.cacheRead", message.tokens.cache_read),
        (
            "cache_write",
            "usage.cacheWrite",
            message.tokens.cache_write,
        ),
        // OpenCode's output excludes reasoning. Pi's reader subtracts its nested
        // reasoning; that would corrupt OpenCode's turns where reasoning is greater
        // than output.
        ("reasoning", "usage.reasoning", message.tokens.reasoning),
    ]
    .into_iter()
    .filter_map(|(role, source, quantity)| quantity.map(|q| (role, source, q)))
    .map(|(role, source, q)| harness_drain::measurement(role, source, Some(q)))
    .collect::<Result<Vec<_>, _>>()?;
    Ok(TranscriptCall {
        app: TranscriptApp::OpenCode,
        producer_ref,
        project_root: message.project_root,
        session: Some(message.session_id),
        // The producer's spelling byte for byte, including U+200B prefixes: labels
        // that look the same but differ in bytes are different work classes. A
        // compaction names no agent. OpenCode 1 runs its own under an agent
        // named `compaction`, so both appear under one name in the reports.
        work_class: if message.compaction {
            Some(opencode_compaction::WORK_CLASS.into())
        } else {
            message.agent
        },
        occurred_at_ms: Some(message.occurred_at_ms),
        terminal_status: None,
        vendor_request_id: None,
        provider: message
            .provider_id
            .map(astrocyte_core::opencode_provider::vendor),
        model: message.model_id,
        measurements,
        // A compaction is not a step of the chat, so there is no step to describe.
        step_detail: if message.compaction {
            StepDetail::default()
        } else {
            StepDetail {
                finish: message.finish,
                context_limit: None,
                message_id: Some(message.id),
                ..Default::default()
            }
        },
    }
    .into())
}
