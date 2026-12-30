//! Keep the Tracker reachable for health after SQLite refuses its ledger.

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use subc_client_rs::{
    async_trait,
    config::{
        ConfigDeclareRequest, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest,
        ConfigView,
    },
    BindDecision, ConnectionEnd, HandlerOutcome, HealthReport, HealthStatus, ModuleHandler,
    ModuleStopHandle, RequestCtx, RouteBindRequest, ServeOptions,
};

use astrocyte_module::{config::DEFAULT_MODULE_ID, ops, restore_check::unreadable_here};
use cortexkit_store::StoreError;
use serde_json::json;

use crate::{
    decode_route_request, finish_connection_end, how_serving_ended, manifest, note_connection_end,
    route_reply, serve_error, sigterm_received, LoopEnd, ModuleConfig, ModuleError,
    SERVE_DRAIN_BUDGET,
};

const CODE: &str = "store_damaged";
const MESSAGE: &str = "The spending records can't be opened, because their database is damaged. New spending isn't recorded, and spending limits can't be checked.";

pub(super) async fn serve(
    config: &ModuleConfig,
    store_path: &str,
    error: ModuleError,
) -> Result<LoopEnd, ModuleError> {
    let detail = error.to_string();
    tracing::error!(target: "astrocyte", path = store_path, error = %detail, "store damaged");
    let stop_signal = sigterm_received()?;
    let stop_handle = ModuleStopHandle::new();
    let connection_end = Arc::new(Mutex::new(None));
    let signalled = Arc::new(AtomicBool::new(false));
    let handler = DamagedHandler {
        detail,
        store: PathBuf::from(store_path),
        connection_end: Arc::clone(&connection_end),
        signalled: Arc::clone(&signalled),
    };
    // The usual manifest, so ready. "Not ready" would tell the service that this
    // passes soon, and every caller would ask again for ever. Only a repaired
    // file and a new start help.
    let manifest = manifest(&config.module_id);
    let serving = ServeOptions::default()
        .with_writer_drain_timeout(SERVE_DRAIN_BUDGET)
        .with_stop_handle(stop_handle.clone())
        .serve_with(&config.connection_file_path, manifest, handler);
    tokio::pin!(serving);
    tokio::select! {
        biased;
        () = stop_signal => {
            // The registration SDK can exit from the connection-end hook
            // before this owner returns. Preserve the signal on either path.
            signalled.store(true, Ordering::Release);
            stop_handle.stop();
            serving.await.map_err(|error| serve_error(&error))?;
            Ok(LoopEnd::Sigterm)
        }
        result = &mut serving => how_serving_ended(result.as_ref().copied(), &connection_end),
    }
}

struct DamagedHandler {
    detail: String,
    store: PathBuf,
    connection_end: Arc<Mutex<Option<ConnectionEnd>>>,
    signalled: Arc<AtomicBool>,
}

#[async_trait]
impl ModuleHandler for DamagedHandler {
    async fn health(&self) -> HealthReport {
        HealthReport {
            status: HealthStatus::Failing,
            detail: Some(self.detail.clone()),
            metrics: None,
            summary: Some(format!("{MESSAGE} Run `ck doctor`.")),
        }
    }

    async fn on_bind(&self, _request: &RouteBindRequest) -> BindDecision {
        BindDecision::accept()
    }

    async fn handle(&self, _ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        match decode_route_request(&body) {
            // After a refusal `ck restore` stops and says only that it couldn't
            // look. This reply lets it name the unreadable ledger.
            Ok(request) if request.method == ops::OP_RESTORE_HERE => {
                route_reply::from_dispatch(ops::OP_RESTORE_HERE, Ok(unreadable_here(&self.store)))
            }
            // Routing passes the cause on, so an app can name the damage in the
            // person's language.
            _ => HandlerOutcome::ErrorWithDetail {
                code: CODE.into(),
                message: MESSAGE.into(),
                detail: json!({"causes": [
                    StoreError::Damaged(self.detail.clone()).cause(DEFAULT_MODULE_ID)
                ]}),
            },
        }
    }

    fn config_declaration(&self) -> Option<ConfigDeclareRequest> {
        astrocyte_module::managed_settings::declaration()
    }

    async fn config_review(&self, _request: ConfigReviewRequest) -> ConfigReviewReply {
        ConfigReviewReply::new(
            vec![],
            vec![ConfigReviewRefusal::new(CODE, vec![], vec![MESSAGE.into()])],
        )
    }

    async fn config_apply(&self, _view: ConfigView) -> Result<(), Vec<String>> {
        // The SDK sends settings apply refusals as text, unlike review replies.
        Err(vec![format!("{CODE}: {MESSAGE}")])
    }

    async fn on_connection_end(&self, end: ConnectionEnd) {
        note_connection_end(&self.connection_end, end);
        let outcome = if self.signalled.load(Ordering::Acquire) {
            Ok(LoopEnd::Sigterm)
        } else {
            how_serving_ended(Ok(()), &self.connection_end)
        };
        finish_connection_end(end, &outcome);
    }
}
