//! The service and older readers receive the same snapshot of Tracker health.

use astrocyte_module::state::{now_ms, PublicProjection, SpendHealth};
use serde_json::{json, Value};
use subc_client_rs::{HealthAnswer, HealthReport, HealthStatus};

pub(super) fn answer(public_projection: &PublicProjection) -> HealthAnswer {
    let health = public_projection.health(now_ms());
    let status = match health.status {
        SpendHealth::Ok => HealthStatus::Ok,
        SpendHealth::Degraded => HealthStatus::Degraded,
    };
    let metrics = health_metrics(&health);
    HealthAnswer::new(HealthReport {
        status,
        detail: health.degraded_reason,
        metrics: Some(metrics),
        summary: health.summary,
    })
    .with_causes(health.causes)
}

/// The health metrics object. `degradedReason` is present only when there is
/// a reason. Readers such as `ck health` show a null metric as "unknown"
/// (not measured), so a healthy module must omit the member rather than send
/// null.
pub(super) fn health_metrics(health: &astrocyte_module::state::Health) -> Value {
    let mut metrics = serde_json::Map::new();
    if let Some(reason) = &health.degraded_reason {
        metrics.insert("degradedReason".into(), json!(reason));
    }
    if let Some(reason) = &health.multiplier_plan_refusal {
        metrics.insert(
            "multiplier".into(),
            json!({"state": "retrying", "reason": reason}),
        );
    }
    if let Some(waiting) = &health.catalog_trust {
        metrics.insert("catalogTrust".into(), waiting.clone());
    }
    metrics.insert("capacityRuntime".into(), health.capacity_runtime.clone());
    metrics.insert(
        "spendLastAttemptMs".into(),
        json!(health.spend_last_attempt_ms),
    );
    Value::Object(metrics)
}
