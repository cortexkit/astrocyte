use std::{collections::HashMap, sync::Mutex};

use subc_client_rs::RouteHandle;
use subc_protocol::Principal;

/// What a route's bind decided, for this connection only.
#[derive(Clone, Debug, Default)]
pub(super) struct RouteBind {
    /// The flow the route was opened under. Only `ops::FLOW_OPERATION_NAMES`
    /// may be called on such a route, subject to the usual principal checks.
    pub(super) flow: Option<String>,
    /// Whether the bind's principal may use the live step feed (see
    /// `step_feed::may_read_feed`).
    pub(super) may_read_feed: bool,
    pub(super) may_check_restore: bool,
    pub(super) verdict_format: crate::ops::VerdictFormat,
    /// The caller the daemon attested at bind. `watermark.get` answers for
    /// this principal only (see `ops::watermark_get`).
    pub(super) principal: Option<Principal>,
    pub(super) paired_device: Option<subc_protocol::scope::FederatedPeerClass>,
    /// Callosum relays this route from a paired computer with matching
    /// harness and scope facts, so it may read the spending-figures share.
    pub(super) is_computer_peer: bool,
    /// The harness or the scope names another computer. Such a route is
    /// served nothing but the spending-figures share (see
    /// `fleet_admission::refuse_computer_route`).
    pub(super) is_from_computer: bool,
}

/// Each bound route's `RouteBind`, keyed by the full route handle, so a
/// channel reused under a new epoch never inherits an old flow or an old
/// principal's access. A route with no recorded bind gets the default: no
/// flow, no feed access and no principal.
#[derive(Default)]
pub(super) struct RouteBinds(Mutex<HashMap<RouteHandle, RouteBind>>);

impl RouteBinds {
    /// Every bind replaces what the route held before.
    pub(super) fn record_bind(&self, route: RouteHandle, bind: RouteBind) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(route, bind);
    }

    pub(super) fn forget(&self, route: RouteHandle) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&route);
    }

    pub(super) fn clear(&self) {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clear();
    }

    pub(super) fn of(&self, route: RouteHandle) -> RouteBind {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&route)
            .cloned()
            .unwrap_or_default()
    }
}
