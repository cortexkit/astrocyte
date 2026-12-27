//! Map QTA's `usage.get` wire array (the shared `cortexkit-provider-usage`
//! types) into astrocyte's normalized `CapacitySnapshot`.
//!
//! This is the capacity axis's boundary layer, the analogue of `wire_map` for
//! the broca seam: the wire types stay at the edge, core sees only its own
//! normalized shape. We depend on the SHARED crate (not a mirror), so the wire
//! spelling cannot drift without a shared-crate PR every consumer reviews.
//!
//! Two producer semantics handled here (documented on the shared types as
//! producer behavior, enforced by the consumer):
//!   - DEGRADED entries (`error` set) are skipped and counted, never parsed as
//!     windows (QTA semantic #3).
//!   - account=null (normal for providers without vault identity) is not an
//!     account. Its windows become provider-current readings, a separate
//!     population with no account_ref, so they stay visible but can never join
//!     to spend attributed to an account. No sentinel account is minted.

use astrocyte_core::capacity::{
    valid_same_key, validate_preserved_reading, AccountPeople, CapacityObservation,
    CapacitySnapshot, CapacityWindow, PersonWindow, WindowModelScope,
};
use cortexkit_provider_usage::{model_scope, window_kind, ProviderUsage, RateWindow};

/// A malformed optional key ID or display label must not cost a quota reading.
pub(crate) fn remove_undecodable_key_metadata(entry: &mut serde_json::Value) -> bool {
    let Some(entry) = entry.as_object_mut() else {
        return false;
    };
    let mut removed = false;
    for field in ["sameKey", "label"] {
        if entry
            .get(field)
            .is_some_and(|value| !value.is_string() && !value.is_null())
        {
            entry.remove(field);
            removed = true;
        }
    }
    removed
}

/// Maps a response for a caller that knows nothing of earlier ones.
#[cfg(test)]
pub(crate) fn map_usage_array(
    entries: &[ProviderUsage],
    complete_providers: Option<std::collections::BTreeSet<String>>,
) -> Result<CapacitySnapshot, String> {
    map_known_usage(entries, complete_providers, &AccountPeople::new())
}

/// The people of each account, which decide whether it is split: an account
/// with two or more has its readings stored by person. In every other case
/// they are stored by account, so a series by account always means the account
/// as a whole.
///
/// `known` are the people of earlier replies. They count only for a provider
/// whose accounts this response doesn't list completely, where a missing
/// person proves nothing. An entry without a person shows that the account
/// arrives merged again, whoever was known before.
fn people_of(
    entries: &[ProviderUsage],
    complete_providers: Option<&std::collections::BTreeSet<String>>,
    known: &AccountPeople,
) -> AccountPeople {
    let mut people = AccountPeople::new();
    let mut unnamed = std::collections::BTreeSet::new();
    for entry in entries {
        let Some(account) = &entry.account else {
            continue;
        };
        let key = (entry.provider.clone(), account.clone());
        match entry.person_id.as_ref().filter(|id| !id.is_empty()) {
            Some(person) => {
                people.entry(key).or_default().insert(person.clone());
            }
            None => {
                unnamed.insert(key);
            }
        }
    }
    for (key, before) in known {
        let complete = complete_providers.is_some_and(|complete| complete.contains(&key.0));
        let merged = unnamed.contains(key) && !people.contains_key(key);
        if before.len() > 1 && !complete && !merged {
            people
                .entry(key.clone())
                .or_default()
                .extend(before.iter().cloned());
        }
    }
    people
}

/// Validates and maps one response. Malformed response structure returns an error,
/// while invalid account windows can be discarded without losing other readings.
/// `known` are the people that the last reply named for each account.
pub fn map_known_usage(
    entries: &[ProviderUsage],
    complete_providers: Option<std::collections::BTreeSet<String>>,
    known: &AccountPeople,
) -> Result<CapacitySnapshot, String> {
    use astrocyte_core::capacity::{CapacityProviderReading, WindowlessEntry};
    use std::collections::{BTreeMap, BTreeSet};

    // The checks below prove each accepted value fits SQLite's signed integer.
    #[allow(clippy::cast_possible_truncation)]
    fn count(value: Option<f64>) -> Result<Option<i64>, &'static str> {
        value
            .map(|value| {
                if !value.is_finite() || value.fract() != 0.0 {
                    return Err("capacity count is not an integer");
                }
                if value < i64::MIN as f64 || value >= 2_f64.powi(63) {
                    return Err("capacity count exceeds SQLite range");
                }
                Ok(value as i64)
            })
            .transpose()
    }

    /// A window's length in minutes. A provider that only names the period, such
    /// as Kimi's monthly limit, leaves the minutes out, so the named period gives
    /// them. A month counts as 30 days, the length that monthly limits with stated
    /// minutes and the monthly plan prices are measured in.
    fn window_minutes(window: &RateWindow) -> Option<i64> {
        window
            .window_minutes
            .or_else(|| match window.window_kind.as_deref()? {
                window_kind::HOURLY => Some(60),
                window_kind::FIVE_HOUR => Some(300),
                window_kind::DAILY => Some(1_440),
                window_kind::WEEKLY => Some(10_080),
                window_kind::MONTHLY => Some(43_200),
                _ => None,
            })
    }

    fn valid_window(window: &RateWindow) -> bool {
        window.used_percent.is_finite()
            && (0.0..=100.0).contains(&window.used_percent)
            && window.raw_used_percent.is_none_or(f64::is_finite)
    }

    let people = people_of(entries, complete_providers.as_ref(), known);
    let is_split = |provider: &str, account: &str| {
        people
            .get(&(provider.to_string(), account.to_string()))
            .is_some_and(|people| people.len() > 1)
    };
    // Windows and observations with the person they belong to, which is empty
    // for an account that isn't split.
    let mut windows = Vec::<(String, CapacityWindow)>::new();
    let mut observations = Vec::<(String, CapacityObservation)>::new();
    let mut provider_readings = Vec::new();
    let mut windowless_entries = Vec::new();
    // Keyed by provider, account, person and pool.
    let mut account_pool_counts = BTreeMap::<(String, String, String, String), usize>::new();
    // How many readings each person of a split account has, whatever pools they
    // report: two that share no pool are as contradictory as two that do.
    let mut person_entries = BTreeMap::<(String, String, String), usize>::new();
    let mut invalid_account_pools = BTreeMap::<(String, String, String, String), &str>::new();
    // This is the number of degraded labeled accounts, not failed credentials. Degraded entries
    // without an account identity are intentionally excluded because the health signal can name
    // only accounts; treating this as a credential count would understate identity-less handles.
    let mut degraded_entries = 0_u64;

    for entry in entries {
        if entry.provider.is_empty() {
            return Err("capacity entry has empty provider".into());
        }
        let split = entry
            .account
            .as_deref()
            .is_some_and(|account| is_split(&entry.provider, account));
        let person = entry
            .person_id
            .as_deref()
            .filter(|_| split)
            .unwrap_or_default();
        if let Some(error_class) = &entry.error_class {
            if error_class.is_empty() {
                return Err("capacity entry has empty errorClass".into());
            }
            if let Some(account_ref) = &entry.account {
                if account_ref.is_empty() {
                    return Err("capacity entry has empty account identity".into());
                }
                degraded_entries = degraded_entries
                    .checked_add(1)
                    .ok_or_else(|| "degraded entry count overflow".to_string())?;
                observations.push((
                    person.into(),
                    CapacityObservation {
                        provider: entry.provider.clone(),
                        api_provider: entry.api_provider.clone(),
                        account_ref: account_ref.clone(),
                        observation_state: "degraded".into(),
                        error_class: Some(error_class.clone()),
                        error_detail: entry.error.clone(),
                        source: entry.source.clone(),
                        fetched_at: entry.fetched_at.clone(),
                    },
                ));
            }
            continue;
        }
        if entry.error.is_some() {
            return Err("degraded capacity entry is missing errorClass".into());
        }
        let usage = entry
            .usage
            .as_ref()
            .ok_or_else(|| "capacity entry is missing usage".to_string())?;

        let (stale_since, stale_class) = match &entry.stale {
            Some(stale) => {
                if let Err(reason) =
                    validate_preserved_reading(entry.fetched_at.as_deref(), &stale.since)
                {
                    // Insula takes both times from its clock, so they contradict each
                    // other if the clock was set back between them. That is no reason
                    // to lose every other account's reading.
                    degraded_entries = degraded_entries
                        .checked_add(1)
                        .ok_or_else(|| "degraded entry count overflow".to_string())?;
                    tracing::warn!(
                        provider = %entry.provider,
                        account_ref = entry.account.as_deref(),
                        %reason,
                        "discarding a kept capacity reading"
                    );
                    continue;
                }
                (Some(stale.since.clone()), stale.class.clone())
            }
            None => (None, None),
        };

        let account_ref = entry.account.as_deref();
        if account_ref.is_some_and(str::is_empty) {
            return Err("capacity entry has empty account identity".into());
        }
        let credential_ref = entry
            .credential_ref
            .as_deref()
            .filter(|_| account_ref.is_none());
        if credential_ref.is_some_and(str::is_empty) {
            return Err("capacity entry has empty credential identity".into());
        }
        let same_key = entry
            .same_key
            .as_deref()
            .filter(|value| credential_ref.is_some() && valid_same_key(value));
        if split && person.is_empty() {
            // Nothing says which of the account's people this reading is of.
            degraded_entries = degraded_entries
                .checked_add(1)
                .ok_or_else(|| "degraded entry count overflow".to_string())?;
            tracing::warn!(
                provider = %entry.provider,
                account_ref = entry.account.as_deref(),
                "discarding capacity reading without a person in an account of several people"
            );
            continue;
        }
        if let Some(account_ref) = account_ref.filter(|_| split) {
            *person_entries
                .entry((
                    entry.provider.clone(),
                    account_ref.to_string(),
                    person.to_string(),
                ))
                .or_default() += 1;
        }
        let entry_window_start = windows.len();
        // Whether the entry reported any window at all, valid or not. An entry
        // whose windows all fail validation is unusable, not windowless.
        let reports_window = usage.primary.is_some()
            || usage.secondary.is_some()
            || usage.tertiary.is_some()
            || usage
                .extra_rate_windows
                .as_ref()
                .is_some_and(|extras| extras.iter().any(|extra| extra.window.is_some()));

        let mut push = |pool_key: String,
                        slot_kind: &str,
                        external_id: Option<String>,
                        title: Option<String>,
                        extra_ordinal: Option<i64>,
                        window: &RateWindow|
         -> Result<(), String> {
            if let Some(account_ref) = account_ref {
                *account_pool_counts
                    .entry((
                        entry.provider.clone(),
                        account_ref.to_string(),
                        person.to_string(),
                        pool_key.clone(),
                    ))
                    .or_default() += 1;
            }
            let counts = if valid_window(window) {
                count(window.used_count).and_then(|used| Ok((used, count(window.total_count)?)))
            } else {
                Err("capacity percentage is invalid")
            };
            let (used_count, total_count) = match counts {
                Ok(counts) => counts,
                Err(reason) => {
                    if let Some(account_ref) = account_ref {
                        invalid_account_pools.insert(
                            (
                                entry.provider.clone(),
                                account_ref.to_string(),
                                person.to_string(),
                                pool_key,
                            ),
                            reason,
                        );
                    } else {
                        tracing::warn!(provider = %entry.provider, %pool_key, reason, "dropping invalid capacity window");
                    }
                    return Ok(());
                }
            };
            let breakdown = window
                .breakdown
                .as_ref()
                .map(|b| serde_json::to_string(b).map_err(|e| format!("serialize breakdown: {e}")))
                .transpose()?;
            let model_scope = match window.model_scope.as_deref() {
                Some(model_scope::ALL) => Some(WindowModelScope::All),
                Some(model_scope::SUBSET) => Some(WindowModelScope::Subset),
                _ => None,
            };
            if let Some(account_ref) = account_ref {
                let window = CapacityWindow {
                    provider: entry.provider.clone(),
                    api_provider: entry.api_provider.clone(),
                    account_ref: account_ref.to_string(),
                    pool: pool_key.clone(),
                    pool_key,
                    slot_kind: slot_kind.to_string(),
                    external_id,
                    title,
                    extra_ordinal,
                    legacy_pool_key: None,
                    used_percent: window.used_percent,
                    raw_used_percent: window.raw_used_percent,
                    resets_at: window.resets_at.clone(),
                    window_minutes: window_minutes(window),
                    model_scope,
                    used_count,
                    total_count,
                    source: entry.source.clone(),
                    fetched_at: entry.fetched_at.clone(),
                    stale_since: stale_since.clone(),
                    stale_class: stale_class.clone(),
                    breakdown,
                };
                windows.push((person.to_string(), window));
            } else {
                provider_readings.push(CapacityProviderReading {
                    provider: entry.provider.clone(),
                    api_provider: entry.api_provider.clone(),
                    credential_ref: credential_ref.map(str::to_owned),
                    same_key: same_key.map(str::to_owned),
                    pool_key,
                    slot_kind: slot_kind.to_string(),
                    external_id,
                    title,
                    extra_ordinal,
                    used_percent: window.used_percent,
                    raw_used_percent: window.raw_used_percent,
                    resets_at: window.resets_at.clone(),
                    window_minutes: window_minutes(window),
                    model_scope,
                    used_count,
                    total_count,
                    source: entry.source.clone(),
                    fetched_at: entry.fetched_at.clone(),
                });
            }
            Ok(())
        };

        if let Some(window) = &usage.primary {
            push("primary".into(), "primary", None, None, None, window)?;
        }
        if let Some(window) = &usage.secondary {
            push("secondary".into(), "secondary", None, None, None, window)?;
        }
        if let Some(window) = &usage.tertiary {
            push("tertiary".into(), "tertiary", None, None, None, window)?;
        }
        if let Some(extras) = &usage.extra_rate_windows {
            for (ordinal, extra) in extras.iter().enumerate() {
                let Some(window) = &extra.window else {
                    continue;
                };
                let ordinal = i64::try_from(ordinal)
                    .map_err(|_| "extra window ordinal exceeds SQLite range".to_string())?;
                let (pool_key, external_id, extra_ordinal) = match &extra.id {
                    Some(id) if !id.is_empty() => {
                        (format!("extra:{}:{id}", id.len()), Some(id.clone()), None)
                    }
                    _ => (format!("extra:ordinal:{ordinal}"), None, Some(ordinal)),
                };
                push(
                    pool_key,
                    "extra",
                    external_id,
                    extra.title.clone(),
                    extra_ordinal,
                    window,
                )?;
            }
        }

        if let Some(account_ref) = account_ref {
            // PROXY, and a deliberate one: vector growth stands in for "this entry
            // produced at least one window that survived validation". The property
            // itself is not available -- the push sites are spread across the pool
            // arms above and none returns a usable/not-usable verdict.
            //
            // CONTRIBUTORS: only this entry's own pushes, because the start index is
            // captured immediately before the arms run and nothing else appends to
            // `windows` in between. That is what makes the count mean one thing, and
            // it is what a future edit would break -- moving the capture, or adding an
            // append between it and here, silently turns growth into a claim about
            // some other entry.
            //
            // DIRECTION: if it drifts, an entry whose windows were all rejected is
            // recorded as `usable`, which asserts a healthy account from a reading
            // that established nothing. It fails toward over-claiming, so a
            // suspicious `usable` is the symptom to chase rather than a missing one.
            if windows.len() > entry_window_start {
                observations.push((
                    person.into(),
                    CapacityObservation {
                        provider: entry.provider.clone(),
                        api_provider: entry.api_provider.clone(),
                        account_ref: account_ref.to_string(),
                        observation_state: "usable".into(),
                        error_class: None,
                        error_detail: None,
                        source: entry.source.clone(),
                        fetched_at: entry.fetched_at.clone(),
                    },
                ));
            }
        }
        if !reports_window {
            windowless_entries.push(WindowlessEntry {
                provider: entry.provider.clone(),
                account_ref: account_ref.map(str::to_owned),
            });
        }
    }

    // What is discarded, by provider, account and person, and why.
    let mut duplicate_accounts = BTreeMap::<(String, String, String), Vec<String>>::new();
    for ((provider, account_ref, person), count) in person_entries {
        if count > 1 {
            tracing::warn!(
                provider = %provider,
                account_ref = %account_ref,
                person = %person,
                count,
                "discarding capacity readings of a person with several entries; previously stored readings are retained"
            );
            duplicate_accounts.insert(
                (provider, account_ref, person),
                vec![format!("{count} entries name the same person")],
            );
        }
    }
    let discarded_people: BTreeSet<_> = duplicate_accounts.keys().cloned().collect();
    for ((provider, account_ref, person, pool_key), count) in account_pool_counts {
        let account = (provider, account_ref, person);
        if count > 1 && !discarded_people.contains(&account) {
            let (provider, account_ref, person) = &account;
            tracing::warn!(
                provider = %provider,
                account_ref = %account_ref,
                person = (!person.is_empty()).then_some(person.as_str()),
                pool_key = %pool_key,
                count,
                "discarding capacity reading with duplicate pool key; previously stored windows are retained"
            );
            duplicate_accounts
                .entry(account)
                .or_default()
                .push(format!("{pool_key} appeared {count} times"));
        }
    }
    for ((provider, account_ref, person), reasons) in &duplicate_accounts {
        windows.retain(|(of, window)| {
            window.provider != *provider || window.account_ref != *account_ref || of != person
        });
        observations.retain(|(of, observation)| {
            observation.provider != *provider
                || observation.account_ref != *account_ref
                || of != person
        });
        degraded_entries = degraded_entries
            .checked_add(1)
            .ok_or_else(|| "degraded entry count overflow".to_string())?;
        observations.push((
            person.clone(),
            CapacityObservation {
                provider: provider.clone(),
                api_provider: None,
                account_ref: account_ref.clone(),
                observation_state: "degraded".into(),
                error_class: Some("invalid_capacity_snapshot".into()),
                error_detail: Some(reasons.join(", ")),
                source: None,
                fetched_at: None,
            },
        ));
    }

    let mut invalid_accounts = BTreeSet::new();
    for ((provider, account_ref, person, pool_key), reason) in invalid_account_pools {
        let has_usable_reading = observations.iter().any(|(of, observation)| {
            observation.provider == provider
                && observation.account_ref == account_ref
                && *of == person
                && observation.observation_state == "usable"
        });
        tracing::warn!(
            provider = %provider,
            account_ref = %account_ref,
            person = (!person.is_empty()).then_some(person.as_str()),
            pool_key = %pool_key,
            reason,
            previous_windows = if has_usable_reading {
                "replaced by the remaining usable windows"
            } else {
                "preserved because no usable window remains"
            },
            "dropping invalid capacity window"
        );
        if !has_usable_reading {
            invalid_accounts.insert((provider, account_ref, person));
        }
    }
    for (provider, account_ref, person) in invalid_accounts {
        if observations.iter().any(|(of, observation)| {
            observation.provider == provider
                && observation.account_ref == account_ref
                && *of == person
        }) {
            continue;
        }
        degraded_entries = degraded_entries
            .checked_add(1)
            .ok_or_else(|| "degraded entry count overflow".to_string())?;
        observations.push((
            person,
            CapacityObservation {
                provider,
                api_provider: None,
                account_ref,
                observation_state: "degraded".into(),
                error_class: Some("invalid_capacity_window".into()),
                error_detail: Some("all reported capacity windows failed validation".into()),
                source: None,
                fetched_at: None,
            },
        ));
    }

    let (person_windows, windows): (Vec<_>, Vec<_>) = windows
        .into_iter()
        .partition(|(person, _)| !person.is_empty());
    Ok(CapacitySnapshot {
        windows: windows.into_iter().map(|(_, window)| window).collect(),
        person_windows: person_windows
            .into_iter()
            .map(|(person_id, window)| PersonWindow { person_id, window })
            .collect(),
        observations: account_observations(observations, is_split),
        people,
        provider_readings,
        windowless_entries,
        complete_providers,
        degraded_entries,
    })
}

/// One observation per account. A split account is usable if any of its people
/// is, and otherwise degraded with the first error.
fn account_observations(
    observations: Vec<(String, CapacityObservation)>,
    is_split: impl Fn(&str, &str) -> bool,
) -> Vec<CapacityObservation> {
    let mut accounts = Vec::<CapacityObservation>::with_capacity(observations.len());
    for (_, observation) in observations {
        let first = accounts
            .iter_mut()
            .find(|first| {
                first.provider == observation.provider
                    && first.account_ref == observation.account_ref
            })
            .filter(|first| is_split(&first.provider, &first.account_ref));
        match first {
            Some(first)
                if first.observation_state != "usable"
                    && observation.observation_state == "usable" =>
            {
                *first = observation;
            }
            Some(_) => {}
            None => accounts.push(observation),
        }
    }
    accounts
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_provider_usage::{ExtraWindow, Usage};
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    mod people;

    fn window(used: f64) -> RateWindow {
        RateWindow {
            used_percent: used,
            raw_used_percent: None,
            resets_at: None,
            window_minutes: Some(300),
            used_count: None,
            total_count: None,
            // Absent on purpose. We neither read nor persist regeneration, so a
            // fixture that set it would imply this mapper inspects it.
            regeneration: None,
            // Absent because this window states its minutes, which come first.
            window_kind: None,
            // Absent on the basic test helper; breakdown-specific tests provide it.
            breakdown: None,
            model_scope: None,
        }
    }

    fn capacity_conn() -> rusqlite::Connection {
        use astrocyte_core::store::{initialize_connection, MIGRATIONS};

        let conn = rusqlite::Connection::open_in_memory().unwrap();
        initialize_connection(&conn).unwrap();
        for migration in MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        conn.execute(
            "UPDATE capacity_runtime SET runtime_variant='configured_unavailable',
             changed_at_ms=NULL,enabled_at_ms=0,detail='no usable poll completed' WHERE id=1",
            [],
        )
        .unwrap();
        conn
    }

    fn credential_entry(credential: &str, minute: u32, used: f64) -> ProviderUsage {
        let mut entry = ProviderUsage::healthy(
            "opencodego",
            None,
            "vault",
            Usage {
                primary: Some(window(used)),
                ..Usage::default()
            },
        );
        entry.credential_ref = Some(credential.into());
        entry.fetched_at = Some(format!("2026-10-28T00:{minute:02}:00Z"));
        entry
    }

    fn persist_entries(conn: &mut rusqlite::Connection, entries: &[ProviderUsage]) {
        let snapshot = map_usage_array(entries, None).unwrap();
        let tx = conn.transaction().unwrap();
        astrocyte_core::capacity::apply_snapshot_in_tx(&tx, &snapshot, 1).unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn decoded_model_scope_reaches_account_and_credential_history() {
        let mut conn = capacity_conn();
        let credential: ProviderUsage = serde_json::from_str(
            r#"{
                "provider": "claude",
                "credentialRef": "apikey:one",
                "source": "vault",
                "fetchedAt": "2026-10-28T00:00:00Z",
                "usage": {
                    "primary": {"usedPercent": 20, "modelScope": "all"},
                    "secondary": {"usedPercent": 30},
                    "tertiary": {"usedPercent": 40, "modelScope": "future-scope"},
                    "extraRateWindows": [
                        {"id": "Fable", "window": {"usedPercent": 50, "modelScope": "subset"}}
                    ]
                }
            }"#,
        )
        .unwrap();
        let mut account = credential.clone();
        account.account = Some("account-one".into());
        account.credential_ref = None;
        persist_entries(&mut conn, &[account, credential]);

        let rows: Vec<(String, String, Option<String>)> = conn
            .prepare(
                "SELECT account_ref AS login, pool_key, model_scope FROM window_sample
                 UNION ALL
                 SELECT credential_ref, pool_key, model_scope FROM credential_window_sample
                 ORDER BY login, pool_key",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let expected = ["account-one", "apikey:one"].map(|login| {
            [
                (login, "extra:5:Fable", Some("subset")),
                (login, "primary", Some("all")),
                (login, "secondary", None),
                (login, "tertiary", None),
            ]
        });
        let rows: Vec<_> = rows
            .iter()
            .map(|(login, pool, scope)| (login.as_str(), pool.as_str(), scope.as_deref()))
            .collect();
        assert_eq!(rows, expected.concat());
    }

    #[test]
    fn credential_history_preserves_distinct_source_instants() {
        let mut conn = capacity_conn();
        for (minute, used) in [(0, 10.0), (5, 15.0), (5, 15.0)] {
            persist_entries(&mut conn, &[credential_entry("apikey:one", minute, used)]);
        }
        let samples: Vec<f64> = conn
            .prepare(
                "SELECT used_percent FROM credential_window_sample ORDER BY fetched_at_instant",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(samples, vec![10.0, 15.0]);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM capacity_provider_reading", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
            0
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM window_sample", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn credential_history_never_merges_keys_for_the_same_provider() {
        let mut conn = capacity_conn();
        persist_entries(
            &mut conn,
            &[
                credential_entry("apikey:one", 0, 10.0),
                credential_entry("apikey:two", 0, 80.0),
            ],
        );
        persist_entries(
            &mut conn,
            &[
                credential_entry("apikey:one", 5, 15.0),
                credential_entry("apikey:two", 5, 82.0),
            ],
        );
        let samples: Vec<(String, f64)> = conn.prepare("SELECT credential_ref,used_percent FROM credential_window_sample ORDER BY credential_ref,fetched_at_instant")
            .unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            samples,
            vec![
                ("apikey:one".into(), 10.0),
                ("apikey:one".into(), 15.0),
                ("apikey:two".into(), 80.0),
                ("apikey:two".into(), 82.0)
            ]
        );
    }

    #[test]
    fn credential_history_account_identity_wins_even_when_vault_ref_changes() {
        let mut conn = capacity_conn();
        let mut entry = credential_entry("apikey:one", 0, 10.0);
        entry.account = Some("account-one".into());
        persist_entries(&mut conn, &[entry.clone()]);
        entry.credential_ref = None;
        entry.fetched_at = Some("2026-10-28T00:05:00Z".into());
        persist_entries(&mut conn, &[entry]);
        let samples: Vec<String> = conn
            .prepare("SELECT account_ref FROM window_sample ORDER BY fetched_at_instant")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(samples, vec!["account-one", "account-one"]);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM credential_window_sample", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
            0
        );
    }

    #[derive(Debug)]
    struct CapturedEvent {
        level: String,
        fields: BTreeMap<String, String>,
    }

    struct TestSubscriber(Arc<Mutex<Vec<CapturedEvent>>>);

    impl tracing::Subscriber for TestSubscriber {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut EventFields(&mut fields));
            self.0.lock().unwrap().push(CapturedEvent {
                level: event.metadata().level().to_string(),
                fields,
            });
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    struct EventFields<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for EventFields<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }

        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    fn captured_map(
        entries: &[ProviderUsage],
        complete_providers: Option<std::collections::BTreeSet<String>>,
    ) -> (Result<CapacitySnapshot, String>, Vec<CapturedEvent>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let listener = crate::test_support::listen_to_logs(TestSubscriber(events.clone()));
        let snapshot = map_usage_array(entries, complete_providers);
        drop(listener);
        let events = events.lock().unwrap();
        (
            snapshot,
            events
                .iter()
                .map(|event| CapturedEvent {
                    level: event.level.clone(),
                    fields: event.fields.clone(),
                })
                .collect(),
        )
    }

    fn apply_entries(
        conn: &mut rusqlite::Connection,
        entries: &[ProviderUsage],
        complete_providers: Option<std::collections::BTreeSet<String>>,
        now_ms: i64,
    ) {
        let snapshot = map_usage_array(entries, complete_providers).unwrap();
        let tx = conn.transaction().unwrap();
        astrocyte_core::capacity::apply_snapshot_in_tx(&tx, &snapshot, now_ms).unwrap();
        tx.commit().unwrap();
    }

    fn stored_percent(
        conn: &rusqlite::Connection,
        account_ref: &str,
        pool_key: &str,
    ) -> Option<f64> {
        use rusqlite::OptionalExtension;

        conn.query_row(
            "SELECT used_percent FROM capacity_window
             WHERE provider='codex' AND account_ref=?1 AND pool_key=?2",
            [account_ref, pool_key],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
    }

    fn persisted_stale_columns(raw: &str) -> (Option<String>, Option<String>) {
        use astrocyte_core::capacity::apply_snapshot_in_tx;

        let entries: Vec<ProviderUsage> = serde_json::from_str(raw).unwrap();
        let snapshot = map_usage_array(&entries, None).unwrap();
        let mut conn = capacity_conn();
        let tx = conn.transaction().unwrap();
        apply_snapshot_in_tx(&tx, &snapshot, 1_000).unwrap();
        tx.commit().unwrap();
        conn.query_row(
            "SELECT stale_since,stale_class FROM capacity_window
             WHERE provider='codex' AND account_ref='account-a' AND pool_key='primary'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    }

    #[test]
    fn serialized_preserved_reading_persists_since_and_class() {
        let raw = r#"[{"provider":"codex","account":"account-a","source":"oauth",
            "fetchedAt":"2026-08-13T12:00:00Z",
            "usage":{"primary":{"usedPercent":10.0}},
            "stale":{"since":"2026-08-13T12:01:00Z","class":"upstream_unavailable"}}]"#;

        let stored = persisted_stale_columns(raw);
        assert_eq!(stored.0.as_deref(), Some("2026-08-13T12:01:00Z"));
        assert_eq!(stored.1.as_deref(), Some("upstream_unavailable"));
    }

    #[test]
    fn serialized_preserved_reading_without_class_persists_null_class() {
        let raw = r#"[{"provider":"codex","account":"account-a","source":"oauth",
            "fetchedAt":"2026-08-13T12:00:00Z",
            "usage":{"primary":{"usedPercent":10.0}},
            "stale":{"since":"2026-08-13T12:01:00Z"}}]"#;

        let stored = persisted_stale_columns(raw);
        assert_eq!(stored.0.as_deref(), Some("2026-08-13T12:01:00Z"));
        assert_eq!(stored.1, None);
    }

    #[test]
    fn serialized_fresh_reading_persists_null_stale_columns() {
        let raw = r#"[{"provider":"codex","account":"account-a","source":"oauth",
            "fetchedAt":"2026-08-13T12:00:00Z",
            "usage":{"primary":{"usedPercent":10.0}}}]"#;

        assert_eq!(persisted_stale_columns(raw), (None, None));
    }

    #[test]
    fn a_kept_reading_with_impossible_times_costs_no_other_reading() {
        use astrocyte_core::capacity::apply_snapshot_in_tx;

        let raw = r#"[{"provider":"codex","account":"account-a","source":"oauth",
            "fetchedAt":"2026-08-13T12:00:00Z",
            "usage":{"primary":{"usedPercent":10.0}},
            "stale":{"since":"2026-08-13T11:59:59Z","class":"upstream_unavailable"}},
            {"provider":"claude","account":"account-b","source":"oauth",
            "fetchedAt":"2026-08-13T12:00:00Z","usage":{"primary":{"usedPercent":20.0}}}]"#;
        let entries: Vec<ProviderUsage> = serde_json::from_str(raw).unwrap();
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert_eq!(snapshot.degraded_entries, 1);
        let mut conn = capacity_conn();
        let tx = conn.transaction().unwrap();
        apply_snapshot_in_tx(&tx, &snapshot, 1_000).unwrap();
        tx.commit().unwrap();

        let stored: Vec<(String, f64)> = conn
            .prepare("SELECT account_ref,used_percent FROM capacity_window")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(stored, [("account-b".to_string(), 20.0)]);
    }

    #[test]
    fn maps_named_and_extra_pool_identity_and_counts() {
        let mut extra_window = window(55.0);
        extra_window.used_count = Some(10_336.0);
        extra_window.total_count = Some(40_000.0);
        let entries = vec![ProviderUsage::healthy(
            "codex",
            Some("apikey:openai:k1".into()),
            "oauth",
            Usage {
                primary: Some(window(30.0)),
                secondary: Some(window(10.0)),
                tertiary: None,
                extra_rate_windows: Some(vec![ExtraWindow {
                    title: Some("Gemini Pro".into()),
                    id: Some("gemini-pro".into()),
                    window: Some(extra_window),
                }]),
                ..Usage::default()
            },
        )];
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert_eq!(snapshot.windows.len(), 3);
        let extra = snapshot
            .windows
            .iter()
            .find(|window| window.slot_kind == "extra")
            .unwrap();
        assert_eq!(extra.pool_key, "extra:10:gemini-pro");
        assert_eq!(extra.external_id.as_deref(), Some("gemini-pro"));
        assert_eq!(extra.title.as_deref(), Some("Gemini Pro"));
        assert_eq!(extra.used_count, Some(10_336));
        assert_eq!(extra.total_count, Some(40_000));
    }

    #[test]
    fn duplicate_extra_pool_drops_only_that_account_and_preserves_its_windows() {
        let mut conn = capacity_conn();
        apply_entries(
            &mut conn,
            &[
                ProviderUsage::healthy(
                    "codex",
                    Some("account-bad".into()),
                    "oauth",
                    Usage {
                        primary: Some(window(10.0)),
                        secondary: None,
                        tertiary: None,
                        extra_rate_windows: None,
                        ..Usage::default()
                    },
                ),
                ProviderUsage::healthy(
                    "codex",
                    Some("account-good".into()),
                    "oauth",
                    Usage {
                        primary: Some(window(15.0)),
                        secondary: None,
                        tertiary: None,
                        extra_rate_windows: None,
                        ..Usage::default()
                    },
                ),
            ],
            None,
            1_000,
        );

        let duplicate = || ExtraWindow {
            title: Some("Duplicate".into()),
            id: Some("N".into()),
            window: Some(window(50.0)),
        };
        let entries = [
            ProviderUsage::healthy(
                "codex",
                Some("account-bad".into()),
                "oauth",
                Usage {
                    primary: None,
                    secondary: None,
                    tertiary: None,
                    extra_rate_windows: Some(vec![duplicate(), duplicate()]),
                    ..Usage::default()
                },
            ),
            ProviderUsage::healthy(
                "codex",
                Some("account-good".into()),
                "oauth",
                Usage {
                    primary: Some(window(30.0)),
                    secondary: None,
                    tertiary: None,
                    extra_rate_windows: None,
                    ..Usage::default()
                },
            ),
        ];
        let complete = Some(std::collections::BTreeSet::from(["codex".to_string()]));
        let (snapshot, events) = captured_map(&entries, complete.clone());
        let snapshot = snapshot.unwrap();
        let tx = conn.transaction().unwrap();
        astrocyte_core::capacity::apply_snapshot_in_tx(&tx, &snapshot, 2_000).unwrap();
        tx.commit().unwrap();

        assert_eq!(stored_percent(&conn, "account-bad", "primary"), Some(10.0));
        assert_eq!(stored_percent(&conn, "account-good", "primary"), Some(30.0));
        assert_eq!(snapshot.windows.len(), 1);
        assert_eq!(snapshot.observations.len(), 2);
        assert_eq!(
            snapshot
                .observations
                .iter()
                .find(|observation| observation.account_ref == "account-bad")
                .unwrap()
                .observation_state,
            "degraded"
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].level, "WARN");
        assert_eq!(events[0].fields["provider"], "codex");
        assert_eq!(events[0].fields["account_ref"], "account-bad");
        assert_eq!(events[0].fields["pool_key"], "extra:1:N");
        assert_eq!(events[0].fields["count"], "2");
    }

    #[test]
    fn out_of_range_account_windows_warn_and_report_prior_window_retention() {
        let mut conn = capacity_conn();
        apply_entries(
            &mut conn,
            &[
                ProviderUsage::healthy(
                    "codex",
                    Some("account-replaced".into()),
                    "oauth",
                    Usage {
                        primary: Some(window(10.0)),
                        secondary: None,
                        tertiary: None,
                        extra_rate_windows: None,
                        ..Usage::default()
                    },
                ),
                ProviderUsage::healthy(
                    "codex",
                    Some("account-retained".into()),
                    "oauth",
                    Usage {
                        primary: Some(window(15.0)),
                        secondary: None,
                        tertiary: None,
                        extra_rate_windows: None,
                        ..Usage::default()
                    },
                ),
            ],
            None,
            1_000,
        );

        let entries = [
            ProviderUsage::healthy(
                "codex",
                Some("account-replaced".into()),
                "oauth",
                Usage {
                    primary: Some(window(104.0)),
                    secondary: Some(window(20.0)),
                    tertiary: None,
                    extra_rate_windows: None,
                    ..Usage::default()
                },
            ),
            ProviderUsage::healthy(
                "codex",
                Some("account-retained".into()),
                "oauth",
                Usage {
                    primary: Some(window(104.0)),
                    secondary: None,
                    tertiary: None,
                    extra_rate_windows: None,
                    ..Usage::default()
                },
            ),
        ];
        let complete = Some(std::collections::BTreeSet::from(["codex".to_string()]));
        let (snapshot, events) = captured_map(&entries, complete.clone());
        let snapshot = snapshot.unwrap();
        let tx = conn.transaction().unwrap();
        astrocyte_core::capacity::apply_snapshot_in_tx(&tx, &snapshot, 2_000).unwrap();
        tx.commit().unwrap();

        assert_eq!(stored_percent(&conn, "account-replaced", "primary"), None);
        assert_eq!(
            stored_percent(&conn, "account-replaced", "secondary"),
            Some(20.0)
        );
        assert_eq!(
            stored_percent(&conn, "account-retained", "primary"),
            Some(15.0)
        );
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(events.iter().all(|event| event.level == "WARN"));
        assert!(events.iter().all(|event| {
            event
                .fields
                .get("pool_key")
                .is_some_and(|pool_key| pool_key == "primary")
        }));
        assert!(events.iter().any(|event| {
            event
                .fields
                .get("account_ref")
                .is_some_and(|account| account == "account-replaced")
                && event
                    .fields
                    .get("previous_windows")
                    .is_some_and(|status| status == "replaced by the remaining usable windows")
        }));
        assert!(events.iter().any(|event| {
            event
                .fields
                .get("account_ref")
                .is_some_and(|account| account == "account-retained")
                && event
                    .fields
                    .get("previous_windows")
                    .is_some_and(|status| status == "preserved because no usable window remains")
        }));
    }

    #[test]
    fn invalid_capacity_counts_discard_only_their_windows() {
        let mut count_window = window(25.0);
        count_window.used_count = Some(2_f64.powi(63));
        let mut fractional = window(50.0);
        fractional.total_count = Some(1.5);
        let partial = ProviderUsage::healthy(
            "codex",
            Some("account-a".into()),
            "oauth",
            Usage {
                primary: Some(count_window),
                secondary: Some(window(40.0)),
                tertiary: None,
                extra_rate_windows: None,
                ..Usage::default()
            },
        );
        let invalid = ProviderUsage::healthy(
            "codex",
            Some("account-b".into()),
            "oauth",
            Usage {
                primary: Some(fractional),
                secondary: None,
                tertiary: None,
                extra_rate_windows: None,
                ..Usage::default()
            },
        );
        let healthy = ProviderUsage::healthy(
            "codex",
            Some("account-c".into()),
            "oauth",
            Usage {
                primary: Some(window(10.0)),
                secondary: None,
                tertiary: None,
                extra_rate_windows: None,
                ..Usage::default()
            },
        );
        let snapshot = map_usage_array(&[partial, invalid, healthy], None).unwrap();
        let windows = snapshot
            .windows
            .iter()
            .map(|w| (w.account_ref.as_str(), w.pool_key.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            windows,
            [("account-a", "secondary"), ("account-c", "primary")]
        );
        assert_eq!(snapshot.degraded_entries, 1);
        assert!(
            snapshot
                .observations
                .iter()
                .any(|entry| entry.account_ref == "account-b"
                    && entry.observation_state == "degraded")
        );
    }

    #[test]
    fn degraded_labeled_entry_preserves_open_error_class() {
        let mut degraded = ProviderUsage::degraded_with_class(
            "anthropic",
            "future failure",
            "future_failure_class",
        );
        degraded.account = Some("account-a".into());
        let snapshot = map_usage_array(&[degraded], None).unwrap();
        assert_eq!(snapshot.degraded_entries, 1);
        assert!(snapshot.windows.is_empty());
        assert_eq!(snapshot.observations.len(), 1);
        assert_eq!(
            snapshot.observations[0].error_class.as_deref(),
            Some("future_failure_class")
        );
    }

    /// A healthy entry with an explicit canonical api_provider (the 0.2.0 wire
    /// field), for the canonicalization tests.
    fn healthy_canon(
        provider: &str,
        api_provider: &str,
        account: Option<String>,
        usage: Usage,
    ) -> ProviderUsage {
        ProviderUsage {
            api_provider: Some(api_provider.to_string()),
            ..ProviderUsage::healthy(provider, account, "oauth", usage)
        }
    }

    #[test]
    fn unresolved_accounts_map_to_provider_current_readings() {
        let entries = vec![
            healthy_canon(
                "gemini",
                "google",
                None,
                Usage {
                    primary: Some(window(40.0)),
                    ..Default::default()
                },
            ),
            healthy_canon(
                "grok",
                "xai",
                None,
                Usage {
                    primary: Some(window(50.0)),
                    ..Default::default()
                },
            ),
        ];
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert!(snapshot.windows.is_empty());
        assert!(snapshot.observations.is_empty());
        assert_eq!(snapshot.provider_readings.len(), 2);
        assert_eq!(snapshot.provider_readings[0].provider, "gemini");
        assert_eq!(
            snapshot.provider_readings[0].api_provider.as_deref(),
            Some("google")
        );
        assert_eq!(snapshot.provider_readings[1].provider, "grok");
    }

    #[test]
    fn provider_current_reading_preserves_missing_api_provider() {
        let entries = vec![ProviderUsage::healthy(
            "kimi",
            None,
            "oauth",
            Usage {
                primary: Some(window(20.0)),
                ..Default::default()
            },
        )];
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert!(snapshot.windows.is_empty());
        assert_eq!(snapshot.provider_readings.len(), 1);
        assert_eq!(snapshot.provider_readings[0].provider, "kimi");
        assert_eq!(snapshot.provider_readings[0].api_provider, None);
    }

    #[test]
    fn labeled_account_carries_canonical_provider_for_the_join() {
        let entries = vec![healthy_canon(
            "claude",
            "anthropic",
            Some("00000000-0000-4000-8000-00000000000c".into()),
            Usage {
                primary: Some(window(33.0)),
                ..Default::default()
            },
        )];
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert_eq!(
            snapshot.windows[0].account_ref,
            "00000000-0000-4000-8000-00000000000c"
        );
        assert_eq!(
            snapshot.windows[0].api_provider.as_deref(),
            Some("anthropic")
        );
        assert_eq!(snapshot.windows[0].provider, "claude");
        assert_eq!(snapshot.observations[0].observation_state, "usable");
    }

    #[test]
    fn healthy_but_windowless_entry_contributes_nothing() {
        let entries = vec![ProviderUsage::healthy(
            "codex",
            Some("account-a".into()),
            "oauth",
            Usage::default(),
        )];
        let snapshot = map_usage_array(&entries, None).unwrap();
        assert!(snapshot.windows.is_empty());
        assert!(snapshot.observations.is_empty());
        assert!(snapshot.provider_readings.is_empty());
        assert_eq!(snapshot.degraded_entries, 0);
    }

    #[test]
    fn secondary_window_with_breakdown_persists_json_and_roundtrips() {
        use astrocyte_core::capacity::apply_snapshot_in_tx;
        use cortexkit_provider_usage::UsageBreakdown;

        let raw = r#"[{"provider":"claude","account":"account-claude","source":"oauth",
            "fetchedAt":"2026-09-28T12:00:00Z",
            "usage":{
                "secondary":{
                    "usedPercent":45.0,
                    "windowMinutes":10080,
                    "breakdown":{
                        "asOf":"2026-09-28T11:55:00Z",
                        "windowStartedAt":"2026-09-21T12:00:00Z",
                        "rows":[
                            {"key":"claude_code","sharePercent":100.0},
                            {"key":"chat","sharePercent":0.0},
                            {"key":"cowork","sharePercent":0.0},
                            {"key":"other","sharePercent":0.0}
                        ]
                    }
                }
            }}]"#;

        let entries: Vec<ProviderUsage> = serde_json::from_str(raw).unwrap();
        let snapshot = map_usage_array(&entries, None).unwrap();
        let mut conn = capacity_conn();
        let tx = conn.transaction().unwrap();
        apply_snapshot_in_tx(&tx, &snapshot, 1_000).unwrap();
        tx.commit().unwrap();

        let stored_json: Option<String> = conn
            .query_row(
                "SELECT breakdown FROM window_sample WHERE provider='claude' AND account_ref='account-claude' AND pool_key='secondary'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        let json_str = stored_json.expect("secondary window breakdown must be stored");
        let decoded: UsageBreakdown =
            serde_json::from_str(&json_str).expect("breakdown must decode as UsageBreakdown");
        assert_eq!(decoded.as_of.as_deref(), Some("2026-09-28T11:55:00Z"));
        assert_eq!(
            decoded.window_started_at.as_deref(),
            Some("2026-09-21T12:00:00Z")
        );
        assert_eq!(decoded.rows.len(), 4);
        assert_eq!(decoded.rows[0].key, "claude_code");
        assert_eq!(decoded.rows[0].share_percent, Some(100.0));
        assert_eq!(decoded.rows[1].key, "chat");
        assert_eq!(decoded.rows[1].share_percent, Some(0.0));
        assert_eq!(decoded.rows[2].key, "cowork");
        assert_eq!(decoded.rows[2].share_percent, Some(0.0));
        assert_eq!(decoded.rows[3].key, "other");
        assert_eq!(decoded.rows[3].share_percent, Some(0.0));
    }

    #[test]
    fn window_without_breakdown_stores_null() {
        use astrocyte_core::capacity::apply_snapshot_in_tx;

        let raw = r#"[{"provider":"claude","account":"account-claude","source":"oauth",
            "fetchedAt":"2026-09-28T12:00:00Z",
            "usage":{
                "secondary":{
                    "usedPercent":45.0,
                    "windowMinutes":10080
                }
            }}]"#;

        let entries: Vec<ProviderUsage> = serde_json::from_str(raw).unwrap();
        let snapshot = map_usage_array(&entries, None).unwrap();
        let mut conn = capacity_conn();
        let tx = conn.transaction().unwrap();
        apply_snapshot_in_tx(&tx, &snapshot, 1_000).unwrap();
        tx.commit().unwrap();

        let stored_json: Option<String> = conn
            .query_row(
                "SELECT breakdown FROM window_sample WHERE provider='claude' AND account_ref='account-claude' AND pool_key='secondary'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(
            stored_json, None,
            "window without breakdown must store NULL"
        );
    }

    #[test]
    fn primary_window_next_to_secondary_with_breakdown_only_secondary_carries_it() {
        use astrocyte_core::capacity::apply_snapshot_in_tx;

        let raw = r#"[{"provider":"claude","account":"account-claude","source":"oauth",
            "fetchedAt":"2026-09-28T12:00:00Z",
            "usage":{
                "primary":{
                    "usedPercent":20.0,
                    "windowMinutes":300
                },
                "secondary":{
                    "usedPercent":45.0,
                    "windowMinutes":10080,
                    "breakdown":{
                        "asOf":"2026-09-28T11:55:00Z",
                        "windowStartedAt":"2026-09-21T12:00:00Z",
                        "rows":[{"key":"claude_code","sharePercent":100.0}]
                    }
                }
            }}]"#;

        let entries: Vec<ProviderUsage> = serde_json::from_str(raw).unwrap();
        let snapshot = map_usage_array(&entries, None).unwrap();
        let mut conn = capacity_conn();
        let tx = conn.transaction().unwrap();
        apply_snapshot_in_tx(&tx, &snapshot, 1_000).unwrap();
        tx.commit().unwrap();

        let primary_breakdown: Option<String> = conn
            .query_row(
                "SELECT breakdown FROM window_sample WHERE provider='claude' AND account_ref='account-claude' AND pool_key='primary'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let secondary_breakdown: Option<String> = conn
            .query_row(
                "SELECT breakdown FROM window_sample WHERE provider='claude' AND account_ref='account-claude' AND pool_key='secondary'",
                [],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(
            primary_breakdown, None,
            "primary window must have NULL breakdown"
        );
        assert!(
            secondary_breakdown.is_some(),
            "secondary window must carry breakdown"
        );
    }

    #[test]
    fn a_named_period_gives_the_length_only_when_the_minutes_are_missing() {
        let mut conn = capacity_conn();
        let entry = |identity: (&str, &str), window: serde_json::Value| -> ProviderUsage {
            let mut entry = serde_json::json!({
                "provider": "provider-a", "source": "api", "fetchedAt": "2026-12-24T11:00:00Z",
                "usage": {"extraRateWindows": [{"id": "limit", "window": window}]}
            });
            entry[identity.0] = identity.1.into();
            serde_json::from_value(entry).unwrap()
        };
        let mut length = |identity, window| {
            persist_entries(&mut conn, &[entry(identity, window)]);
            let (table, field) = match identity.0 {
                "account" => ("window_sample", "account_ref"),
                _ => ("credential_window_sample", "credential_ref"),
            };
            conn.query_row(
                &format!("SELECT window_minutes FROM {table} WHERE {field}=?1"),
                [identity.1],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap()
        };
        for (kind, minutes) in [
            ("hourly", Some(60)),
            ("five_hour", Some(300)),
            ("daily", Some(1_440)),
            ("weekly", Some(10_080)),
            ("monthly", Some(43_200)),
            ("a-later-kind", None),
        ] {
            for field in ["account", "credentialRef"] {
                assert_eq!(
                    length(
                        (field, kind),
                        serde_json::json!({"usedPercent": 8.5, "windowKind": kind})
                    ),
                    minutes,
                    "{field} {kind}"
                );
            }
        }
        assert_eq!(
            length(
                ("account", "stated"),
                serde_json::json!({"usedPercent": 8.5, "windowKind": "monthly", "windowMinutes": 40_320})
            ),
            Some(40_320)
        );
        assert_eq!(
            length(
                ("account", "neither"),
                serde_json::json!({"usedPercent": 8.5})
            ),
            None
        );
    }

    // The account-attribution join belongs to the report surface, not this mapper.
}
