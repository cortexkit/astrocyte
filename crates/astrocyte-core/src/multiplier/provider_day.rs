//! Discovery and append-only writes for a provider's complete day.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, Transaction};
use serde::Serialize;

use super::{clamp_nanos, insert_row, millis_to_nanos, MultiplierError, Observation};

#[derive(Clone, Copy)]
pub struct ProviderDay<'a> {
    pub provider: &'a str,
    pub day: &'a str,
    pub interval_start_ms: i64,
    pub interval_end_ms: i64,
}

#[derive(PartialEq, Eq)]
pub struct ProviderDayVersion {
    recorded: bool,
    heads: BTreeMap<(String, String), i64>,
}

pub fn check_complete(interval_end_ms: i64, snapshot_at_ms: i64) -> Result<(), MultiplierError> {
    if interval_end_ms > snapshot_at_ms {
        return Err(MultiplierError::Refused {
            code: "invalid_range",
            message: "the multiplier interval has not ended".into(),
        });
    }
    Ok(())
}

fn interval_ns(start: i64, end: i64) -> (i64, i64) {
    (
        clamp_nanos(millis_to_nanos(start)),
        clamp_nanos(millis_to_nanos(end)),
    )
}

// Seek the next primary-key prefix rather than scanning its rows. Discovery
// follows the number of distinct streams and providers, not rows per stream
// or recorded days per provider.
const PROVIDERS_SQL: &str = "WITH RECURSIVE
     account_providers(provider) AS (
         SELECT (SELECT provider FROM window_sample ORDER BY provider LIMIT 1)
         UNION ALL
         SELECT (SELECT provider FROM window_sample WHERE provider>p.provider ORDER BY provider LIMIT 1)
         FROM account_providers p WHERE p.provider IS NOT NULL
     ), accounts(provider, login) AS (
         SELECT provider, (SELECT account_ref FROM window_sample WHERE provider=p.provider ORDER BY account_ref LIMIT 1)
         FROM account_providers p WHERE p.provider IS NOT NULL
         UNION ALL
         SELECT provider, (SELECT account_ref FROM window_sample WHERE provider=a.provider AND account_ref>a.login ORDER BY account_ref LIMIT 1)
         FROM accounts a WHERE a.login IS NOT NULL
     ), account_pools(provider, login, pool) AS (
         SELECT provider, login, (SELECT pool_key FROM window_sample WHERE provider=a.provider AND account_ref=a.login ORDER BY pool_key LIMIT 1)
         FROM accounts a WHERE a.login IS NOT NULL
         UNION ALL
         SELECT provider, login, (SELECT pool_key FROM window_sample WHERE provider=p.provider AND account_ref=p.login AND pool_key>p.pool ORDER BY pool_key LIMIT 1)
         FROM account_pools p WHERE p.pool IS NOT NULL
     ), credential_providers(provider) AS (
         SELECT (SELECT provider FROM credential_window_sample ORDER BY provider LIMIT 1)
         UNION ALL
         SELECT (SELECT provider FROM credential_window_sample WHERE provider>p.provider ORDER BY provider LIMIT 1)
         FROM credential_providers p WHERE p.provider IS NOT NULL
     ), credentials(provider, login) AS (
         SELECT provider, (SELECT credential_ref FROM credential_window_sample WHERE provider=p.provider ORDER BY credential_ref LIMIT 1)
         FROM credential_providers p WHERE p.provider IS NOT NULL
         UNION ALL
         SELECT provider, (SELECT credential_ref FROM credential_window_sample WHERE provider=c.provider AND credential_ref>c.login ORDER BY credential_ref LIMIT 1)
         FROM credentials c WHERE c.login IS NOT NULL
     ), credential_pools(provider, login, pool) AS (
         SELECT provider, login, (SELECT pool_key FROM credential_window_sample WHERE provider=c.provider AND credential_ref=c.login ORDER BY pool_key LIMIT 1)
         FROM credentials c WHERE c.login IS NOT NULL
         UNION ALL
         SELECT provider, login, (SELECT pool_key FROM credential_window_sample WHERE provider=p.provider AND credential_ref=p.login AND pool_key>p.pool ORDER BY pool_key LIMIT 1)
         FROM credential_pools p WHERE p.pool IS NOT NULL
     ), person_providers(provider) AS (
         SELECT (SELECT provider FROM person_window_sample ORDER BY provider LIMIT 1)
         UNION ALL
         SELECT (SELECT provider FROM person_window_sample WHERE provider>p.provider ORDER BY provider LIMIT 1)
         FROM person_providers p WHERE p.provider IS NOT NULL
     ), person_accounts(provider, login) AS (
         SELECT provider, (SELECT account_ref FROM person_window_sample WHERE provider=p.provider ORDER BY account_ref LIMIT 1)
         FROM person_providers p WHERE p.provider IS NOT NULL
         UNION ALL
         SELECT provider, (SELECT account_ref FROM person_window_sample WHERE provider=a.provider AND account_ref>a.login ORDER BY account_ref LIMIT 1)
         FROM person_accounts a WHERE a.login IS NOT NULL
     ), person_pools(provider, login, pool) AS (
         SELECT provider, login, (SELECT pool_key FROM person_window_sample WHERE provider=a.provider AND account_ref=a.login ORDER BY pool_key LIMIT 1)
         FROM person_accounts a WHERE a.login IS NOT NULL
         UNION ALL
         SELECT provider, login, (SELECT pool_key FROM person_window_sample WHERE provider=p.provider AND account_ref=p.login AND pool_key>p.pool ORDER BY pool_key LIMIT 1)
         FROM person_pools p WHERE p.pool IS NOT NULL
     ), marked_providers(provider) AS (
         SELECT (SELECT quota_provider FROM multiplier_provider_day ORDER BY quota_provider LIMIT 1)
         UNION ALL
         SELECT (SELECT quota_provider FROM multiplier_provider_day WHERE quota_provider>p.provider ORDER BY quota_provider LIMIT 1)
         FROM marked_providers p WHERE p.provider IS NOT NULL
     )
     SELECT p.provider FROM account_pools p WHERE p.pool IS NOT NULL AND EXISTS (
         SELECT 1 FROM window_sample s WHERE s.provider=p.provider AND s.account_ref=p.login
           AND s.pool_key=p.pool AND s.fetched_at_instant BETWEEN ?1 AND ?2
     )
     UNION
     SELECT p.provider FROM credential_pools p WHERE p.pool IS NOT NULL AND EXISTS (
         SELECT 1 FROM credential_window_sample s WHERE s.provider=p.provider AND s.credential_ref=p.login
           AND s.pool_key=p.pool AND s.fetched_at_instant BETWEEN ?1 AND ?2
     )
     UNION
     SELECT p.provider FROM person_pools p WHERE p.pool IS NOT NULL AND EXISTS (
         SELECT 1 FROM person_window_sample s WHERE s.provider=p.provider AND s.account_ref=p.login
           AND s.pool_key=p.pool AND s.fetched_at_instant BETWEEN ?1 AND ?2
     )
     UNION
     SELECT p.provider FROM marked_providers p WHERE p.provider IS NOT NULL AND EXISTS (
         SELECT 1 FROM multiplier_provider_day d WHERE d.quota_provider=p.provider AND d.observation_day<=?3
     )
     ORDER BY 1";

/// A row in `multiplier_provider_day` keeps a provider in later days even when
/// its readings disappear. It does not make the provider a candidate for earlier days.
pub fn providers(
    conn: &Connection,
    day: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<String>, MultiplierError> {
    let (start, end) = interval_ns(start_ms, end_ms);
    let mut statement = conn.prepare_cached(PROVIDERS_SQL)?;
    let rows = statement.query_map(params![start, end, day], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Explicit recomputes may name any provider with stored history, including
/// one with only observations recorded before pool scopes were stored.
pub fn known(conn: &Connection, provider: &str) -> Result<bool, MultiplierError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM window_sample WHERE provider=?1)
             OR EXISTS (SELECT 1 FROM credential_window_sample WHERE provider=?1)
             OR EXISTS (SELECT 1 FROM person_window_sample WHERE provider=?1)
             OR EXISTS (SELECT 1 FROM multiplier_observation WHERE quota_provider=?1)
             OR EXISTS (SELECT 1 FROM multiplier_provider_day WHERE quota_provider=?1)",
        [provider],
        |row| row.get(0),
    )?)
}

impl ProviderDay<'_> {
    pub fn has_readings(self, conn: &Connection) -> Result<bool, MultiplierError> {
        let (start, end) = interval_ns(self.interval_start_ms, self.interval_end_ms);
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM window_sample WHERE provider=?1 AND fetched_at_instant BETWEEN ?2 AND ?3)
                 OR EXISTS (SELECT 1 FROM credential_window_sample WHERE provider=?1 AND fetched_at_instant BETWEEN ?2 AND ?3)
                 OR EXISTS (SELECT 1 FROM person_window_sample WHERE provider=?1 AND fetched_at_instant BETWEEN ?2 AND ?3)",
            params![self.provider, start, end],
            |row| row.get(0),
        )?)
    }

    pub fn recorded(self, conn: &Connection) -> Result<bool, MultiplierError> {
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM multiplier_provider_day WHERE quota_provider=?1 AND observation_day=?2)",
            params![self.provider, self.day],
            |row| row.get(0),
        )?)
    }

    /// An outstanding backlog must still be on a head. A clean replacement
    /// repairs the day until a newer observation records another backlog.
    pub fn needs_source_repair(self, conn: &Connection) -> Result<bool, MultiplierError> {
        Ok(conn.query_row(
            "WITH backlog_heads AS (
                 SELECT o.snapshot_at_ms FROM multiplier_observation o
                 WHERE o.quota_provider=?1 AND o.observation_day=?2 AND o.pool_scope IS NOT NULL
                   AND o.source_backlog<>'[]'
                   AND NOT EXISTS (SELECT 1 FROM multiplier_observation child WHERE child.supersedes=o.observation_id)
             ) SELECT EXISTS (SELECT 1 FROM backlog_heads) AND NOT EXISTS (
                 SELECT 1 FROM multiplier_observation o
                 JOIN multiplier_observation child ON child.supersedes=o.observation_id
                 WHERE o.quota_provider=?1 AND o.observation_day=?2 AND o.pool_scope IS NOT NULL
                   AND o.source_backlog<>'[]' AND child.source_backlog='[]'
                   AND NOT EXISTS (
                       SELECT 1 FROM multiplier_observation sibling
                       WHERE sibling.quota_provider=?1 AND sibling.observation_day=?2
                          AND sibling.snapshot_at_ms=child.snapshot_at_ms AND sibling.source_backlog<>'[]'
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM backlog_heads WHERE snapshot_at_ms>child.snapshot_at_ms
                    )
             )",
            params![self.provider, self.day],
            |row| row.get(0),
        )?)
    }

    /// The daily stage must not clear an old backlog just because its source
    /// was removed from the runtime inventory.
    pub fn missing_backlog_sources(
        self,
        conn: &Connection,
    ) -> Result<Vec<String>, MultiplierError> {
        let mut statement = conn.prepare_cached(
            "SELECT DISTINCT backlog.value
             FROM multiplier_observation o CROSS JOIN json_each(o.source_backlog) backlog
             WHERE o.quota_provider=?1 AND o.observation_day=?2 AND o.pool_scope IS NOT NULL
               AND o.source_backlog<>'[]'
               AND NOT EXISTS (SELECT 1 FROM multiplier_observation child WHERE child.supersedes=o.observation_id)
               AND NOT EXISTS (SELECT 1 FROM source_runtime r WHERE r.source_key=backlog.value)",
        )?;
        let rows = statement.query_map(params![self.provider, self.day], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The provider-day marker and all pool observations commit together. A recompute that
    /// recorded the day while its facts were being read wins over a daily tick.
    pub fn record(
        self,
        tx: &Transaction<'_>,
        snapshot_at_ms: i64,
        rows: &[Observation],
    ) -> Result<bool, MultiplierError> {
        check_complete(self.interval_end_ms, snapshot_at_ms)?;
        if self.recorded(tx)? {
            return Ok(false);
        }
        self.check_rows(rows)?;
        for row in rows {
            insert_row(tx, row, None)?;
        }
        self.mark_recorded(tx, snapshot_at_ms)?;
        Ok(true)
    }

    /// Only reconcile against the marker and heads captured with the inputs.
    /// A concurrent writer can otherwise cause stale results to retire a pool.
    pub fn reconcile(
        self,
        tx: &Transaction<'_>,
        snapshot_at_ms: i64,
        rows: &[Observation],
        expected: &ProviderDayVersion,
    ) -> Result<Option<Vec<Recomputed>>, MultiplierError> {
        check_complete(self.interval_end_ms, snapshot_at_ms)?;
        self.check_rows(rows)?;
        let current = self.version(tx)?;
        if current != *expected {
            return Ok(None);
        }
        let ProviderDayVersion {
            recorded,
            mut heads,
        } = current;
        let mut appended = Vec::new();
        for row in rows {
            let key = (
                row.plan.clone().unwrap_or_default(),
                row.window_pool_key.clone(),
            );
            let supersedes = heads.remove(&key);
            let observation_id = insert_row(tx, row, supersedes)?;
            appended.push(self.recomputed(
                key.0,
                observation_id,
                supersedes,
                row.multiplier,
                row.fee_multiplier,
            ));
        }
        for ((plan, _), head) in heads {
            let id = retire(tx, head, snapshot_at_ms)?;
            appended.push(self.recomputed(plan, id, Some(head), None, None));
        }
        if !recorded {
            self.mark_recorded(tx, snapshot_at_ms)?;
        }
        Ok(Some(appended))
    }

    fn check_rows(self, rows: &[Observation]) -> Result<(), MultiplierError> {
        let mut keys = BTreeSet::new();
        for row in rows {
            if row.quota_provider != self.provider
                || row.observation_day != self.day
                || row.interval_start_ms != self.interval_start_ms
                || row.interval_end_ms != self.interval_end_ms
                || row.pool_scope.is_none()
                || row.plan.is_none()
                || !keys.insert((&row.plan, &row.window_pool_key))
            {
                return Err(MultiplierError::InvalidObservation(
                    "a provider day needs one scoped row per plan and window pool".into(),
                ));
            }
        }
        Ok(())
    }

    fn mark_recorded(self, tx: &Transaction<'_>, at_ms: i64) -> Result<(), MultiplierError> {
        tx.execute(
            "INSERT INTO multiplier_provider_day (quota_provider, observation_day, recorded_at_ms)
             VALUES (?1,?2,?3)",
            params![self.provider, self.day, at_ms],
        )?;
        Ok(())
    }

    /// Read the version in the same transaction as the facts being computed.
    pub fn version(self, conn: &Connection) -> Result<ProviderDayVersion, MultiplierError> {
        let recorded = self.recorded(conn)?;
        let mut statement = conn.prepare_cached(
            "SELECT o.plan, o.window_pool_key, o.observation_id
             FROM multiplier_observation o
             WHERE o.quota_provider=?1 AND o.observation_day=?2 AND o.pool_scope IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM multiplier_observation child WHERE child.supersedes=o.observation_id)",
        )?;
        let rows = statement.query_map(params![self.provider, self.day], |row| {
            Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
        })?;
        Ok(ProviderDayVersion {
            recorded,
            heads: rows.collect::<rusqlite::Result<_>>()?,
        })
    }

    fn recomputed(
        self,
        plan: String,
        observation_id: i64,
        supersedes: Option<i64>,
        multiplier: Option<f64>,
        fee_multiplier: Option<f64>,
    ) -> Recomputed {
        Recomputed {
            quota_provider: self.provider.into(),
            observation_day: self.day.into(),
            plan,
            observation_id,
            supersedes,
            multiplier,
            fee_multiplier,
        }
    }
}

#[derive(Serialize)]
pub struct Recomputed {
    quota_provider: String,
    observation_day: String,
    plan: String,
    observation_id: i64,
    supersedes: Option<i64>,
    multiplier: Option<f64>,
    fee_multiplier: Option<f64>,
}

/// Copy the parent's dated facts without resolving prices for a plan that no
/// longer holds the readings. The measurement columns use unmeasured placeholders.
fn retire(tx: &Transaction<'_>, head: i64, snapshot_at_ms: i64) -> Result<i64, MultiplierError> {
    tx.execute(
        r#"INSERT INTO multiplier_observation (
            quota_provider, observation_day, snapshot_at_ms, interval_start_ms, interval_end_ms,
            token_interval_start_ms, token_interval_end_ms, window_pool_key, window_minutes,
            input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, reasoning_tokens,
            api_nanos, api_nanos_by_model, unpriced_tokens, tokens_outside_quota_coverage,
            base_rate_tier_untested_tokens, subscription_nanos, fee_paid_nanos, delta_percent,
            accounts_included_count, accounts_included, accounts_excluded, excluded_pairs,
            low_resolution, scope_rules, plan_prices, catalog_resolved_at_ms, api_twins,
            reasoning_billed_as_output, error_deflating, error_inflating, multiplier,
            fee_multiplier, supersedes, plan, routing_eligible, eligibility_reasons,
            clean_hours_share, saturated_share, gap_share, unpriced_share, unconfigured_accounts,
            source_backlog, unattributed_event_share, zero_measurement_events, missing_quantity_events,
            pool_scope, pool_models, pool_models_at_ms, pool_member_models, catalog_provider,
            outside_hours
        ) SELECT quota_provider, observation_day, ?2, interval_start_ms, interval_end_ms,
            token_interval_start_ms, token_interval_end_ms, window_pool_key, window_minutes,
            0, 0, 0, 0, 0,
            0, '[]', '[]', 0,
            0, 0, 0, 0,
            0, '[]', '[]', '[]',
            low_resolution, '[]', plan_prices, catalog_resolved_at_ms, '{}',
            '[]', error_deflating, error_inflating, NULL,
            NULL, observation_id, plan, 0, '["pool_retired"]',
            0, 0, 0, 0, '[]',
            '[]', 0, 0, 0,
            pool_scope, pool_models, pool_models_at_ms, pool_member_models, catalog_provider,
            0
        FROM multiplier_observation WHERE observation_id=?1"#,
        params![head, snapshot_at_ms],
    )?;
    Ok(tx.last_insert_rowid())
}

#[cfg(test)]
mod tests {
    use rusqlite::StatementStatus::VmStep;

    use super::*;

    #[test]
    fn idle_provider_discovery_work_stays_bounded_as_history_grows() {
        fn discovery_steps(history: i64) -> i32 {
            let conn = crate::test_support::conn();
            const DAYS: i64 = 86_400_000;
            const END: i64 = 20_000 * DAYS;
            let recent = (END - 6 * DAYS) * super::super::NANOS_PER_MS;
            conn.execute_batch("CREATE TEMP TABLE fixture_days(n INTEGER PRIMARY KEY);")
                .unwrap();
            conn.execute(
                "INSERT INTO fixture_days WITH RECURSIVE n(i) AS (
                     VALUES (1) UNION ALL SELECT i+1 FROM n WHERE i<?1
                 ) SELECT i FROM n",
                [history],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent)
                 SELECT 'account','acct','primary',n,0 FROM fixture_days
                 UNION ALL SELECT 'account','acct','primary',?1,0
                 UNION ALL SELECT 'older','different','secondary',1,0",
                [recent],
            ).unwrap();
            conn.execute(
                "INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,used_percent)
                 SELECT 'credential','api-key','secondary',n,0 FROM fixture_days
                 UNION ALL SELECT 'credential','api-key','secondary',?1,0",
                [recent],
            ).unwrap();
            conn.execute_batch(
                "INSERT INTO multiplier_provider_day
                 SELECT 'carry',date('2024-09-01',printf('-%d days',n)),0 FROM fixture_days
                 UNION ALL SELECT 'future','2024-10-05',0;",
            )
            .unwrap();
            assert_eq!(
                providers(&conn, "2024-10-04", END - 7 * DAYS, END).unwrap(),
                ["account", "carry", "credential"],
            );
            let mut steps = 0;
            for back in (0..7).rev() {
                let end = END - back * DAYS;
                let day = super::super::utc_day(end).unwrap();
                for provider in ["account", "carry", "credential"] {
                    conn.execute(
                        "INSERT INTO multiplier_provider_day VALUES (?1,?2,0)",
                        params![provider, day],
                    )
                    .unwrap();
                }
                conn.prepare_cached(PROVIDERS_SQL)
                    .unwrap()
                    .reset_status(VmStep);
                assert_eq!(
                    providers(&conn, &day, end - 7 * DAYS, end).unwrap(),
                    ["account", "carry", "credential"]
                );
                steps += conn
                    .prepare_cached(PROVIDERS_SQL)
                    .unwrap()
                    .get_status(VmStep);
            }
            steps
        }

        let small = discovery_steps(16);
        let large = discovery_steps(10_000);
        assert!(small > 0);
        assert_eq!(
            small, large,
            "discovery VM steps grew from {small} to {large}"
        );
    }
}
