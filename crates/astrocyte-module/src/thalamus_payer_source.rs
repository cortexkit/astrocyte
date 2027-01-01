//! Durable payer facts mirrored before any THALAMUS transcript is read.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use std::time::{Duration, SystemTime};

use astrocyte_core::{
    app_rules::{App, PayerMain},
    attempt_usage::{
        decode_attempt_usage, decode_single_model_attempt_usage, SingleModelAttemptUsage,
    },
    budget_holds::{RunIdentity, RunSpender},
    claude_part,
    fact::{event_id, ChargeBasis},
    ingest::{EventRecordRequest, IngestError, StepDetail},
    opencode_provider,
    plan_credit::{self, PlanCredit, StatedSignIn},
    report::DISMISSED_WITHOUT_COUNTS,
    run_event::budget_ends,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::{
    harness_drain::{self, DrainMode, HarnessSource},
    read_marks, SetAsideRecord, SourceDrainError,
};
use crate::state::{CallDelivery, SharedState};

#[path = "thalamus_payer_source/carry.rs"]
pub(crate) mod carry;
#[path = "thalamus_payer_reread.rs"]
mod reread;

pub(crate) const SOURCE_KEY: &str = "thalamus-payer";
// A payer row for a main request can point to an event from an app's session
// transcript. Calls recorded by the payer reader itself all use one producer.
const ROWLESS_PRODUCER: &str = App::Antigravity.rules().producer;
const PAGE_LIMIT: i64 = 512;
#[cfg(test)]
thread_local! {
    static SESSION_ROWS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
const LATE_MAIN_LOOKUP_SQL: &str = "SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)
    OR EXISTS(SELECT 1 FROM thalamus_payer_coverage WHERE kind=?2 AND identity=?1)";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Stamp(Option<(u64, SystemTime)>, Option<(u64, SystemTime)>);

fn stamp(path: &Path) -> Result<Stamp, String> {
    fn one(path: &Path) -> Result<Option<(u64, SystemTime)>, String> {
        match astrocyte_readers::read_io::metadata(path) {
            Ok(meta) => Ok(Some((
                meta.len(),
                meta.modified().map_err(|e| e.to_string())?,
            ))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("inspect payer store {}: {e}", path.display())),
        }
    }
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    Ok(Stamp(one(path)?, one(Path::new(&wal))?))
}

/// A stopped or failed module may still have rows to deliver. Only a complete
/// listing without the module ends the wait when its store has disappeared.
fn payer_module_removed(state: &SharedState) -> bool {
    let Some(access) = state.catalog_access() else {
        return false;
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return false;
    };
    const BUDGET: Duration = Duration::from_secs(1);
    runtime.block_on(async {
        let reply = tokio::time::timeout(BUDGET, async {
            let consumer = access.connect(BUDGET).await.ok()?;
            let catalog = consumer
                .catalog_snapshot(Some("thalamus-harness"))
                .await
                .ok()?;
            Some(catalog.catalog_complete == Some(true) && catalog.modules.is_empty())
        })
        .await;
        matches!(reply, Ok(Some(true)))
    })
}

pub(crate) struct ThalamusPayerSource {
    path: PathBuf,
    last_read: Mutex<Option<Stamp>>,
    reread: Mutex<reread::Queue>,
}

impl ThalamusPayerSource {
    pub(crate) fn from_data_home(home: PathBuf) -> Self {
        Self {
            path: home.join("cortexkit/thalamus-harness/payer/payer.db"),
            last_read: Mutex::default(),
            reread: Mutex::default(),
        }
    }

    fn drain(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<(), SourceDrainError> {
        if !self.path.is_absolute() {
            return Err("payer store data home must be absolute".to_string().into());
        }
        let observed = stamp(&self.path)?;
        let mut last = self
            .last_read
            .lock()
            .map_err(|_| "payer read hint lock poisoned".to_string())?;
        if !mode.is_full() && last.as_ref() == Some(&observed) {
            return Ok(());
        }
        if mode.is_full() {
            harness_drain::record_source_discovery(
                state,
                SOURCE_KEY,
                self.path.display(),
                observed.0.is_some(),
            );
        }
        if observed.0.is_none() {
            if mode.is_full() {
                let seen = harness_drain::was_read_before(state, SOURCE_KEY)?;
                // Ask only while a call actually waits. Do not let a missing
                // disk, a daemon still starting or a failed read release it.
                let no_more_rows = !seen
                    || (state.payer_waiting().values().any(|&count| count > 0)
                        && payer_module_removed(state));
                state.ordered_write(|tx| {
                    tx.execute(
                        "DELETE FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                    )
                    .map_err(sql)?;
                    // A missing *previously read* store can return with old
                    // unread rows even after uninstall. Do not authorize deletion.
                    if !seen {
                        store_watermark_in_tx(tx, at)?;
                    }
                    Ok(((), true))
                })?;
                state.set_aside_watch().forget(SOURCE_KEY);
                if no_more_rows {
                    state.note_payer_read(at);
                }
            }
            *last = Some(observed);
            return Ok(());
        }
        mode.ensure_runtime(state, SOURCE_KEY)?;
        let mut sessions_loaded = None;
        loop {
            if stop.load(Ordering::Relaxed) {
                return Err(SourceDrainError::Stopped);
            }
            let cursor = state.with_conn(|conn| {
                conn.query_row(
                    "SELECT incarnation,through_seq,link_through_seq FROM thalamus_payer_cursor WHERE singleton=1",
                    [],
                    |row| Ok(Cursor {
                        incarnation: row.get(0)?,
                        through: row.get(1)?,
                        link_through: row.get(2)?,
                    }),
                )
                .optional()
                .map_err(sql)
            })?;
            // The external read ends, including its read transaction and file handle,
            // before the ledger write starts.
            let page = read_page(&self.path, cursor.as_ref(), sessions_loaded.as_ref())?;
            if stop.load(Ordering::Relaxed) {
                return Err(SourceDrainError::Stopped);
            }
            let complete = !page.filling_links && page.through >= page.high_water;
            let moved = cursor.as_ref().is_none_or(|cursor| {
                cursor.incarnation != page.incarnation
                    || cursor.through != page.through
                    || cursor.link_through != page.link_through
            });
            let (newly_seen, newly_read, ended, claude_changed) = mode.write(state, SOURCE_KEY, |tx| {
                harness_drain::ensure_runtime_row_in_tx(tx,SOURCE_KEY).map_err(sql)?;
                for session in &page.sessions {
                    tx.execute("INSERT OR IGNORE INTO thalamus_payer_session(harness,session,owner_principal,declared_at_ms) VALUES (?1,?2,?3,?4)",params![session.harness,session.session,session.owner,session.declared_at]).map_err(sql)?;
                }
                let mut evidence = page.evidence.clone();
                let mut newly_read = 0;
                let mut claude_changed = false;
                let mut ended = std::collections::BTreeSet::new();
                for record in &page.evidence {
                    count_coverage(tx,"set_aside",&record.locator)?;
                }
                for record in &page.rows {
                    if !page.filling_links && mirror(tx, &page.incarnation, record)? {
                        claude_changed |= record.harness == "claude-code" && record.request_kind == "main";
                        if let Some(reason) = record_row(state,tx,record,at)? {
                            evidence.push(SetAsideRecord {locator:format!("{}:seq:{}:attempt:{}",self.path.display(),record.seq,record.attempt_id),reason, spending_missing: true });
                            count_coverage(tx,"set_aside",&record.attempt_id)?;
                        } else {
                            newly_read += 1;
                        }
                    }
                    ended.extend(record_run_link(tx, record)?);
                }
                let newly_seen = harness_drain::record_set_aside_in_tx(tx,SOURCE_KEY,&evidence,at)?;
                if moved {
                    tx.execute("INSERT INTO thalamus_payer_cursor(singleton,incarnation,through_seq,link_through_seq) VALUES (1,?1,?2,?3) ON CONFLICT(singleton) DO UPDATE SET incarnation=excluded.incarnation,through_seq=excluded.through_seq,link_through_seq=excluded.link_through_seq",params![page.incarnation,page.through,page.link_through]).map_err(sql)?;
                }
                // Not a mark for the end of the tick: the transcripts read right after
                // this decide by the time of this read whether a call's payer is known.
                tx.execute("UPDATE source_runtime SET lineage=?2,consumed_ordinal=?3,high_water_ordinal=?4,last_success_ms=?5,pending_known=?6,pending_unknown=0 WHERE source_key=?1",params![SOURCE_KEY,page.incarnation,page.through,page.high_water,at,page.high_water.saturating_sub(page.through)]).map_err(sql)?;
                if complete {
                    store_watermark_in_tx(tx,at)?;
                }
                Ok(((newly_seen,newly_read,ended,claude_changed),None))
            })?;
            if claude_changed {
                state.note_claude_payer_rows();
            }
            state.retire_ended_runs(ended);
            // Most payer rows only say who paid for a call that a transcript
            // reader records. Compare unreadable rows with the rows that were
            // read, since a healthy source can go an hour without a call.
            state
                .set_aside_watch()
                .note(SOURCE_KEY, at, &newly_seen, newly_read);
            let snapshot = sessions_loaded.get_or_insert_with(SessionSnapshot::default);
            if snapshot.incarnation != page.incarnation {
                snapshot.keys.clear();
            }
            snapshot.incarnation = page.incarnation;
            snapshot.keys.extend(
                page.sessions
                    .into_iter()
                    .map(|session| (session.harness, session.session)),
            );
            if complete {
                state.note_payer_read(at);
                *last = Some(observed);
                return Ok(());
            }
        }
    }
}

impl HarnessSource for ThalamusPayerSource {
    fn source_key(&self) -> &'static str {
        SOURCE_KEY
    }
    fn drain_for_health(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let mut pending = self
            .reread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Err(error) = reread::page(state, &mut pending, at) {
            tracing::warn!(source = SOURCE_KEY, %error, "reading set-aside records again failed");
        }
        drop(pending);
        self.drain(state, at, stop, DrainMode::Full)?;
        Ok(None)
    }
    fn drain_fast(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        self.drain(state, at, stop, DrainMode::Fast)
    }
}

#[derive(Clone, Debug)]
struct Session {
    harness: String,
    session: String,
    owner: Option<String>,
    declared_at: i64,
}

#[derive(Default)]
struct SessionSnapshot {
    incarnation: String,
    keys: HashSet<(String, String)>,
}

fn session_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Session> {
    #[cfg(test)]
    SESSION_ROWS_READ.with(|count| count.set(count.get() + 1));
    Ok(Session {
        harness: row.get(0)?,
        session: row.get(1)?,
        owner: row.get(2)?,
        declared_at: row.get(3)?,
    })
}

#[derive(Clone, Debug)]
struct Record {
    seq: i64,
    attempt_id: String,
    harness: String,
    session: String,
    request_kind: String,
    step_ref: Option<String>,
    recorded_at: i64,
    provider: String,
    model: String,
    // A payer row can leave the producer's basis unstated (SQL NULL).
    charge_basis: Option<String>,
    auth_selection: String,
    account_ref: Option<String>,
    outcome: Option<String>,
    provider_request_id: Option<String>,
    provider_response_id: Option<String>,
    usage_json: Option<String>,
    admission_id: Option<String>,
    plan_credit: Option<PlanCredit>,
    sign_in: SignIn,
    run_link: Option<RunLink>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SignIn {
    provider: Option<String>,
    method: Option<String>,
}

impl SignIn {
    fn read(row: &rusqlite::Row<'_>, provider: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            provider: row.get(provider)?,
            method: row.get(provider + 1)?,
        })
    }

    fn stated(&self) -> StatedSignIn<'_> {
        StatedSignIn {
            provider: self.provider.as_deref(),
            method: self.method.as_deref(),
        }
    }
}

#[derive(Clone, Debug)]
struct RunLink {
    turn_id: String,
    run_id: Option<String>,
}

impl Record {
    /// Reads payer facts from either the external store or the mirror. Run links
    /// are decoded separately because a bad link does not invalidate the payer.
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: row.get(0)?,
            attempt_id: row.get(1)?,
            harness: row.get(2)?,
            session: row.get(3)?,
            request_kind: row.get(4)?,
            step_ref: row.get(5)?,
            recorded_at: row.get(6)?,
            provider: row.get(7)?,
            model: row.get(8)?,
            charge_basis: row.get(9)?,
            auth_selection: row.get(10)?,
            account_ref: row.get(11)?,
            outcome: row.get(12)?,
            provider_request_id: row.get(13)?,
            provider_response_id: row.get(14)?,
            usage_json: row.get(15)?,
            admission_id: row.get(16)?,
            plan_credit: read_plan_credit(row, 17)?,
            sign_in: SignIn::read(row, 19)?,
            run_link: None,
        })
    }
}

fn read_plan_credit(row: &rusqlite::Row<'_>, paid: usize) -> rusqlite::Result<Option<PlanCredit>> {
    let paid_credits = match row.get::<_, Option<i64>>(paid)? {
        None => false,
        Some(1) => true,
        Some(other) => return Err(rusqlite::Error::IntegralValueOutOfRange(paid, other)),
    };
    let provider_paid_credits = match row.get::<_, Option<i64>>(paid + 1)? {
        None => None,
        Some(0) => Some(false),
        Some(1) => Some(true),
        Some(other) => return Err(rusqlite::Error::IntegralValueOutOfRange(paid + 1, other)),
    };
    Ok(PlanCredit::new(paid_credits, provider_paid_credits))
}

struct Cursor {
    incarnation: String,
    through: i64,
    link_through: Option<i64>,
}

struct Page {
    incarnation: String,
    through: i64,
    high_water: i64,
    link_through: Option<i64>,
    filling_links: bool,
    sessions: Vec<Session>,
    rows: Vec<Record>,
    evidence: Vec<SetAsideRecord>,
}

fn sql(error: rusqlite::Error) -> String {
    error.to_string()
}

fn store_watermark_in_tx(tx: &Transaction<'_>, at: i64) -> Result<(), String> {
    read_marks::store_in_tx(tx, SOURCE_KEY, at.saturating_sub(60_000), at)
}

fn read_page(
    path: &Path,
    cursor: Option<&Cursor>,
    sessions_loaded: Option<&SessionSnapshot>,
) -> Result<Page, String> {
    let conn =
        astrocyte_readers::read_io::connect(path.to_str().ok_or("payer store path is not UTF-8")?)
            .map_err(sql)?;
    let tx = conn.unchecked_transaction().map_err(sql)?;
    let meta = |key: &str| {
        tx.query_row("SELECT value FROM payer_meta WHERE key=?1", [key], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql)
    };
    let version = meta("schema_version")?;
    let admission_column = match version.as_str() {
        "1" => "NULL",
        "2" => "admission_id",
        _ => {
            return Err(format!(
                "unknown payer schema_version {}",
                harness_drain::bounded_producer_string(&version)
            ))
        }
    };
    let incarnation = meta("incarnation")?;
    if incarnation.is_empty() {
        return Err("payer incarnation is empty".into());
    }
    let cursor = cursor.filter(|old| old.incarnation == incarnation);
    let after = cursor.map_or(0, |old| old.through);
    let link_through = cursor.and_then(|old| old.link_through);
    let high_water = tx
        .query_row("SELECT COALESCE(MAX(seq),0) FROM payer_record", [], |row| {
            row.get::<_, i64>(0)
        })
        .map_err(sql)?
        .max(after);
    // Schema 2 also exists without the turn columns. Only advance the fill
    // cursor when both columns are available in this read snapshot.
    const SIGN_IN_PROVIDER: &str = "sign_in_provider";
    const SIGN_IN_METHOD: &str = "sign_in_method";
    let (
        has_links,
        has_paid_credits,
        has_provider_paid_credits,
        has_sign_in_provider,
        has_sign_in_method,
    ) = tx
        .query_row(
            "SELECT COUNT(*) FILTER (WHERE name IN ('turn_id','run_id'))=2,
                    COUNT(*) FILTER (WHERE name='paid_credits')=1,
                    COUNT(*) FILTER (WHERE name='provider_paid_credits')=1,
                    COUNT(*) FILTER (WHERE name=?1)=1,
                    COUNT(*) FILTER (WHERE name=?2)=1
             FROM pragma_table_info('payer_record')",
            [SIGN_IN_PROVIDER, SIGN_IN_METHOD],
            |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, bool>(4)?,
                ))
            },
        )
        .map_err(sql)?;
    let filling_links = has_links && link_through.unwrap_or(0) < after;
    let (page_after, page_end) = if filling_links {
        (link_through.unwrap_or(0), after)
    } else {
        (after, high_water)
    };
    // Session declarations are independent of the record page. Mirror their
    // snapshot once per drain, including declarations with no records yet.
    // A changed incarnation names a replaced or restored payer history, so
    // its session snapshot must be loaded again even within the same drain.
    let reused = sessions_loaded.filter(|snapshot| snapshot.incarnation == incarnation);
    let mut sessions = if reused.is_some() {
        Vec::new()
    } else {
        tx.prepare("SELECT harness,session,owner_principal,declared_at_ms FROM payer_session")
            .map_err(sql)?
            .query_map([], session_row)
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?
    };
    let link_columns = if has_links {
        "turn_id,run_id"
    } else {
        "NULL AS turn_id,NULL AS run_id"
    };
    let paid_credits = if has_paid_credits {
        "paid_credits"
    } else {
        "NULL AS paid_credits"
    };
    let provider_paid_credits = if has_provider_paid_credits {
        "provider_paid_credits"
    } else {
        "NULL AS provider_paid_credits"
    };
    let sign_in_provider = if has_sign_in_provider {
        SIGN_IN_PROVIDER
    } else {
        "NULL"
    };
    let sign_in_method = if has_sign_in_method {
        SIGN_IN_METHOD
    } else {
        "NULL"
    };
    let mut statement = tx
        .prepare(&format!(
            "SELECT seq,attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,
                provider,model,charge_basis,auth_selection,account_ref,outcome,
                provider_request_id,provider_response_id,usage_json,{admission_column},
                 {paid_credits},{provider_paid_credits},{sign_in_provider},{sign_in_method},
                 {link_columns}
         FROM payer_record WHERE seq>?1 AND seq<=?2 ORDER BY seq LIMIT ?3"
        ))
        .map_err(sql)?;
    let mut query = statement
        .query(params![page_after, page_end, PAGE_LIMIT])
        .map_err(sql)?;
    let mut through = page_end;
    let mut read = 0;
    let mut rows = Vec::new();
    let mut evidence = Vec::new();
    while let Some(row) = query.next().map_err(sql)? {
        let seq: i64 = row.get(0).map_err(sql)?;
        read += 1;
        if read == PAGE_LIMIT {
            through = seq;
        }
        match Record::from_row(row) {
            Ok(mut record) => {
                match read_run_link(row) {
                    Ok(link) => record.run_link = link,
                    Err(error) => evidence.push(SetAsideRecord {
                        locator: format!(
                            "{}:incarnation:{incarnation}:seq:{seq}:run-link",
                            path.display()
                        ),
                        reason: error.to_string(),
                        spending_missing: false,
                    }),
                }
                rows.push(record);
            }
            Err(error) => evidence.push(SetAsideRecord {
                locator: format!("{}:incarnation:{incarnation}:seq:{seq}", path.display()),
                reason: error.to_string(),
                spending_missing: true,
            }),
        }
    }
    if let Some(snapshot) = reused {
        // THALAMUS may declare a new session while a backlog is being drained.
        // Fetch that declaration before its first record without rescanning
        // declarations already mirrored by an earlier page.
        let mut requested = HashSet::new();
        let mut statement = tx.prepare("SELECT harness,session,owner_principal,declared_at_ms FROM payer_session WHERE harness=?1 AND session=?2").map_err(sql)?;
        for record in &rows {
            let key = (record.harness.clone(), record.session.clone());
            if !snapshot.keys.contains(&key) && requested.insert(key) {
                if let Some(session) = statement
                    .query_row(params![record.harness, record.session], session_row)
                    .optional()
                    .map_err(sql)?
                {
                    sessions.push(session);
                }
            }
        }
    }
    Ok(Page {
        incarnation,
        through: if filling_links { after } else { through },
        high_water,
        link_through: if has_links {
            Some(through)
        } else {
            link_through
        },
        filling_links,
        sessions,
        rows,
        evidence,
    })
}

fn read_run_link(row: &rusqlite::Row<'_>) -> rusqlite::Result<Option<RunLink>> {
    let turn_id: Option<String> = row.get("turn_id")?;
    let run_id: Option<String> = row.get("run_id")?;
    Ok(turn_id.filter(|id| !id.is_empty()).map(|turn_id| RunLink {
        turn_id,
        run_id: run_id.filter(|id| !id.is_empty()),
    }))
}

fn mirror(tx: &Transaction<'_>, incarnation: &str, record: &Record) -> Result<bool, String> {
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM thalamus_payer_record WHERE attempt_id=?1)",
            [&record.attempt_id],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if exists {
        return Ok(false);
    }
    let paid_credits = record
        .plan_credit
        .is_some_and(|credit| credit.paid_credits)
        .then_some(true);
    let provider_paid_credits = record
        .plan_credit
        .and_then(|credit| credit.provider_paid_credits);
    tx.execute(
        "INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,
            step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref,outcome,
            provider_request_id,provider_response_id,usage_json,admission_id,paid_credits,
             provider_paid_credits,sign_in_provider,sign_in_method)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
        params![
            record.attempt_id,
            record.seq,
            incarnation,
            record.harness,
            record.session,
            record.request_kind,
            record.step_ref,
            record.recorded_at,
            record.provider,
            record.model,
            record.charge_basis,
            record.auth_selection,
            record.account_ref,
            record.outcome,
            record.provider_request_id,
            record.provider_response_id,
            record.usage_json,
            record.admission_id,
            paid_credits,
            provider_paid_credits,
            record.sign_in.provider,
            record.sign_in.method,
        ],
    )
    .map_err(sql)?;
    Ok(true)
}

fn record_run_link(tx: &Transaction<'_>, record: &Record) -> Result<Option<RunIdentity>, String> {
    let Some(link) = &record.run_link else {
        return Ok(None);
    };
    // A replacement payer store can replay an attempt. Derive event identities
    // from the immutable mirror, not from potentially different replay fields.
    let payer = tx
        .prepare_cached(
            "SELECT harness,session,request_kind,step_ref,usage_json,model
             FROM thalamus_payer_record AS p WHERE p.attempt_id=?1
             AND NOT EXISTS (SELECT 1 FROM thalamus_payer_run_link WHERE attempt_id=p.attempt_id)",
        )
        .map_err(sql)?
        .query_row([&record.attempt_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .optional()
        .map_err(sql)?;
    let Some((harness, session, kind, step, usage, model)) = payer else {
        return Ok(None);
    };

    let mut calls = call_references(
        &record.attempt_id,
        (&harness, &session),
        &kind,
        step.as_deref(),
        usage.as_deref(),
        &model,
    );
    if let Some((claude_part::PRODUCER, None, step)) = calls.first() {
        // Calls inside the response that were recorded before this link.
        let parts = recorded_parts(tx, step)?;
        calls.extend(
            parts
                .into_iter()
                .map(|part| (claude_part::PRODUCER, None, part)),
        );
    }
    let mut identities = tx
        .prepare_cached("INSERT INTO thalamus_payer_call_identity VALUES (?1,?2)")
        .map_err(sql)?;
    for (producer, lineage, reference) in calls {
        let event = event_id(producer, lineage, &reference)
            .map_err(|error| format!("derive linked payer call identity: {error:?}"))?;
        identities
            .execute(params![record.attempt_id, event])
            .map_err(sql)?;
    }
    tx.execute(
        "INSERT INTO thalamus_payer_run_link(attempt_id,turn_id,run_id) VALUES (?1,?2,?3)",
        params![record.attempt_id, link.turn_id, link.run_id],
    )
    .map_err(sql)?;
    astrocyte_core::step_feed::revise_payer_run_link(
        tx,
        crate::state::now_ms(),
        &record.attempt_id,
    )
    .map_err(sql)?;
    if let Some(run_id) = &link.run_id {
        if budget_ends::thalamus_turn_ended(tx, &link.turn_id).map_err(sql)? {
            return Ok(Some(RunIdentity {
                runner: RunSpender::ThalamusHarness,
                run_id: run_id.clone(),
            }));
        }
    }
    Ok(None)
}

/// Producer, lineage and reference of the calls that a payer row stands for: the
/// transcript's call for a `main` row with a step, or the row's own calls. Empty for
/// a row that can't be read.
fn call_references<'a>(
    attempt: &str,
    (harness, session): (&str, &'a str),
    kind: &str,
    step: Option<&str>,
    usage: Option<&str>,
    model: &str,
) -> Vec<(&'static str, Option<&'a str>, String)> {
    let Some((producer, main)) = payer_harness(harness) else {
        return Vec::new();
    };
    let rowless = records_own_call(main, kind);
    if kind == "main" && !rowless && main_usage(usage).is_ok() {
        // Pi and Claude can store the owner's session on the event, so the stable
        // producer step identifies the transcript call.
        return step
            .map(|step| (producer, None, step.to_owned()))
            .into_iter()
            .collect();
    }
    if !rowless || step.is_some() || attempt.is_empty() {
        return Vec::new();
    }
    let decoded = usage.and_then(|usage| decode_attempt_usage(usage, model).ok());
    decoded.map_or_else(Vec::new, |decoded| {
        (0..decoded.models.len())
            .map(|index| {
                let reference = rowless_ref(attempt, decoded.by_model, index);
                (ROWLESS_PRODUCER, Some(session), reference)
            })
            .collect()
    })
}

/// The recorded calls whose reference begins with a response's reference and a
/// colon (`;` is the character after it). One seek in the ledger's natural key.
const RECORDED_PARTS_SQL: &str = "SELECT producer_ref FROM usage_event
     WHERE producer='claude-code' AND producer_lineage IS NULL
       AND producer_ref>?1||':' AND producer_ref<?1||';'";

/// The references of the recorded calls that were made inside the Claude Code
/// response `step`.
fn recorded_parts(tx: &Transaction<'_>, step: &str) -> Result<Vec<String>, String> {
    let mut parts = tx
        .prepare_cached(RECORDED_PARTS_SQL)
        .map_err(sql)?
        .query_map([step], |row| row.get::<_, String>(0))
        .map_err(sql)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql)?;
    parts.retain(|part| claude_part::response_of(claude_part::PRODUCER, part) == Some(step));
    Ok(parts)
}

/// Give a call that was made inside a Claude Code response the payer attempts of
/// that response, so that Runs shows it in the response's run. Does nothing for
/// any other call.
///
/// Call it just before the call is recorded, in the same transaction. A payer
/// record is mostly read before the transcript, when nobody knows yet which calls
/// the response will have. The store accepts an identity after its attempt's link
/// only as long as the event isn't recorded: recording the event is what queues
/// its run and its hour, and it does so through the identities that exist then.
pub(crate) fn link_part_to_run(
    tx: &Transaction<'_>,
    request: &EventRecordRequest,
) -> Result<(), String> {
    let Some(response) = claude_part::response_of(&request.producer, &request.producer_ref) else {
        return Ok(());
    };
    let identity = |reference: &str| {
        event_id(
            &request.producer,
            request.producer_lineage.as_deref(),
            reference,
        )
        .map_err(|error| format!("derive the identity of a call inside a response: {error:?}"))
    };
    tx.prepare_cached(
        "INSERT INTO thalamus_payer_call_identity(attempt_id,event_id)
         SELECT i.attempt_id,?2 FROM thalamus_payer_call_identity i WHERE i.event_id=?1
           AND NOT EXISTS (SELECT 1 FROM usage_event WHERE event_id=?2)",
    )
    .map_err(sql)?
    .execute(params![
        identity(response)?,
        identity(&request.producer_ref)?
    ])
    .map_err(sql)?;
    Ok(())
}

fn payer_harness(harness: &str) -> Option<(&'static str, PayerMain)> {
    let rules = App::from_payer_name(harness)?.rules();
    Some((rules.producer, rules.payer?.main))
}

fn rowless_kind(harness: &str, kind: &str) -> bool {
    payer_harness(harness).is_some_and(|(_, main)| records_own_call(main, kind))
}

fn records_own_call(main: PayerMain, kind: &str) -> bool {
    (main == PayerMain::Rowless && kind == "main")
        || matches!(
            kind,
            "keep_warm"
                | "prime"
                | "resend_first_attempt"
                | "failed_before_row"
                | "title"
                | "compaction_hook"
                | "generate"
                | "fork_answer"
        )
}

fn rowless_ref(attempt: &str, by_model: bool, index: usize) -> String {
    if by_model {
        format!("{attempt}#{}", index + 1)
    } else {
        attempt.to_owned()
    }
}

pub(crate) fn count_coverage(
    tx: &Transaction<'_>,
    kind: &str,
    identity: &str,
) -> Result<(), String> {
    tx.execute(
        "INSERT OR IGNORE INTO thalamus_payer_coverage(kind,identity) VALUES (?1,?2)",
        params![kind, identity],
    )
    .map_err(sql)?;
    Ok(())
}

fn record_row(
    state: &SharedState,
    tx: &Transaction<'_>,
    record: &Record,
    at: i64,
) -> Result<Option<String>, String> {
    let Some((producer, main)) = payer_harness(&record.harness) else {
        return Ok(Some("unknown payer harness".into()));
    };
    let rowless = records_own_call(main, &record.request_kind);
    if record.request_kind == "main" && !rowless {
        if let Err(reason) = main_usage(record.usage_json.as_deref()) {
            return Ok(Some(reason));
        }
        if let Some(step) = &record.step_ref {
            mark_conflicts(tx, &record.harness, &record.session, step, at)?;
            // Transcript readers derive the event ID from the producer and step
            // reference with no lineage value. Probe that ID, not the producer's history.
            let id = event_id(producer, None, step)
                .map_err(|error| format!("derive transcript call identity: {error:?}"))?;
            let mut lookup = tx.prepare(LATE_MAIN_LOOKUP_SQL).map_err(sql)?;
            let settled: bool = lookup
                .query_row([id.as_str(), DISMISSED_WITHOUT_COUNTS], |row| row.get(0))
                .map_err(sql)?;
            #[cfg(test)]
            lookup_tests::LOOKUP_VM_STEPS.with(|steps| {
                steps.set(lookup.get_status(rusqlite::StatementStatus::VmStep));
            });
            if settled {
                count_coverage(tx, "late", &record.attempt_id)?;
            }
        } else {
            count_coverage(tx, "unmatched_main", &record.attempt_id)?;
        }
        return Ok(None);
    }
    if !rowless {
        return Ok(Some(format!(
            "unknown request_kind {}",
            harness_drain::bounded_producer_string(&record.request_kind)
        )));
    }
    if record.step_ref.is_some() {
        return Ok(Some("row-less row must not carry step_ref".into()));
    }
    if record.attempt_id.is_empty() {
        return Ok(Some(
            "row-less payer attempt_id cannot form an empty producer reference".into(),
        ));
    }
    let Some(usage) = &record.usage_json else {
        return Ok(Some("row-less row requires usage_json".into()));
    };
    let decoded = match decode_attempt_usage(usage, &record.model) {
        Ok(decoded) => decoded,
        Err(reason) => return Ok(Some(reason)),
    };
    let owner: Option<String> = tx
        .query_row(
            "SELECT owner_principal FROM thalamus_payer_session WHERE harness=?1 AND session=?2",
            params![record.harness, record.session],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql)?
        .flatten();
    // The mirror keeps the name as Thalamus wrote it; the event uses the vendor.
    let provider = opencode_provider::vendor(record.provider.clone());
    for (index, usage) in decoded.models.into_iter().enumerate() {
        let mut request = EventRecordRequest {
            producer: ROWLESS_PRODUCER.into(),
            producer_lineage: Some(record.session.clone()),
            producer_ref: rowless_ref(&record.attempt_id, decoded.by_model, index),
            prior_event_ref: None,
            harness: Some(record.harness.clone()),
            project_root: None,
            session: Some(record.session.clone()),
            run_ref: None,
            flow_ref: None,
            runner: Some("thalamus".into()),
            work_class: owner.clone(),
            occurred_at_ms: Some(record.recorded_at),
            emitted_at_ms: None,
            terminal_status: record.outcome.clone(),
            attempt_ordinal: None,
            vendor_request_id: record.provider_request_id.clone(),
            provider: Some(provider.clone()),
            model: Some(usage.model),
            account_ref: record.account_ref.clone(),
            auth_selection: Some(record.auth_selection.clone()),
            resolved_credential: None,
            plan_credit: None,
            raw_plan_credit: None,
            budget_request_id: record.admission_id.clone(),
            owner: None,
            charge_basis: basis(record.charge_basis.as_deref()),
            charge_basis_mapping_version: None,
            charge_basis_overrides: None,
            measurements: usage.measurements,
            step_detail: StepDetail {
                estimated_measurements: usage.estimated_measurements,
                ..StepDetail::default()
            },
        };
        plan_credit::attach(&mut request, record.sign_in.stated(), record.plan_credit);
        state
            .record_call_in_tx(tx, &request, at, CallDelivery::Transcript)
            .map_err(|error| format!("record payer call: {:?}", IngestError::from(error)))?;
    }
    Ok(None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PayerMatch {
    Missing,
    Conflict,
    Found {
        basis: ChargeBasis,
        auth: String,
        account: Option<String>,
        plan_credit: Option<Box<PayerCredit>>,
        admission_id: Option<String>,
        cache_split: CacheSplitMatch,
        stopped_usage: Option<Box<SingleModelAttemptUsage>>,
        counted_stop: bool,
        reported_usage: Option<Box<SingleModelAttemptUsage>>,
        provider_model: Option<(String, String)>,
        requested_mode: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PayerCredit {
    provider: String,
    sign_in: SignIn,
    marks: PlanCredit,
}

impl PayerCredit {
    pub(crate) fn attach_to(&self, request: &mut EventRecordRequest, main: bool) {
        let provider = if main {
            Some(self.provider.as_str())
        } else {
            request.provider.as_deref()
        };
        request.plan_credit = plan_credit::evidence_for(
            provider,
            astrocyte_core::charge_basis::paying_credential(request),
            self.sign_in.stated(),
            Some(self.marks),
        );
        request.raw_plan_credit = request.plan_credit.is_none().then_some(self.marks);
        if main && request.plan_credit.is_some() {
            // The payer names the billed provider even when the host uses a local alias.
            request.provider = Some(self.provider.clone());
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheWriteSplit {
    pub(crate) cache_write_5m_tokens: u64,
    pub(crate) cache_write_1h_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheSplitMatch {
    Missing,
    Agreed(CacheWriteSplit),
    Disagreement,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportedCacheWriteSplit {
    cache_write_5m_tokens: u64,
    cache_write_1h_tokens: u64,
    // The tier is validated independently of which counters were reported.
    #[serde(rename = "service_tier_applied")]
    _service_tier_applied: Option<serde::de::IgnoredAny>,
}

#[derive(Default)]
enum MainCounters {
    #[default]
    None,
    CacheSplit(CacheWriteSplit),
    Stopped(Box<SingleModelAttemptUsage>),
    Reported {
        usage: Box<SingleModelAttemptUsage>,
        split: Option<CacheWriteSplit>,
    },
}

#[derive(Default)]
struct MainUsage {
    requested_mode: Option<String>,
    counters: MainCounters,
}

fn main_usage(json: Option<&str>) -> Result<MainUsage, String> {
    let Some(json) = json else {
        return Ok(MainUsage::default());
    };
    let invalid = || "main row must not carry usage_json".to_string();
    let value: serde_json::Value = serde_json::from_str(json).map_err(|_| invalid())?;
    let fields = value.as_object().ok_or_else(invalid)?;
    let tier = fields.get("service_tier_applied");
    let mode = if let Some(tier) = tier {
        let name = tier.as_str().ok_or_else(invalid)?;
        if name.is_empty() || name.len() > 64 || !name.bytes().all(|b| (b' '..=b'~').contains(&b)) {
            return Err(invalid());
        }
        astrocyte_core::catalog_client::stated_mode_condition(Some(name)).map(str::to_owned)
    } else {
        None
    };
    // A request that failed before its provider answered has an empty `usage`.
    let no_counts =
        |usage: &serde_json::Value| usage.as_object().is_some_and(serde_json::Map::is_empty);
    let counts = fields.len() - usize::from(tier.is_some());
    // A row without counters does not change the transcript measurements.
    let counters = if (tier.is_some() && counts == 0)
        || (counts == 1 && fields.get("usage").is_some_and(no_counts))
    {
        MainCounters::None
    } else if fields.contains_key("estimated") {
        MainCounters::Stopped(Box::new(decode_single_model_attempt_usage(&value)?))
    } else if fields.contains_key("usage") {
        let usage = decode_single_model_attempt_usage(&value)?;
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "usage"
                    | "reasoning_included_in_output"
                    | "cache_write_5m_tokens"
                    | "cache_write_1h_tokens"
                    | "service_tier_applied"
            )
        }) {
            return Err(invalid());
        }
        let split = fields
            .get("cache_write_5m_tokens")
            .and_then(serde_json::Value::as_u64)
            .zip(
                fields
                    .get("cache_write_1h_tokens")
                    .and_then(serde_json::Value::as_u64),
            )
            .map(
                |(cache_write_5m_tokens, cache_write_1h_tokens)| CacheWriteSplit {
                    cache_write_5m_tokens,
                    cache_write_1h_tokens,
                },
            );
        MainCounters::Reported {
            usage: Box::new(usage),
            split,
        }
    } else {
        let split: ReportedCacheWriteSplit = serde_json::from_str(json).map_err(|_| invalid())?;
        MainCounters::CacheSplit(CacheWriteSplit {
            cache_write_5m_tokens: split.cache_write_5m_tokens,
            cache_write_1h_tokens: split.cache_write_1h_tokens,
        })
    };
    Ok(MainUsage {
        requested_mode: mode,
        counters,
    })
}

struct MirroredPayer {
    attempt: String,
    charge: Option<String>,
    auth: String,
    account: Option<String>,
    admission_id: Option<String>,
    provider: String,
    model: String,
    plan_credit: Option<PlanCredit>,
    sign_in: SignIn,
    usage: MainUsage,
    counted_stop: bool,
}

impl MirroredPayer {
    fn eligible_credit(&self) -> Option<(&str, PlanCredit)> {
        // A payer row supplies auth_selection, with no separate resolved credential.
        plan_credit::evidence_for(
            Some(&self.provider),
            Some(&self.auth),
            self.sign_in.stated(),
            self.plan_credit,
        )
        .map(|credit| (self.provider.as_str(), credit))
    }
}

fn payer_rows(
    tx: &Connection,
    harness: &str,
    session: &str,
    step: &str,
) -> Result<Vec<MirroredPayer>, String> {
    let mut statement = tx.prepare(
        "SELECT attempt_id,charge_basis,auth_selection,account_ref,usage_json,provider,model,
                admission_id,paid_credits,provider_paid_credits,sign_in_provider,sign_in_method,
                outcome IS NOT NULL AND outcome IN ('cut','failed')
         FROM thalamus_payer_record
         WHERE harness=?1 AND step_ref=?2 AND session=?3 AND request_kind='main' ORDER BY attempt_id",
    ).map_err(sql)?;
    let mut query = statement
        .query(params![harness, step, session])
        .map_err(sql)?;
    let mut rows = Vec::new();
    while let Some(row) = query.next().map_err(sql)? {
        let usage: Option<String> = row.get(4).map_err(sql)?;
        // Invalid main usage remains mirrored as evidence, never as payer facts.
        let Ok(mut usage) = main_usage(usage.as_deref()) else {
            continue;
        };
        // The app can have stored zeros or a start value for a request that didn't
        // finish, so what the provider had reported by then decides.
        let stopped = row.get(12).map_err(sql)?;
        if stopped {
            usage.counters = match usage.counters {
                MainCounters::Reported { usage, .. } if !usage.measurements.is_empty() => {
                    MainCounters::Stopped(usage)
                }
                other => other,
            };
        }
        rows.push(MirroredPayer {
            attempt: row.get(0).map_err(sql)?,
            charge: row.get(1).map_err(sql)?,
            auth: row.get(2).map_err(sql)?,
            account: row.get(3).map_err(sql)?,
            provider: opencode_provider::vendor(row.get(5).map_err(sql)?),
            model: row.get(6).map_err(sql)?,
            admission_id: row.get(7).map_err(sql)?,
            plan_credit: read_plan_credit(row, 8).map_err(sql)?,
            sign_in: SignIn::read(row, 10).map_err(sql)?,
            counted_stop: stopped
                && matches!(&usage.counters,
                MainCounters::Stopped(usage) if !usage.measurements.is_empty()),
            usage,
        });
    }
    Ok(rows)
}

pub(crate) fn payer_match(
    tx: &Connection,
    harness: &str,
    session: &str,
    step: &str,
) -> Result<PayerMatch, String> {
    match_payer_rows(tx, harness, session, step, true)
}

/// A stopped Pi replay compares counters and estimates. In the original
/// session, a late disagreement about the routing or provider plan-credit
/// flags does not invalidate matching counters. A copy in another session
/// still needs agreement on all payer facts.
pub(crate) fn stopped_usage_for_recorded_pi_copy(
    tx: &Transaction<'_>,
    session: &str,
    step: &str,
    same_session: bool,
) -> Result<Option<Box<SingleModelAttemptUsage>>, String> {
    Ok(
        match match_payer_rows(tx, "pi", session, step, !same_session)? {
            PayerMatch::Found { stopped_usage, .. } => stopped_usage,
            PayerMatch::Conflict | PayerMatch::Missing => None,
        },
    )
}

fn match_payer_rows(
    tx: &Connection,
    harness: &str,
    session: &str,
    step: &str,
    compare_credit: bool,
) -> Result<PayerMatch, String> {
    let rows = payer_rows(tx, harness, session, step)?;
    let Some(first) = rows.first() else {
        return Ok(PayerMatch::Missing);
    };
    let requested_mode = &first.usage.requested_mode;
    let plan_credit = if compare_credit {
        first.eligible_credit()
    } else {
        None
    };
    if rows.iter().any(|row| {
        (&row.charge, &row.auth, &row.account) != (&first.charge, &first.auth, &first.account)
            || &row.usage.requested_mode != requested_mode
            || (compare_credit && row.eligible_credit() != plan_credit)
    }) {
        return Ok(PayerMatch::Conflict);
    }
    let mut usages = rows.iter().filter_map(|row| match &row.usage.counters {
        MainCounters::Stopped(usage) => Some((usage, true)),
        MainCounters::Reported { usage, .. } if !usage.measurements.is_empty() => {
            Some((usage, false))
        }
        _ => None,
    });
    let usage = usages.next();
    if usages.any(|other| Some(other) != usage) {
        return Ok(PayerMatch::Conflict);
    }
    let (stopped_usage, reported_usage) = match usage {
        Some((usage, true)) => (Some(usage.clone()), None),
        Some((usage, false)) => (None, Some(usage.clone())),
        None => (None, None),
    };
    // A request with no reported parts cannot contradict a sibling's split,
    // but differing reported parts cannot safely identify one physical request.
    let mut splits = rows.iter().filter_map(|row| match row.usage.counters {
        MainCounters::CacheSplit(split) => Some(split),
        MainCounters::Reported { split, .. } => split,
        _ => None,
    });
    let cache_split = match splits.next() {
        None => CacheSplitMatch::Missing,
        Some(split) if splits.all(|other| other == split) => CacheSplitMatch::Agreed(split),
        Some(_) => CacheSplitMatch::Disagreement,
    };
    // A requested mode needs one agreed catalog model. Without a mode,
    // disagreement about the model does not invalidate the other payer facts.
    let provider_model = (!first.model.is_empty()
        && rows
            .iter()
            .all(|row| row.provider == first.provider && row.model == first.model))
    .then(|| (first.provider.clone(), first.model.clone()));
    if requested_mode.is_some() && provider_model.is_none() {
        return Ok(PayerMatch::Conflict);
    }
    // A missing key says nothing about the hold. Conflicting keys leave only
    // the hold unknown; the payer's other agreed facts still apply.
    let mut admissions = rows.iter().filter_map(|row| row.admission_id.as_ref());
    let admission_id = admissions
        .next()
        .filter(|first| admissions.all(|other| other == *first))
        .cloned();
    Ok(PayerMatch::Found {
        basis: basis(first.charge.as_deref()),
        auth: first.auth.clone(),
        account: first.account.clone(),
        plan_credit: first.plan_credit.filter(|_| compare_credit).map(|marks| {
            Box::new(PayerCredit {
                provider: first.provider.clone(),
                sign_in: first.sign_in.clone(),
                marks,
            })
        }),
        admission_id,
        cache_split,
        stopped_usage,
        counted_stop: rows.iter().any(|row| row.counted_stop),
        reported_usage,
        provider_model,
        requested_mode: requested_mode.clone(),
    })
}

pub(crate) fn mark_conflicts(
    tx: &Transaction<'_>,
    harness: &str,
    session: &str,
    step: &str,
    at: i64,
) -> Result<(), String> {
    if payer_match(tx, harness, session, step)? != PayerMatch::Conflict {
        return Ok(());
    }
    for row in payer_rows(tx, harness, session, step)? {
        let attempt = row.attempt;
        harness_drain::record_set_aside_in_tx(
            tx,
            SOURCE_KEY,
            &[SetAsideRecord {
                locator: format!("payer.db:attempt:{attempt}"),
                reason: format!("conflicting payer facts for {harness} step {step}"),
                spending_missing: false,
            }],
            at,
        )?;
        count_coverage(tx, "set_aside", &attempt)?;
    }
    Ok(())
}

pub(crate) fn basis(value: Option<&str>) -> ChargeBasis {
    match value {
        Some("subscription_included") => ChargeBasis::SubscriptionIncluded,
        Some("metered_api") => ChargeBasis::MeteredApi,
        _ => ChargeBasis::Unknown,
    }
}

#[cfg(test)]
#[path = "thalamus_payer_source_tests.rs"]
mod lookup_tests;

#[cfg(test)]
#[path = "thalamus_payer_gateway_tests.rs"]
mod gateway_tests;

#[cfg(test)]
#[path = "thalamus_payer_schema_tests.rs"]
mod schema_tests;

#[cfg(test)]
#[path = "thalamus_payer_run_link_tests.rs"]
pub(crate) mod run_link_tests;

#[cfg(test)]
#[path = "tests/payer_refusal_fallback_218.rs"]
mod payer_refusal_fallback_218;

#[cfg(test)]
#[path = "tests/antigravity_steps.rs"]
mod antigravity_steps;

#[cfg(test)]
#[path = "tests/antigravity_steps_vectors.rs"]
mod antigravity_steps_vectors;

#[cfg(test)]
#[path = "tests/thalamus_payer_no_charge_basis.rs"]
mod no_charge_basis;

#[cfg(test)]
#[path = "tests/thalamus_stopped_steps.rs"]
mod stopped_steps;

#[cfg(test)]
#[path = "tests/thalamus_speed.rs"]
mod speed_tests;

#[cfg(test)]
#[path = "tests/step_service_levels.rs"]
mod service_level_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::test_state;
    pub(super) use crate::test_support::thalamus_payer::fixture;
    use crate::test_support::thalamus_payer::{
        claude_code_keep_warm_row, insert_recorded_row, open_pi_store, open_store,
    };
    use rusqlite::Connection;
    use serde_json::json;
    use tempfile::TempDir;

    fn insert(store: &Connection, attempt: &str) {
        store.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref,usage_json) VALUES (?1,'pi','session-a','keep_warm',1000,'anthropic','model-a','metered_api','login-a','account-a',?2)", params![attempt,r#"{"usage":{"input_tokens":17,"output_tokens":11,"reasoning_tokens":4,"cache_write_tokens":12},"cache_write_5m_tokens":5,"cache_write_1h_tokens":7,"reasoning_included_in_output":true}"#]).unwrap();
    }

    #[test]
    fn history_scaling_payer_reads_session_set_once_across_pages() {
        let (_home, source, store, state) = fixture();
        for index in 1..12 {
            store
                .execute(
                    "INSERT INTO payer_session VALUES ('pi',?1,'owner',1000)",
                    [format!("session-{index}")],
                )
                .unwrap();
        }
        for index in 0..1_025 {
            insert(&store, &format!("attempt-{index}"));
        }
        SESSION_ROWS_READ.with(|count| count.set(0));
        source
            .drain(&state, 100_000, &AtomicBool::new(false), DrainMode::Full)
            .unwrap();
        let read = SESSION_ROWS_READ.with(std::cell::Cell::get);
        println!("payer sessions=12 pages=3 session_rows_read={read}");
        assert_eq!(read, 12);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_session", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    12
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    1_025
                );
                assert_eq!(
                    conn.query_row("SELECT through_seq FROM thalamus_payer_cursor", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                    1_025
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    1_025
                );
                Ok(())
            })
            .unwrap();
    }

    fn session_watermark(state: &SharedState, at: i64) {
        state.ordered_write(|tx| {
            tx.execute("INSERT INTO read_watermark VALUES ('opencode-thalamus',?1,?1) ON CONFLICT(source_key) DO UPDATE SET watermark_ms=excluded.watermark_ms",[at]).map_err(sql)?;
            Ok(((),true))
        }).unwrap();
    }

    fn served_watermark(state: &SharedState) -> serde_json::Value {
        let principal = subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        };
        crate::ops::watermark_get(state, Some(&principal), serde_json::json!({})).unwrap()
            ["watermark_ms"]
            .clone()
    }

    #[test]
    fn payer_watermark_absent_store_full_pass_serves_session_progress_without_a_lane() {
        let home = TempDir::new().unwrap();
        let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
        let state = test_state();
        session_watermark(&state, 40_000);
        assert!(served_watermark(&state).is_null());
        let health_before = state.public_projection().health(100_000);
        astrocyte_readers::read_io::reset_counts();
        assert_eq!(
            source
                .drain_for_health(&state, 100_000, &AtomicBool::new(false))
                .unwrap(),
            None
        );
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        assert_eq!(astrocyte_readers::read_io::counts().connection_opens, 0);
        let health_after = state.public_projection().health(100_000);
        assert_eq!(health_after.status, health_before.status);
        assert_eq!(health_after.degraded_reason, health_before.degraded_reason);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
        let attempts = crate::state::transaction_attempts_for_test();
        source
            .drain_fast(&state, 200_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(crate::state::transaction_attempts_for_test(), attempts);
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        session_watermark(&state, 120_000);
        source
            .drain_for_health(&state, 200_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(served_watermark(&state), serde_json::json!(120_000));
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT watermark_ms FROM read_watermark WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    140_000
                );
                Ok(())
            })
            .unwrap();
    }

    /// With and without a payer store, a complete pass after the clock was set
    /// back lowers the mark, since rows written from now on carry earlier times.
    #[test]
    fn payer_watermark_follows_a_complete_pass_after_the_clock_was_set_back() {
        let stored = |state: &SharedState| {
            state
                .with_conn(|conn| read_marks::current(conn, SOURCE_KEY, i64::MAX))
                .unwrap()
        };
        let absent_home = TempDir::new().unwrap();
        let absent = ThalamusPayerSource::from_data_home(absent_home.path().to_path_buf());
        let (_home, present, _store, state) = fixture();
        for (source, state) in [(absent, test_state()), (present, state)] {
            for (at, expected) in [(500_000, 440_000), (200_000, 140_000)] {
                source
                    .drain_for_health(&state, at, &AtomicBool::new(false))
                    .unwrap();
                assert_eq!(stored(&state), Some(expected));
            }
        }
    }

    #[test]
    fn payer_watermark_excluded_source_serves_only_session_progress() {
        let state = test_state();
        session_watermark(&state, 40_000);
        let mut config = state.desired_config();
        config.harness_ingest.exclude.push(SOURCE_KEY.into());
        state.publish_desired(config, 1);
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO read_watermark VALUES (?1,1000,61000)",
                    [SOURCE_KEY],
                )
                .map_err(sql)?;
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        let mut config = state.desired_config();
        config.harness_ingest.exclude.clear();
        state.publish_desired(config, 2);
        assert_eq!(served_watermark(&state), serde_json::json!(1000));
    }

    #[test]
    fn payer_watermark_store_appearing_after_absence_cannot_pass_its_uncommitted_first_row() {
        let home = TempDir::new().unwrap();
        let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
        let state = test_state();
        session_watermark(&state, 1_000_000);
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        let store = open_pi_store(home.path());
        store.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,auth_selection) VALUES ('first','pi','session-a','main',NULL,150000,'anthropic','model-a','login')",[]).unwrap();
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        state.ordered_write(|tx| {
            tx.execute_batch("CREATE TRIGGER reject_first_payer BEFORE INSERT ON thalamus_payer_record BEGIN SELECT RAISE(ABORT,'injected mirror failure'); END;").map_err(sql)?;
            Ok(((),true))
        }).unwrap();
        assert!(source
            .drain_for_health(&state, 200_000, &AtomicBool::new(false))
            .is_err());
        assert_eq!(served_watermark(&state), serde_json::json!(40_000));
        state
            .ordered_write(|tx| {
                assert_eq!(
                    tx.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    0
                );
                tx.execute_batch("DROP TRIGGER reject_first_payer;")
                    .map_err(sql)?;
                Ok(((), true))
            })
            .unwrap();
        source
            .drain_for_health(&state, 300_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(served_watermark(&state), serde_json::json!(240_000));
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT attempt_id,recorded_at_ms FROM thalamus_payer_record",
                        [],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                    )
                    .unwrap(),
                    ("first".into(), 150_000)
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn thalamus_payer_rowless_records_and_mirrors_once_with_exact_payer_and_usage() {
        let (_home, source, store, state) = fixture();
        insert(&store, "attempt-a");
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        source
            .drain_for_health(&state, 101_000, &AtomicBool::new(false))
            .unwrap();
        state.with_conn(|conn| {
            let row = conn.query_row("SELECT producer,producer_lineage,producer_ref,session,work_class,charge_basis,auth_selection,account_ref,model FROM usage_event", [], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?,row.get::<_,String>(4)?,row.get::<_,String>(5)?,row.get::<_,String>(6)?,row.get::<_,String>(7)?,row.get::<_,String>(8)?))).unwrap();
            assert_eq!(row,("thalamus-harness".into(),"session-a".into(),"attempt-a".into(),"session-a".into(),"owner-a".into(),"metered_api".into(),"login-a".into(),"account-a".into(),"model-a".into()));
            assert_eq!(conn.query_row("SELECT runner FROM usage_event", [], |r| r.get::<_,String>(0)).unwrap(), "thalamus");
            let measurements = conn.prepare("SELECT role,unit,quantity_units FROM measurement ORDER BY role,unit").unwrap().query_map([],|row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,i64>(2)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(measurements,vec![("cache_write".into(),"token_cache_1h".into(),7),("cache_write".into(),"token_cache_5m".into(),5),("input".into(),"token".into(),17),("output".into(),"token".into(),7),("reasoning".into(),"token".into(),4)]);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM usage_event",[],|r|r.get::<_,i64>(0)).unwrap(),1);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record",[],|r|r.get::<_,i64>(0)).unwrap(),1);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM thalamus_payer_session",[],|r|r.get::<_,i64>(0)).unwrap(),1);
            assert_eq!(conn.query_row("SELECT through_seq FROM thalamus_payer_cursor",[],|r|r.get::<_,i64>(0)).unwrap(),1);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn a_rowless_call_with_a_paid_key_is_recorded_under_the_vendors_name() {
        let (_home, source, store, state) = fixture();
        insert(&store, "attempt-a");
        store
            .execute("UPDATE payer_record SET provider='anthropic-platform'", [])
            .unwrap();
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        let names: (String, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT e.provider,p.provider FROM usage_event e,thalamus_payer_record p",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(sql)
            })
            .unwrap();
        assert_eq!(names, ("anthropic".into(), "anthropic-platform".into()));
    }

    const CLAUDE_CODE_SESSION: &str = "6f1c2a4e-0000-4000-8000-000000000001";

    fn replay_claude_code_keep_warm(row: &serde_json::Value, expected_usage: &[(&str, &str, i64)]) {
        let home = TempDir::new().unwrap();
        let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
        let store = open_store(home.path());
        store
            .execute(
                "UPDATE payer_meta SET value=?1 WHERE key='incarnation'",
                [row["incarnation"].as_str().unwrap()],
            )
            .unwrap();
        store
            .execute(
                "INSERT INTO payer_session VALUES ('claude-code',?1,'owner-cc',1000)",
                [CLAUDE_CODE_SESSION],
            )
            .unwrap();
        insert_recorded_row(&store, row);

        let state = test_state();
        for at in [100_000, 101_000] {
            source
                .drain_for_health(&state, at, &AtomicBool::new(false))
                .unwrap();
            state
                .with_conn(|conn| {
                    let set_aside = conn
                        .prepare("SELECT reason FROM set_aside_record")
                        .unwrap()
                        .query_map([], |row| row.get::<_, String>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    assert!(
                        set_aside.is_empty(),
                        "payer row was set aside: {set_aside:?}"
                    );
                    let calls = conn
                        .prepare(
                            "SELECT producer,provider || '/' || model,charge_basis,harness,
                                    session,producer_ref,work_class FROM usage_event",
                        )
                        .unwrap()
                        .query_map([], |row| {
                            Ok([
                                row.get::<_, String>(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                                row.get(6)?,
                            ])
                        })
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    assert_eq!(
                        calls,
                        [[
                            "thalamus-harness",
                            "anthropic/claude-opus-5-5",
                            "subscription_included",
                            "claude-code",
                            CLAUDE_CODE_SESSION,
                            "warm-1",
                            "owner-cc",
                        ]],
                    );
                    let mirrored = conn
                        .query_row(
                            "SELECT step_ref,provider_response_id,usage_json
                             FROM thalamus_payer_record WHERE attempt_id='warm-1'",
                            [],
                            |row| {
                                Ok((
                                    row.get::<_, Option<String>>(0)?,
                                    row.get::<_, Option<String>>(1)?,
                                    row.get::<_, String>(2)?,
                                ))
                            },
                        )
                        .unwrap();
                    assert_eq!(
                        mirrored,
                        (None, None, row["usage_json"].as_str().unwrap().into())
                    );
                    let measurements = conn
                        .prepare(
                            "SELECT role,unit,quantity_units FROM measurement ORDER BY role,unit",
                        )
                        .unwrap()
                        .query_map([], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, i64>(2)?,
                            ))
                        })
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    let measurements: Vec<_> = measurements
                        .iter()
                        .map(|(role, unit, quantity)| (role.as_str(), unit.as_str(), *quantity))
                        .collect();
                    assert_eq!(measurements, expected_usage);
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn charge_basis_thalamus_payer_uses_the_payer_auth_selection() {
        use astrocyte_core::charge_basis::{VaultBasis, VaultBasisSource};
        use serde_json::json;

        let home = TempDir::new().unwrap();
        let store = open_store(home.path());
        let mut row = claude_code_keep_warm_row();
        row["auth_selection"] = json!("oauth:anthropic:fixture");
        row.as_object_mut().unwrap().remove("charge_basis");
        store
            .execute(
                "UPDATE payer_meta SET value=?1 WHERE key='incarnation'",
                [row["incarnation"].as_str().unwrap()],
            )
            .unwrap();
        store
            .execute(
                "INSERT INTO payer_session VALUES ('claude-code',?1,'owner-cc',1000)",
                [CLAUDE_CODE_SESSION],
            )
            .unwrap();
        insert_recorded_row(&store, &row);
        let state = test_state();
        state.replace_vault_charge_bases(
            [(
                "oauth:anthropic:fixture".into(),
                VaultBasis {
                    basis: ChargeBasis::SubscriptionIncluded,
                    source: Some(VaultBasisSource::Plan),
                },
            )]
            .into(),
        );
        crate::ops::dispatch(
            &state,
            crate::ops::OP_SUBSCRIPTION_SET,
            json!({
                "account_ref":"acct-1", "provider":"anthropic", "plan_name":"plan",
                "recurring_cost_minor":100, "currency":"USD", "amount_exponent":2,
                "period":"month", "effective_from":1
            }),
        )
        .unwrap();
        let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(
            crate::state::charge_basis_decisions(&state),
            json!([{
                "producer":"thalamus-harness", "provider":"anthropic", "sign_in_method":"oauth",
                "producer_basis":"unknown", "decided_basis":"subscription_included", "source":"vault:plan"
            }])
        );
        let event_id = state
            .with_conn(|conn| {
                conn.query_row("SELECT event_id FROM usage_event", [], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        crate::ops::dispatch(
            &state,
            crate::ops::OP_EVENT_REPRICE,
            json!({"event_id":event_id}),
        )
        .unwrap();
        let (measurements, covered) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM measurement), count(*) FROM priced_charge
                 WHERE outcome='covered' AND charge_nanos=0",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert!(measurements > 0);
        assert_eq!(covered, measurements);
    }

    #[test]
    fn thalamus_payer_claude_code_keep_warm_records_once() {
        replay_claude_code_keep_warm(
            &claude_code_keep_warm_row(),
            &[
                ("cache_read", "token", 100_000),
                ("cache_write", "token", 0),
                ("input", "token", 3),
                ("output", "token", 0),
            ],
        );
    }

    #[test]
    fn thalamus_payer_claude_code_keep_warm_records_cache_write_splits() {
        use serde_json::{json, Value};

        for (total, five_minutes, one_hour) in [(0, 0, 0), (12, 5, 7)] {
            let mut row = claude_code_keep_warm_row();
            let mut usage: Value =
                serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
            usage["usage"]["cache_write_tokens"] = json!(total);
            usage["cache_write_5m_tokens"] = json!(five_minutes);
            usage["cache_write_1h_tokens"] = json!(one_hour);
            row["usage_json"] = json!(usage.to_string());
            replay_claude_code_keep_warm(
                &row,
                &[
                    ("cache_read", "token", 100_000),
                    ("cache_write", "token_cache_1h", one_hour),
                    ("cache_write", "token_cache_5m", five_minutes),
                    ("input", "token", 3),
                    ("output", "token", 0),
                ],
            );
        }
    }

    /// A fork on a Pi head answers with one model request and writes no
    /// transcript, so its payer row carries the usage and is billed under the
    /// fork's own session, which the store declares with the head's owner.
    #[test]
    fn thalamus_payer_fork_answer_is_billed_once_under_the_fork_session() {
        let (_home, source, store, state) = fixture();
        store
            .execute(
                "INSERT INTO payer_session VALUES ('pi','fork-1','owner-a',1000)",
                [],
            )
            .unwrap();
        insert(&store, "fork-attempt");
        store
            .execute(
                "UPDATE payer_record SET request_kind='fork_answer', session='fork-1'",
                [],
            )
            .unwrap();
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        state
            .with_conn(|conn| {
                let row = conn
                    .query_row(
                        "SELECT session,producer_ref,work_class,COUNT(*) FROM usage_event",
                        [],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, i64>(3)?,
                            ))
                        },
                    )
                    .unwrap();
                assert_eq!(
                    row,
                    ("fork-1".into(), "fork-attempt".into(), "owner-a".into(), 1)
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM set_aside_record", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
    }

    type ForkCall = (String, String, String, String, String);

    /// Records pinned `fork_answer` rows through the real payer drain, after
    /// declaring the fork's session under `harness` with owner `owner-head`.
    /// Returns each call's (session, owner, charge basis, login, account) and
    /// the measurement totals per (role, unit).
    fn record_pinned_fork_rows(
        harness: &str,
        session: &str,
        rows: &[&[u8]],
    ) -> (Vec<ForkCall>, Vec<(String, String, i64)>) {
        let (_home, source, store, state) = fixture();
        store
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,'owner-head',1000)",
                [harness, session],
            )
            .unwrap();
        for bytes in rows {
            let row: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            insert_recorded_row(&store, &row);
        }
        source
            .drain_for_health(&state, 1_700_000_100_000, &AtomicBool::new(false))
            .unwrap();
        state
            .with_conn(|conn| {
                let calls = conn
                    .prepare(
                        "SELECT session,work_class,charge_basis,auth_selection,account_ref
                         FROM usage_event ORDER BY producer_ref",
                    )
                    .unwrap()
                    .query_map([], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                let measurements = conn
                    .prepare(
                        "SELECT role,unit,SUM(quantity_units) FROM measurement
                         GROUP BY role,unit ORDER BY role,unit",
                    )
                    .unwrap()
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                Ok((calls, measurements))
            })
            .unwrap()
    }

    /// Thalamus's `fork_answer` rows from a Pi head, exactly as its payer
    /// write stores them (`tests/vectors/thalamus-pi-fork-payer`, 16 Nov 2026):
    /// a plain answer and one the fork ended at a tool call. Each is billed
    /// once, under the fork's own session with the head's owner, login,
    /// account and charge basis, from the usage the row carries.
    #[test]
    fn thalamus_payer_pinned_pi_fork_answer_rows_bill_once_each() {
        let session = "pi-fork-1b0ac48aa38d4d628974d5872d36585b";
        let (calls, measurements) = record_pinned_fork_rows(
            "pi",
            session,
            &[
                include_bytes!("../tests/vectors/thalamus-pi-fork-payer/fork-answer-plain.json"),
                include_bytes!(
                    "../tests/vectors/thalamus-pi-fork-payer/fork-answer-tool-call-refused.json"
                ),
            ],
        );
        let expected = (
            session.to_owned(),
            "owner-head".to_owned(),
            "subscription_included".to_owned(),
            "cred-head".to_owned(),
            "acct-head".to_owned(),
        );
        assert_eq!(calls, vec![expected.clone(), expected]);
        assert_eq!(
            measurements,
            vec![
                ("cache_read".into(), "token".into(), 1_800),
                ("cache_write".into(), "token".into(), 60),
                ("input".into(), "token".into(), 24),
                ("output".into(), "token".into(), 14),
            ]
        );
    }

    /// The Pi rows again after Thalamus added Pi's one-hour cache-write
    /// count (`tests/vectors/thalamus-pi-fork-payer-v2`, 17 Nov 2026). Each
    /// row's 10 five-minute and 20 one-hour tokens sum to its 30-token cache
    /// write, so both writes are recorded per lifetime and none at the plain
    /// rate; everything else bills as in the first version.
    #[test]
    fn thalamus_payer_pinned_pi_fork_answer_rows_record_the_cache_split() {
        let session = "pi-fork-683ff27bb28b45ed8f3347da118fcef3";
        let (calls, measurements) = record_pinned_fork_rows(
            "pi",
            session,
            &[
                include_bytes!("../tests/vectors/thalamus-pi-fork-payer-v2/fork-answer-plain.json"),
                include_bytes!(
                    "../tests/vectors/thalamus-pi-fork-payer-v2/fork-answer-tool-call-refused.json"
                ),
            ],
        );
        let expected = (
            session.to_owned(),
            "owner-head".to_owned(),
            "subscription_included".to_owned(),
            "cred-head".to_owned(),
            "acct-head".to_owned(),
        );
        assert_eq!(calls, vec![expected.clone(), expected]);
        assert_eq!(
            measurements,
            vec![
                ("cache_read".into(), "token".into(), 1_800),
                ("cache_write".into(), "token_cache_1h".into(), 40),
                ("cache_write".into(), "token_cache_5m".into(), 20),
                ("input".into(), "token".into(), 24),
                ("output".into(), "token".into(), 14),
            ]
        );
    }

    /// The same rows from a Claude Code head
    /// (`tests/vectors/thalamus-cc-fork-payer`, 16 Nov 2026). The plain answer
    /// carries a five-minute/one-hour split that sums to its cache write, so
    /// that write is recorded per lifetime; the other answer wrote no cache.
    #[test]
    fn thalamus_payer_pinned_claude_code_fork_answer_rows_bill_once_each() {
        let session = "cc-fork-917493cc71544054a0a8e9a0f01dd278";
        let (calls, measurements) = record_pinned_fork_rows(
            "claude-code",
            session,
            &[
                include_bytes!("../tests/vectors/thalamus-cc-fork-payer/fork-answer-plain.json"),
                include_bytes!(
                    "../tests/vectors/thalamus-cc-fork-payer/fork-answer-tool-call-refused.json"
                ),
            ],
        );
        let expected = (
            session.to_owned(),
            "owner-head".to_owned(),
            "subscription_included".to_owned(),
            "oauth:anthropic:one".to_owned(),
            "acct-1".to_owned(),
        );
        assert_eq!(calls, vec![expected.clone(), expected]);
        assert_eq!(
            measurements,
            vec![
                ("cache_read".into(), "token".into(), 1_700),
                ("cache_write".into(), "token".into(), 0),
                ("cache_write".into(), "token_cache_1h".into(), 20),
                ("cache_write".into(), "token_cache_5m".into(), 10),
                ("input".into(), "token".into(), 1_012),
                ("output".into(), "token".into(), 57),
            ]
        );
    }

    #[test]
    fn thalamus_payer_fallback_records_and_prices_each_model_once() {
        use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
        use fusiform_protocol::{
            CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse,
        };
        use serde_json::json;
        use std::sync::Arc;
        struct Catalog;
        impl CatalogConnection for Catalog {
            fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
                Ok(serde_json::from_value(json!({"source":"fixture","catalog_version":1,"model_count":2,"era_count":1,"recent_polls":[]})).unwrap())
            }
            fn catalog_get(
                &self,
                request: CatalogGetRequest,
            ) -> Result<CatalogGetResponse, CatalogCallError> {
                if request.at_ms == Some(0) {
                    return Err(CatalogCallError {
                        code: "no_coverage".into(),
                        message: "fusiform's history begins at 1".into(),
                    });
                }
                let rate = |units| json!({"state":"priced","units":units,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}});
                Ok(serde_json::from_value(json!({"source":"fixture","resolved_at_ms":request.at_ms,"catalog_version":1,"models":{"anthropic/model-a":{"rate.input":rate(3_000_000_000_i64),"rate.output":rate(6_000_000_000_i64)},"anthropic/model-b":{"rate.input":rate(5_000_000_000_i64),"rate.output":rate(7_000_000_000_i64)}},"withheld":[],"uncertain":[],"overridden":[]})).unwrap())
            }
        }
        let (_home, source, store, state) = fixture();
        insert(&store, "fallback");
        store.execute("UPDATE payer_record SET usage_json=?1",[r#"{"usage_by_model":[{"model_used":"model-a","usage":{"input_tokens":2,"output_tokens":3}},{"model_used":"model-b","usage":{"input_tokens":4,"output_tokens":5}}]}"#]).unwrap();
        state
            .install_catalog(Some(CatalogClient::connect(Arc::new(Catalog)).unwrap()))
            .unwrap();
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        source
            .drain_for_health(&state, 101_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(
            super::super::price_unpriced_events(&state, 102_000, &AtomicBool::new(false)).unwrap(),
            2
        );
        state.with_conn(|conn| {
            let actual = conn.prepare("SELECT producer_ref,model,SUM(charge_nanos) FROM usage_event JOIN priced_charge USING(event_key) GROUP BY event_key ORDER BY producer_ref").unwrap().query_map([],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,i64>(2)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert_eq!(actual,vec![("fallback#1".into(),"model-a".into(),24_000),("fallback#2".into(),"model-b".into(),55_000)]);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn thalamus_payer_absence_removes_runtime_without_opening_a_store() {
        let (_home, source, store, state) = fixture();
        drop(store);
        std::fs::remove_file(&source.path).unwrap();
        harness_drain::ensure_runtime_row(&state, SOURCE_KEY).unwrap();
        astrocyte_readers::read_io::reset_counts();
        assert_eq!(
            source
                .drain_for_health(&state, 100_000, &AtomicBool::new(false))
                .unwrap(),
            None
        );
        assert_eq!(astrocyte_readers::read_io::counts().connection_opens, 0);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn a_failed_main_row_without_counts_names_the_payer_of_its_step() {
        let (_home, source, store, state) = fixture();
        for (step, usage) in [
            ("failed", json!({"usage":{}})),
            (
                "failed-fast",
                json!({"usage":{}, "service_tier_applied":"fast"}),
            ),
            ("wrong", json!({"usage":{"unknown_tokens":1}})),
            ("empty", json!({})),
        ] {
            let row = json!({
                "attempt_id":step, "harness":"opencode", "session":"session-a",
                "request_kind":"main", "step_ref":step, "recorded_at_ms":1_000,
                "provider":"anthropic", "model":"model-a", "auth_selection":"login-a",
                "outcome":"failed", "usage_json":usage.to_string(),
            });
            insert_recorded_row(&store, &row);
        }
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        let matches = ["failed", "failed-fast", "wrong", "empty"].map(|step| {
            state
                .ordered_write(|tx| {
                    let found = payer_match(tx, "opencode", "session-a", step)?;
                    let PayerMatch::Found {
                        auth,
                        cache_split: CacheSplitMatch::Missing,
                        stopped_usage: None,
                        requested_mode,
                        ..
                    } = found
                    else {
                        return Ok((None, false));
                    };
                    Ok((Some((auth, requested_mode)), false))
                })
                .unwrap()
        });
        let login = |mode: Option<&str>| Some(("login-a".to_owned(), mode.map(str::to_owned)));
        assert_eq!(matches, [login(None), login(Some("fast")), None, None]);
        let set_aside: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM set_aside_record", [], |row| {
                    row.get(0)
                })
                .map_err(sql)
            })
            .unwrap();
        assert_eq!(set_aside, 2, "wrong counts and an empty object");
    }

    #[tokio::test]
    async fn a_missing_payer_store_needs_a_complete_module_listing_to_end_a_wait() {
        use crate::test_support::{fake_daemon, read_peer_request, HANG_GUARD};
        use serde_json::json;
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        use subc_transport::{auth::authenticate_server, write_frame};
        use tokio::io::AsyncWriteExt;

        let (_home, source, store, state) = fixture();
        let stop = AtomicBool::new(false);
        source.drain_for_health(&state, 100_000, &stop).unwrap();
        drop(store);
        std::fs::remove_file(&source.path).unwrap();
        session_watermark(&state, 1_000_000);
        state.set_payer_waiting("pi", 1);
        let (listener, path, connection) = fake_daemon("payer-removal", 51, 52);
        state.install_test_catalog_path(path.clone());
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        let fake = tokio::spawn(async move {
            for (known, listed) in [
                (None, false),
                (Some(false), false),
                (Some(true), true),
                (Some(true), false),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                authenticate_server(
                    &mut stream,
                    &connection.key,
                    &connection.daemon_id,
                    &connection.daemon_ver,
                    HANG_GUARD,
                )
                .await
                .unwrap();
                let request = read_peer_request(&mut stream).await.unwrap();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
                    json!({"op":"catalog.list", "module_id":"thalamus-harness"})
                );
                let mut reply =
                    json!({"op":"catalog.list", "generation":1, "modules":[],"subc_ops":[]});
                if let Some(known) = known {
                    reply["catalog_complete"] = json!(known);
                }
                if listed {
                    reply["modules"] = json!([{"module_id":"thalamus-harness", "state":"stopped", "roles":[], "control_ops":[]}]);
                }
                let frame = Frame::build(
                    FrameType::Response,
                    Flags::new(false, Priority::Passive, false),
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    serde_json::to_vec(&reply).unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &frame).await.unwrap();
                stream.flush().await.unwrap();
                // Keep the connection until the reader drops its runtime. An
                // earlier close starts a reconnect for the previous listing.
                let mut sink = tokio::io::sink();
                let _ = tokio::io::copy(&mut stream, &mut sink).await;
            }
        });
        let checks = tokio::task::spawn_blocking(move || {
            for now in [200_000, 300_000, 400_000, 500_000] {
                source.drain_for_health(&state, now, &stop).unwrap();
                assert_eq!(
                    state.payer_read_at(),
                    Some(if now == 500_000 { now } else { 100_000 })
                );
                assert_eq!(
                    served_watermark(&state),
                    json!(40_000),
                    "an uninstall does not permit deletion"
                );
            }
        });
        tokio::time::timeout(HANG_GUARD, checks)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(HANG_GUARD, fake)
            .await
            .unwrap()
            .unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn only_a_payer_store_that_was_never_there_counts_as_read_when_the_module_is_unknown() {
        let absent = TempDir::new().unwrap();
        let state = test_state();
        ThalamusPayerSource::from_data_home(absent.path().to_path_buf())
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(state.payer_read_at(), Some(100_000), "never installed");

        let (_home, source, store, state) = fixture();
        let stop = AtomicBool::new(false);
        source.drain_for_health(&state, 100_000, &stop).unwrap();
        assert_eq!(state.payer_read_at(), Some(100_000));
        store
            .execute(
                "UPDATE payer_meta SET value='3' WHERE key='schema_version'",
                [],
            )
            .unwrap();
        source.drain_for_health(&state, 200_000, &stop).unwrap_err();
        assert_eq!(state.payer_read_at(), Some(100_000), "a new schema");
        drop(store);
        std::fs::remove_file(&source.path).unwrap();
        state.set_payer_waiting("pi", 1);
        let before = state
            .with_conn(|conn| read_marks::current(conn, SOURCE_KEY, 300_000))
            .unwrap();
        assert_eq!(before, Some(40_000));
        source.drain_for_health(&state, 300_000, &stop).unwrap();
        assert_eq!(state.payer_read_at(), Some(100_000), "gone");
        assert_eq!(
            state
                .with_conn(|conn| read_marks::current(conn, SOURCE_KEY, 300_000))
                .unwrap(),
            before
        );
    }

    #[test]
    fn thalamus_payer_unknown_schema_reads_nothing_and_malformed_usage_is_evidence() {
        let (_home, source, store, state) = fixture();
        insert(&store, "bad");
        store
            .execute(
                "UPDATE payer_meta SET value='3' WHERE key='schema_version'",
                [],
            )
            .unwrap();
        assert!(source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .is_err());
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
        store.execute_batch("UPDATE payer_meta SET value='1' WHERE key='schema_version'; UPDATE payer_record SET usage_json='not JSON';").unwrap();
        insert(&store, "good");
        source
            .drain_for_health(&state, 101_000, &AtomicBool::new(false))
            .unwrap();
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row("SELECT producer_ref FROM usage_event", [], |row| row
                        .get::<_, String>(0))
                        .unwrap(),
                    "good"
                );
                let (location, reason): (String, String) = conn
                    .query_row(
                        "SELECT locator,reason FROM set_aside_record WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                assert!(location.contains("seq:1:attempt:bad"));
                assert!(!reason.is_empty());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn safeguard_thalamus_unknown_request_kind_is_bounded() {
        const MARKER: &str = "REQUEST_KIND_VALUE_MUST_NOT_BE_STORED";
        let (_home, source, store, state) = fixture();
        let kind = format!("line\n\"{}{MARKER}", "x".repeat(80));
        store
            .execute(
                "INSERT INTO payer_record(
                    attempt_id,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection
                 ) VALUES ('bad','pi','session-a',?1,1000,'anthropic','model-a','login-a')",
                [kind],
            )
            .unwrap();

        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();

        let reason: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT reason FROM set_aside_record WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert!(reason.contains("unknown request_kind"), "{reason}");
        assert!(reason.contains("line\\n\\\""), "{reason}");
        assert!(reason.contains("truncated"), "{reason}");
        assert!(!reason.contains(MARKER), "{reason}");
    }

    #[test]
    fn safeguard_thalamus_unknown_schema_version_is_bounded() {
        const MARKER: &str = "SCHEMA_VERSION_VALUE_MUST_NOT_BE_STORED";
        let (_home, source, store, state) = fixture();
        let version = format!("line\n\"{}{MARKER}", "x".repeat(80));
        store
            .execute(
                "UPDATE payer_meta SET value=?1 WHERE key='schema_version'",
                [version],
            )
            .unwrap();

        crate::refresher::run_iteration_with_harness(&state, &[], &source, &AtomicBool::new(false));

        let reason = state.producer_degraded_reason(SOURCE_KEY).unwrap();
        assert!(reason.contains("unknown payer schema_version"), "{reason}");
        assert!(reason.contains("line\\n\\\""), "{reason}");
        assert!(reason.contains("truncated"), "{reason}");
        assert!(!reason.contains(MARKER), "{reason}");
    }

    #[test]
    fn thalamus_payer_unreadable_attempt_identity_keeps_later_rows_and_progress() {
        let (_home, source, store, state) = fixture();
        insert(&store, "");
        insert(&store, "valid");
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT producer_ref FROM usage_event", [], |row| row
                        .get::<_, String>(0))
                        .unwrap(),
                    "valid"
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row("SELECT through_seq FROM thalamus_payer_cursor", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM set_aside_record WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn thalamus_payer_watermark_never_passes_an_uncommitted_mirror() {
        let (_home, source, store, state) = fixture();
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        insert(&store, "attempt-a");
        store
            .execute("UPDATE payer_record SET recorded_at_ms=150000", [])
            .unwrap();
        state.with_conn(|conn| {
            conn.execute_batch("CREATE TRIGGER refuse_payer_call BEFORE INSERT ON usage_event BEGIN SELECT RAISE(ABORT,'injected commit failure'); END;").unwrap();
            Ok(())
        }).unwrap();
        assert!(source
            .drain_for_health(&state, 200_000, &AtomicBool::new(false))
            .is_err());
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT watermark_ms FROM read_watermark WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    40_000
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |row| row
                        .get::<_, i64>(
                        0
                    ))
                    .unwrap(),
                    0
                );
                assert_eq!(
                    conn.query_row("SELECT through_seq FROM thalamus_payer_cursor", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                    0
                );
                conn.execute_batch("DROP TRIGGER refuse_payer_call;")
                    .unwrap();
                Ok(())
            })
            .unwrap();
        source
            .drain_for_health(&state, 200_000, &AtomicBool::new(false))
            .unwrap();
        state.with_conn(|conn| {
            assert_eq!(conn.query_row("SELECT watermark_ms FROM read_watermark WHERE source_key=?1",[SOURCE_KEY],|row| row.get::<_,i64>(0)).unwrap(),140_000);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record",[],|row| row.get::<_,i64>(0)).unwrap(),1);
            assert!(conn.execute("INSERT OR REPLACE INTO thalamus_payer_record SELECT * FROM thalamus_payer_record",[]).is_err());
            Ok(())
        }).unwrap();
    }

    #[test]
    fn thalamus_payer_fast_idle_opens_nothing_and_changed_wal_is_read() {
        let (_home, source, store, state) = fixture();
        store.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        source
            .drain_for_health(&state, 100_001, &AtomicBool::new(false))
            .unwrap();
        astrocyte_readers::read_io::reset_counts();
        source
            .drain_fast(&state, 101_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(astrocyte_readers::read_io::counts().connection_opens, 0);
        insert(&store, "attempt-a");
        source
            .drain_fast(&state, 102_000, &AtomicBool::new(false))
            .unwrap();
        assert_eq!(astrocyte_readers::read_io::counts().connection_opens, 1);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn thalamus_payer_incarnation_reset_replays_low_sequences_without_duplicates() {
        let (_home, source, store, state) = fixture();
        insert(&store, "attempt-a");
        source
            .drain_for_health(&state, 100_000, &AtomicBool::new(false))
            .unwrap();
        store.execute_batch("DELETE FROM payer_record; DELETE FROM sqlite_sequence WHERE name='payer_record'; UPDATE payer_meta SET value='restored' WHERE key='incarnation';").unwrap();
        insert(&store, "attempt-a");
        insert(&store, "attempt-b");
        source
            .drain_for_health(&state, 101_000, &AtomicBool::new(false))
            .unwrap();
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM usage_event", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_record", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT incarnation,through_seq FROM thalamus_payer_cursor",
                        [],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                    )
                    .unwrap(),
                    ("restored".into(), 2)
                );
                Ok(())
            })
            .unwrap();
    }
}
