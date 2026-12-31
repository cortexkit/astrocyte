//! Execution projection for the usage-runs read. The local key registry survives rebuilds;
//! atom ownership, rows, and filter indexes can be recovered from evidence.

use crate::attribution::{JobKey, JobKind, Resolver};
use crate::store::{execute_cached, query_row_cached};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

mod evidence;
mod key_state;
mod queue;
pub mod read;
mod row;
mod status;
mod turn_calls;
use evidence::Atom;

pub use key_state::{replaces, retired_since, RetiredKey};
pub use queue::{drain_batch, has_pending, queued_atoms, DRAIN_BATCH_LIMIT};
pub use status::{tick_status, GoverningInput, Status, StatusSnapshot};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(tag = "runner", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunId {
    Broca { run_id: String },
    Thalamus { turn_id: String },
}

/// A local execution identity. Serve it with the daemon's attested machine ID.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "id",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Identity {
    Job(JobKey),
    Run(RunId),
}

impl Identity {
    /// Decode the identity columns shared by the projection and key registry.
    pub fn from_storage(kind: &str, id: String) -> Result<Self, String> {
        let local = Local::new(kind, id)?;
        Ok(match local.kind {
            "broca" => Self::Run(RunId::Broca { run_id: local.id }),
            "thalamus" => Self::Run(RunId::Thalamus { turn_id: local.id }),
            _ => Self::Job(local.as_job().ok_or("invalid execution job kind")?),
        })
    }

    /// The stable local tie-break in the projection's sort pair.
    pub fn storage_parts(&self) -> (&str, &str) {
        match self {
            Self::Run(RunId::Broca { run_id }) => ("broca", run_id),
            Self::Run(RunId::Thalamus { turn_id }) => ("thalamus", turn_id),
            Self::Job(job) => (job.job_kind.as_str(), &job.id),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Key {
    pub computer: String,
    #[serde(flatten)]
    pub identity: Identity,
}

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // Keep the top-level key closed as well as each variant's nested ID.
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum WireKey {
            Job { computer: String, id: WireJob },
            Run { computer: String, id: RunId },
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct WireJob {
            job_kind: JobKind,
            id: String,
        }
        let (computer, identity) = match WireKey::deserialize(d)? {
            WireKey::Job { computer, id } => (
                computer,
                Identity::Job(JobKey {
                    job_kind: id.job_kind,
                    id: id.id,
                }),
            ),
            WireKey::Run { computer, id } => (computer, Identity::Run(id)),
        };
        if computer.trim().is_empty() || identity.storage_parts().1.trim().is_empty() {
            return Err(serde::de::Error::custom("empty execution key member"));
        }
        Ok(Self { computer, identity })
    }
}

// Match the database's (kind,id) ordering, independent of Rust enum order.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Local {
    kind: &'static str,
    id: String,
}

impl Local {
    fn new(kind: &str, id: String) -> Result<Self, String> {
        Ok(Self {
            kind: match kind {
                "broca" => "broca",
                "thalamus" => "thalamus",
                "worker" => "worker",
                "seat" => "seat",
                "sidekick" => "sidekick",
                _ => return Err(format!("invalid execution kind {kind}")),
            },
            id,
        })
    }

    fn read(row: &Row<'_>) -> rusqlite::Result<(String, String)> {
        Ok((row.get(0)?, row.get(1)?))
    }

    fn job(job: &JobKey) -> Self {
        Self {
            kind: job.job_kind.as_str(),
            id: job.id.clone(),
        }
    }

    fn as_job(&self) -> Option<JobKey> {
        let job_kind = match self.kind {
            "worker" => JobKind::Worker,
            "seat" => JobKind::Seat,
            "sidekick" => JobKind::Sidekick,
            _ => return None,
        };
        Some(JobKey {
            job_kind,
            id: self.id.clone(),
        })
    }
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Input {
    source: String,
    name: String,
}

impl Input {
    pub(crate) fn new(source: &str, name: &str) -> Self {
        Self {
            source: source.into(),
            name: name.into(),
        }
    }

    pub(crate) fn session(runner: &str, name: &str) -> Self {
        Self::new(&format!("session:{runner}"), name)
    }
}

fn sql<T>(result: rusqlite::Result<T>) -> Result<T, String> {
    result.map_err(|error| error.to_string())
}

fn locals<P: rusqlite::Params>(
    conn: &Connection,
    query: &str,
    params: P,
) -> Result<BTreeSet<Local>, String> {
    let mut statement = sql(conn.prepare_cached(query))?;
    let rows = sql(statement.query_map(params, Local::read))?;
    sql(rows.collect::<rusqlite::Result<Vec<_>>>())?
        .into_iter()
        .map(|(kind, id)| Local::new(&kind, id))
        .collect()
}

/// The revision shared by list cursors, visible rows, and notices.
pub fn revision(conn: &Connection) -> rusqlite::Result<i64> {
    query_row_cached(
        conn,
        "SELECT revision FROM execution_revision WHERE id=1",
        [],
        |r| r.get(0),
    )
}

#[derive(Default)]
struct Revision(Option<i64>);

impl Revision {
    fn changed(&mut self, conn: &Connection) -> Result<i64, String> {
        if let Some(revision) = self.0 {
            return Ok(revision);
        }
        let revision = sql(query_row_cached(
            conn,
            "UPDATE execution_revision SET revision=revision+1 WHERE id=1 RETURNING revision",
            [],
            |r| r.get(0),
        ))?;
        self.0 = Some(revision);
        Ok(revision)
    }
}

#[derive(Default)]
pub(crate) struct Changes {
    jobs: BTreeSet<Local>,
    pub(crate) inputs: BTreeSet<Input>,
}

impl Changes {
    pub(crate) fn job(&mut self, key: &JobKey) {
        self.jobs.insert(Local::job(key));
    }

    pub(crate) fn apply(mut self, tx: &Transaction<'_>) -> Result<bool, String> {
        let mut affected = BTreeSet::new();
        for input in self.inputs {
            affected.extend(locals(
                tx,
                "SELECT k.kind,k.name FROM execution_input_id i
                 CROSS JOIN execution_dependency d USING(input_id)
                 CROSS JOIN execution_local_id k ON k.local_id=d.execution_id
                 WHERE (i.source,i.name)=(?1,?2)",
                params![input.source, input.name],
            )?);
        }
        let mut atoms = BTreeSet::new();
        for key in affected {
            atoms.extend(members(tx, sql(local_id(tx, key.kind, &key.id))?)?);
            self.jobs.insert(key);
        }
        refresh(tx, atoms, self.jobs, false)
    }
}

pub(crate) fn event(tx: &Transaction<'_>, runner: &str, id: &str) -> Result<(), String> {
    refresh(
        tx,
        BTreeSet::from([Local::new(runner, id.to_owned())?]),
        BTreeSet::new(),
        false,
    )?;
    Ok(())
}

// Rebuild records first-list key state before reconstructing rows. Serving
// uses the bounded drain instead, so it can commit and release the writer.
fn drain(tx: &Transaction<'_>) -> Result<bool, String> {
    let atoms = locals(tx, "SELECT runner,atom FROM execution_dirty_atom", [])?;
    let jobs = locals(tx, "SELECT kind,id FROM execution_dirty_job", [])?;
    refresh(tx, atoms, jobs, false)
}

/// Recompute the projection without deleting the local key registry or
/// changing the fixed sort pairs. The caller owns the transaction.
pub fn rebuild(tx: &Transaction<'_>) -> Result<(), String> {
    let atoms = locals(
        tx,
        "SELECT 'broca',run_id FROM run_event WHERE runner='broca'
        UNION SELECT 'thalamus',turn_id FROM run_event WHERE runner='thalamus'
        UNION SELECT 'broca',run_id FROM run_end_learned
        UNION SELECT 'broca',run_ref FROM usage_event WHERE run_ref IS NOT NULL AND run_ref<>''
            AND (runner='broca' OR (runner IS NULL AND producer='broca'))
         UNION SELECT 'thalamus',turn_id FROM thalamus_payer_call_run
         UNION SELECT 'thalamus',turn_id FROM execution_turn_calls
         UNION SELECT 'thalamus',turn_id FROM execution_new_call",
        [],
    )?;
    // Discard cached calls before draining: the drain can register a fixed sort
    // pair, which must also be based on the ledger rather than a stale summary.
    sql(tx.execute_batch("DELETE FROM execution_turn_calls;"))?;
    drain(tx)?;
    let keys = locals(
        tx,
        "SELECT k.kind,k.name FROM execution_key e JOIN execution_local_id k ON k.local_id=e.execution_id
         UNION SELECT job_kind,job_id FROM job_fact",
        [],
    )?;
    sql(tx.execute_batch("DELETE FROM execution_atom; DELETE FROM execution_dependency;"))?;
    refresh(tx, atoms, keys, true)?;
    Ok(())
}

fn members(conn: &Connection, execution_id: i64) -> Result<BTreeSet<Local>, String> {
    locals(
        conn,
        "SELECT k.kind,k.name FROM execution_atom a CROSS JOIN execution_local_id k ON k.local_id=a.atom_id
         WHERE a.execution_id=?1",
        [execution_id],
    )
}

pub(crate) fn local_id(conn: &Connection, kind: &str, name: &str) -> rusqlite::Result<i64> {
    let mut select =
        conn.prepare_cached("SELECT local_id FROM execution_local_id WHERE (kind,name)=(?1,?2)")?;
    if let Some(id) = select
        .query_row(params![kind, name], |row| row.get(0))
        .optional()?
    {
        return Ok(id);
    }
    conn.prepare_cached(
        "INSERT INTO execution_local_id(kind,name) VALUES(?1,?2) RETURNING local_id",
    )?
    .query_row(params![kind, name], |row| row.get(0))
}

fn refresh(
    tx: &Transaction<'_>,
    atoms: BTreeSet<Local>,
    keys: BTreeSet<Local>,
    rebuilding: bool,
) -> Result<bool, String> {
    let mut revision = Revision::default();
    refresh_group(tx, atoms, keys, rebuilding, &mut revision)?;
    Ok(revision.0.is_some())
}

fn refresh_group(
    tx: &Transaction<'_>,
    atoms: BTreeSet<Local>,
    mut keys: BTreeSet<Local>,
    rebuilding: bool,
    revision: &mut Revision,
) -> Result<(), String> {
    let mut moved = BTreeMap::new();
    let mut turn_evidence = BTreeMap::new();
    for atom in atoms {
        let atom_id = sql(local_id(tx, atom.kind, &atom.id))?;
        let old_owner = sql(query_row_cached(
            tx,
            "SELECT k.kind,k.name FROM execution_atom a
                 CROSS JOIN execution_local_id k ON k.local_id=a.execution_id WHERE a.atom_id=?1",
            [atom_id],
            Local::read,
        )
        .optional())?
        .map(|(kind, id)| Local::new(&kind, id))
        .transpose()?;
        keys.extend(old_owner.iter().cloned());
        let evidence = Atom::read(tx, &atom)?;
        let owner = if let Some(evidence) = evidence {
            let facts = evidence.attribution(tx, &mut Resolver::default(), evidence.first)?;
            let owner = facts.job().map_or_else(|| atom.clone(), Local::job);
            keys.insert(owner.clone());
            let execution_id = sql(local_id(tx, owner.kind, &owner.id))?;
            let changed = sql(execute_cached(
                tx,
                "INSERT INTO execution_atom (atom_id,execution_id,session_ref,session,run_id,payer_harness)
                 VALUES (?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(atom_id) DO UPDATE SET execution_id=?2,session_ref=?3,session=?4,run_id=?5,payer_harness=?6
                 WHERE (execution_id,session_ref,session,run_id,payer_harness) IS NOT (?2,?3,?4,?5,?6)",
                params![atom_id,execution_id,evidence.session_ref.as_ref().or(facts.payer_ref.as_ref()),evidence.session,evidence.run_id,evidence.payer_harness],
            ))? != 0;
            if changed && !rebuilding {
                revision.changed(tx)?;
            }
            if atom.kind == "thalamus" {
                turn_evidence.insert(atom.clone(), evidence);
            }
            Some(owner)
        } else {
            if sql(execute_cached(
                tx,
                "DELETE FROM execution_atom WHERE atom_id=?1",
                [atom_id],
            ))? != 0
            {
                revision.changed(tx)?;
            }
            None
        };
        // Keep any key listed for this atom on its own, even while a job owns it.
        keys.insert(atom.clone());
        moved.insert(atom.clone(), owner);
        sql(execute_cached(
            tx,
            "DELETE FROM execution_dirty_atom WHERE runner=?1 AND atom=?2",
            params![atom.kind, atom.id],
        ))?;
    }
    for key in keys {
        let owner = moved
            .get(&key)
            .and_then(Option::as_ref)
            .filter(|owner| *owner != &key);
        row::refresh(tx, &key, owner, revision, &mut turn_evidence)?;
        if key.as_job().is_some() {
            sql(execute_cached(
                tx,
                "DELETE FROM execution_dirty_job WHERE kind=?1 AND id=?2",
                params![key.kind, key.id],
            ))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
