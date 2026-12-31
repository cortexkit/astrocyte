use super::super::{
    placement::CheckSaved, valid_run_id, RunIdentity, RunSpender, SavedField, ROUTING_MODULE,
};
use super::{decode, encode, CardProof, RequestTerms};
use rusqlite::{params, Connection, Row, Transaction};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LimitKey {
    pub scope: String,
    pub scope_id: String,
    pub period_kind: String,
    pub period_start_ms: i64,
    pub limit_nanos: i64,
}

impl LimitKey {
    pub(in crate::budget_holds) fn is_valid(&self) -> bool {
        self.limit_nanos >= 0
            && matches!(self.period_kind.as_str(), "day" | "month")
            && match self.scope.as_str() {
                "overall" => self.scope_id == "overall",
                "alfonso" | "project" | "sign_in" => !self.scope_id.is_empty(),
                _ => false,
            }
    }

    fn read(row: &Row<'_>, start: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            scope: row.get(start)?,
            scope_id: row.get(start + 1)?,
            period_kind: row.get(start + 2)?,
            period_start_ms: row.get(start + 3)?,
            limit_nanos: row.get(start + 4)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BudgetCard {
    pub card_id: String,
    pub request_id: String,
    pub hold_request_id: String,
    pub hold_id: Option<String>,
    pub limit: LimitKey,
    /// The other limits that an ordinary card names, as they were when it was made.
    /// Empty for a card saved before cards named more than one. A Fonso media card
    /// keeps its limits in `media_context`.
    pub further_limits: Vec<serde_json::Value>,
    pub estimated_nanos: i64,
    pub counted_nanos: i64,
    pub held_nanos: Option<u64>,
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    pub credential_id: Option<String>,
    pub created_at_ms: i64,
    pub sent_state: String,
    pub state: String,
    pub answered_at_ms: Option<i64>,
    pub require_presence: bool,
    pub explain_no_answer: bool,
    pub elicitation_id: Option<String>,
    pub card_expires_at_ms: Option<u64>,
    pub media_context: Option<CardContext>,
    pub filing_request: Option<CardFilingRequest>,
    pub proof: SavedField<CardProof>,
}

impl BudgetCard {
    /// The amount the card asks for, or `None` when the price isn't known.
    /// `estimated_nanos` can't say so: its column doesn't allow a null.
    pub fn estimate(&self) -> Option<i64> {
        let unpriced = self
            .media_context
            .as_ref()
            .is_some_and(|context| context.terms.is_unpriced());
        (!unpriced).then_some(self.estimated_nanos)
    }

    pub fn first_use(&self) -> Option<&super::FirstUse> {
        self.proof.as_ref()?.first_use.as_ref()
    }

    pub fn names_run(&self) -> bool {
        self.filing_request
            .as_ref()
            .is_some_and(|request| request.run.as_ref().is_some())
            || self
                .proof
                .as_ref()
                .is_some_and(|proof| proof.run_mark.as_ref().is_some())
    }

    /// Whether AI Model Routing asked, for a run that a runner takes. The run is
    /// then named by the card's proof, because the module that asked isn't its runner.
    pub fn names_run_for_routing(&self) -> bool {
        self.names_run()
            && self
                .filing_request
                .as_ref()
                .is_some_and(|request| request.spender_module == ROUTING_MODULE)
    }

    pub fn named_run(&self) -> Option<(RunIdentity, &str)> {
        if let Some(mark) = self
            .proof
            .as_ref()
            .and_then(|proof| proof.run_mark.as_ref())
        {
            return Some((mark.run.clone(), &mark.computer));
        }
        let filing = self.filing_request.as_ref()?;
        let question = filing.run.as_ref()?;
        Some((
            RunIdentity {
                runner: RunSpender::from_module(&filing.spender_module)?,
                run_id: question.run_id.clone(),
            },
            &question.computer,
        ))
    }

    /// The reset shown on the original run-naming card, if it was saved.
    pub fn saved_run_reset(&self) -> Option<i64> {
        if let Some(mark) = self
            .proof
            .as_ref()
            .and_then(|proof| proof.run_mark.as_ref())
        {
            return mark.resets_at_ms;
        }
        Some(self.filing_request.as_ref()?.run.as_ref()?.resets_at_ms)
    }

    pub fn original_placement_terms(&self) -> Option<&RequestTerms> {
        self.proof.as_ref()?.request_terms.as_ref()
    }

    pub fn is_strict_placement(&self) -> bool {
        self.original_placement_terms()
            .is_some_and(RequestTerms::is_strict_placement)
    }

    pub fn is_outstanding(&self) -> bool {
        matches!(self.state.as_str(), "pending" | "approved") && self.first_use().is_none()
    }

    /// Once and reusable questions have the same frozen money test. The answer
    /// and first-use record, not this result, determine whether reuse is possible.
    pub fn frozen_run_covers(&self, projected: u64, run_projected: u64) -> bool {
        self.filing_request
            .as_ref()
            .and_then(|request| request.run.as_ref())
            .zip(u64::try_from(self.limit.limit_nanos).ok())
            .zip(u64::try_from(self.counted_nanos).ok())
            .is_some_and(|((question, limit), counted)| {
                crate::verdict::run_offer::covers(
                    limit,
                    counted,
                    question.run_counted_nanos,
                    question.extra_nanos,
                    projected,
                    run_projected,
                )
            })
    }
}

/// A lost filing reply can mean the person already has the question. Changing
/// either the English or the translation facts on retry makes a second card.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CardFormat {
    #[default]
    Original,
    English,
    Translatable,
}

impl CardFormat {
    fn original(&self) -> bool {
        *self == Self::Original
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct CardFilingRequest {
    pub spender_module: String,
    #[serde(default, skip_serializing_if = "CardFormat::original")]
    pub format: CardFormat,
    /// Old questions keep exact display amounts so a refile has the same body.
    /// A separate field lets older readers still load the question and its terms.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub round_money: bool,
    /// Versions 0.1.6 and 0.1.7 rounded a run's card, but not the total it starts
    /// from. Their questions keep that total exact, for the same reason.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub round_run_total: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wording: Option<CardWaitWording>,
    /// Absent on Fonso media cards and on cards saved before this field existed.
    /// Those keep their earlier text, because Approvals must get the same body
    /// whenever a card is sent again under its ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance: Option<CardBalance>,
    /// A runner's step can carry an offer, and so can a placement that names its
    /// run. Its absence is always a single-request question, including when
    /// restoring an older card.
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub run: SavedField<RunQuestion>,
}

/// A question, not a grant. Only a verified answer to the corresponding
/// option can authorize spending. Bind the question to the computer that
/// checked the limit, even if its store is restored elsewhere.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunQuestion {
    pub run_id: String,
    pub computer: String,
    pub resets_at_ms: i64,
    pub run_counted_nanos: u64,
    pub projected_nanos: u64,
    pub extra_nanos: u64,
    pub reusable: bool,
}

impl CheckSaved for RunQuestion {
    fn is_valid(&self) -> bool {
        valid_run_id(&self.run_id) && !self.computer.is_empty()
    }
}

/// What `BudgetCard::counted_nanos` was made of when the card's request was checked,
/// on every computer together. The card shows these saved amounts, never newer ones.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct CardBalance {
    pub paid_nanos: i64,
    /// Reserved by open holds.
    pub held_nanos: i64,
    /// Still counted for ended holds whose reported call has no price yet.
    pub estimated_nanos: i64,
    /// How much the request adds to the counted total. Saved only when that is more
    /// than the request's own estimate, because it brings an earlier reservation back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub increase_nanos: Option<i64>,
}

impl CardBalance {
    /// Whether the amounts are possible and make up `counted_nanos`.
    pub fn accounts_for(&self, counted_nanos: i64) -> bool {
        let parts = [self.paid_nanos, self.held_nanos, self.estimated_nanos];
        parts.iter().all(|nanos| *nanos >= 0)
            && parts.into_iter().map(i128::from).sum::<i128>() == i128::from(counted_nanos)
            && self.increase_nanos.is_none_or(|nanos| nanos >= 0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CardWaitWording {
    SearchV1,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct CardContext {
    pub terms: RequestTerms,
    pub rule_id: Option<String>,
    pub rule: Option<serde_json::Value>,
    pub crossed_media: Vec<serde_json::Value>,
    pub crossed_ordinary: Vec<serde_json::Value>,
}

// Store filing metadata beside any existing media fields in the card's JSON column.
#[derive(Serialize)]
struct SavedCardRef<'a> {
    #[serde(flatten)]
    media: Option<&'a CardContext>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filing_request: Option<&'a CardFilingRequest>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    further_limits: &'a [serde_json::Value],
    #[serde(skip_serializing_if = "Option::is_none")]
    held_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    card_expires_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "SavedField::is_absent")]
    proof: &'a SavedField<CardProof>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedOrdinaryCard {
    filing_request: Option<CardFilingRequest>,
    #[serde(default)]
    further_limits: Vec<serde_json::Value>,
    held_nanos: Option<u64>,
    card_expires_at_ms: Option<u64>,
    #[serde(default)]
    proof: SavedField<CardProof>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SavedCard {
    Media {
        #[serde(flatten)]
        media: Box<CardContext>,
        filing_request: Option<CardFilingRequest>,
        #[serde(default)]
        further_limits: Vec<serde_json::Value>,
        held_nanos: Option<u64>,
        card_expires_at_ms: Option<u64>,
        #[serde(default)]
        proof: SavedField<CardProof>,
    },
    Ordinary(SavedOrdinaryCard),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LimitEvent {
    pub at_ms: i64,
    pub limit: LimitKey,
    pub spent_nanos: i64,
    pub resets_at_ms: i64,
    pub decision: String,
    pub card_id: Option<String>,
    pub request_id: String,
    pub spender_module: String,
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
}

pub fn save_card(tx: &Transaction<'_>, card: &BudgetCard) -> rusqlite::Result<()> {
    let details = SavedCardRef {
        media: card.media_context.as_ref(),
        filing_request: card.filing_request.as_ref(),
        further_limits: &card.further_limits,
        held_nanos: card.held_nanos,
        card_expires_at_ms: card.card_expires_at_ms,
        proof: &card.proof,
    };
    tx.prepare_cached(
        "INSERT INTO budget_card(card_id,request_id,hold_request_id,scope,scope_id,period_kind,
            period_start_ms,limit_nanos,estimated_nanos,agent_id,project_id,credential_id,created_at_ms,
            sent_state,state,answered_at_ms,hold_id,counted_nanos,require_presence,explain_no_answer,
             elicitation_id,media_context) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,
             ?17,?18,?19,?20,?21,?22)
         ON CONFLICT(card_id) DO UPDATE SET sent_state=excluded.sent_state,state=excluded.state,
             answered_at_ms=excluded.answered_at_ms,elicitation_id=excluded.elicitation_id,
             media_context=excluded.media_context",
    )?.execute(params![
        card.card_id, card.request_id, card.hold_request_id, card.limit.scope, card.limit.scope_id,
        card.limit.period_kind, card.limit.period_start_ms, card.limit.limit_nanos,
        card.estimated_nanos, card.agent_id, card.project_id, card.credential_id, card.created_at_ms,
        card.sent_state, card.state, card.answered_at_ms, card.hold_id, card.counted_nanos,
         card.require_presence, card.explain_no_answer, card.elicitation_id,
          encode((details.media.is_some() || details.filing_request.is_some()
              || !details.further_limits.is_empty() || details.held_nanos.is_some()
              || details.card_expires_at_ms.is_some() || !details.proof.is_absent()).then_some(&details))?,
    ])?;
    Ok(())
}

pub fn load_cards(conn: &Connection) -> rusqlite::Result<Vec<BudgetCard>> {
    let mut statement = conn.prepare(
        "SELECT card_id,request_id,hold_request_id,scope,scope_id,period_kind,period_start_ms,limit_nanos,
                estimated_nanos,agent_id,project_id,credential_id,created_at_ms,sent_state,state,
                 answered_at_ms,hold_id,counted_nanos,require_presence,explain_no_answer,elicitation_id,media_context
         FROM budget_card",
    )?;
    let rows = statement.query_map([], |row| {
        let (media_context, filing_request, further_limits, held_nanos, card_expires_at_ms, proof) =
            match decode(row, 21)? {
                Some(SavedCard::Media {
                    media,
                    filing_request,
                    further_limits,
                    held_nanos,
                    card_expires_at_ms,
                    proof,
                }) => (
                    Some(*media),
                    filing_request,
                    further_limits,
                    held_nanos,
                    card_expires_at_ms,
                    proof,
                ),
                Some(SavedCard::Ordinary(details)) => (
                    None,
                    details.filing_request,
                    details.further_limits,
                    details.held_nanos,
                    details.card_expires_at_ms,
                    details.proof,
                ),
                None => (None, None, Vec::new(), None, None, SavedField::Absent),
            };
        Ok(BudgetCard {
            card_id: row.get(0)?,
            request_id: row.get(1)?,
            hold_request_id: row.get(2)?,
            limit: LimitKey::read(row, 3)?,
            further_limits,
            estimated_nanos: row.get(8)?,
            agent_id: row.get(9)?,
            project_id: row.get(10)?,
            credential_id: row.get(11)?,
            created_at_ms: row.get(12)?,
            sent_state: row.get(13)?,
            state: row.get(14)?,
            answered_at_ms: row.get(15)?,
            hold_id: row.get(16)?,
            counted_nanos: row.get(17)?,
            held_nanos,
            require_presence: row.get(18)?,
            explain_no_answer: row.get(19)?,
            elicitation_id: row.get(20)?,
            card_expires_at_ms,
            media_context,
            filing_request,
            proof,
        })
    })?;
    rows.collect()
}

pub fn append_event(tx: &Transaction<'_>, event: &LimitEvent) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO spend_limit_event(at_ms,scope,scope_id,period_kind,period_start_ms,limit_nanos,
            spent_nanos,resets_at_ms,decision,card_id,request_id,spender_module,agent_id,project_id)
         SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14 WHERE NOT EXISTS (
            SELECT 1 FROM spend_limit_event WHERE scope=?2 AND scope_id=?3 AND period_kind=?4
                 AND period_start_ms=?5 AND limit_nanos=?6
         )",
    )?.execute(params![
        event.at_ms, event.limit.scope, event.limit.scope_id, event.limit.period_kind,
        event.limit.period_start_ms, event.limit.limit_nanos, event.spent_nanos, event.resets_at_ms,
        event.decision, event.card_id, event.request_id, event.spender_module, event.agent_id,
        event.project_id,
    ])?;
    Ok(())
}

pub fn load_events(conn: &Connection) -> rusqlite::Result<Vec<(i64, LimitEvent)>> {
    page_events(conn, 0, i64::MAX)
}

/// Return up to `limit` retained events strictly after the caller's cursor.
pub fn page_events(
    conn: &Connection,
    after: i64,
    limit: i64,
) -> rusqlite::Result<Vec<(i64, LimitEvent)>> {
    let mut statement = conn.prepare_cached(
        "SELECT cursor,at_ms,scope,scope_id,period_kind,period_start_ms,limit_nanos,spent_nanos,
                resets_at_ms,decision,card_id,request_id,spender_module,agent_id,project_id
         FROM spend_limit_event WHERE cursor>?1 ORDER BY cursor LIMIT ?2",
    )?;
    let rows = statement.query_map(params![after, limit], read_event)?;
    rows.collect()
}

const NEWEST_EVENTS_SQL: &str =
    "SELECT cursor,at_ms,scope,scope_id,period_kind,period_start_ms,limit_nanos,spent_nanos,
            resets_at_ms,decision,card_id,request_id,spender_module,agent_id,project_id
     FROM spend_limit_event ORDER BY cursor DESC LIMIT ?1";

/// Return the newest `limit` retained events, in ascending cursor order.
pub fn page_newest_events(
    conn: &Connection,
    limit: i64,
) -> rusqlite::Result<Vec<(i64, LimitEvent)>> {
    let mut statement = conn.prepare_cached(NEWEST_EVENTS_SQL)?;
    let mut rows = statement
        .query_map([limit], read_event)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.reverse();
    Ok(rows)
}

fn read_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<(i64, LimitEvent)> {
    Ok((
        row.get(0)?,
        LimitEvent {
            at_ms: row.get(1)?,
            limit: LimitKey::read(row, 2)?,
            spent_nanos: row.get(7)?,
            resets_at_ms: row.get(8)?,
            decision: row.get(9)?,
            card_id: row.get(10)?,
            request_id: row.get(11)?,
            spender_module: row.get(12)?,
            agent_id: row.get(13)?,
            project_id: row.get(14)?,
        },
    ))
}

pub fn newest_event_cursor(conn: &Connection) -> rusqlite::Result<i64> {
    // Keep the committed high-water mark even after retention deletes the last event.
    conn.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='spend_limit_event'),0)",
        [],
        |row| row.get(0),
    )
}

#[cfg(test)]
#[test]
fn spend_limits_reads_newest_events_walk_the_cursor_btree_backwards() {
    let conn = crate::test_support::conn();
    // The cursor is the rowid. SQLite calls this a scan in EXPLAIN QUERY PLAN,
    // but the bytecode should start at the last rowid and stop at the limit.
    let mut statement = conn
        .prepare(&format!("EXPLAIN {NEWEST_EVENTS_SQL}"))
        .unwrap();
    let opcodes = statement
        .query_map([2], |row| row.get::<_, String>(1))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for wanted in ["Last", "Prev", "DecrJumpZero"] {
        assert!(opcodes.iter().any(|op| op == wanted), "{opcodes:?}");
    }
    for unwanted in ["SorterOpen", "OpenEphemeral"] {
        assert!(!opcodes.iter().any(|op| op == unwanted), "{opcodes:?}");
    }
}
