use astrocyte_core::fleet_runs::{FleetPage, Position};

use super::{share_read::FigureReply, *};

impl Session {
    pub(super) fn shared_runs_list(
        &self,
        state: &SharedState,
        request: &ListRequest,
        mut members: Map<String, Value>,
        now: i64,
        walk: Walk,
    ) -> OpResult {
        // The entire current roster informs credit, but only the walk's
        // participants can contribute figures to this page.
        let (credit, rejected) = self.shared_credit(state, now, BillingRead::Runs)?;
        let local = walk
            .reads()
            .find(|read| read.computer == self.local)
            .ok_or_else(|| {
                map_runs_error(astrocyte_core::runs::Error::Refusal("invalid_request"))
            })?;
        if let Some(position) = local.position {
            members.insert("position".into(), json!(position));
        }
        let share = share_read::encode(SharePart::RunsList, members.into())?;
        let jobs = walk
            .reads()
            .filter(|read| read.computer != self.local && !rejected.contains_key(read.computer))
            .map(|read| {
                let mut extra = Map::new();
                if let Some(revision) = read.first_revision {
                    extra.insert("first_revision".into(), revision.into());
                }
                if read.figures_only {
                    extra.insert("figures_only".into(), true.into());
                }
                (read.computer.to_owned(), extra)
            })
            .collect();
        let mut hits = ListHits::default();
        let remotes = self
            .fetch_shared_figures(
                &share,
                &credit,
                jobs,
                Some(|part: &RunsPart| part.rows.len()),
            )?
            .into_iter()
            .chain(rejected.into_iter().map(|(id, failure)| (id, Err(failure))))
            .map(|(id, reply)| {
                let reply = reply
                    .map(|part| hits.record(&id, part))
                    .map_err(|failure| self.roster.computers[&id].with_reason(failure.reason()));
                (id, reply)
            })
            .collect();

        let status = crate::run_status::snapshot(state, now_ms(), tokio::time::Instant::now());
        let local = state.with_read_op(|conn| {
            let (figures, credit_hits, row_hits) = match &credit.conflicts {
                Some(conflicts) => {
                    let (part, totals, rows) = read::runs_part_with_hits(
                        conn,
                        request,
                        Some(&self.local),
                        status,
                        now,
                        local,
                        &credit.billing,
                        conflicts,
                    )
                    .map_err(map_runs_error)?;
                    (part, totals, Some(rows))
                }
                None => (
                    read::runs_part(
                        conn,
                        request,
                        Some(&self.local),
                        status,
                        now,
                        local,
                        &credit.billing,
                    )
                    .map_err(map_runs_error)?,
                    Vec::new(),
                    None,
                ),
            };
            Ok(FigureReply {
                figures,
                credit_hits,
                row_hits,
            })
        })?;
        let page = walk
            .merge(hits.record(&self.local, local), remotes)
            .map_err(map_runs_error)?;
        let warnings = credit.warnings(hits.selected(&page));
        // FleetPage already contains the cursor's computer entries.
        #[derive(Serialize)]
        struct SharedPage {
            #[serde(flatten)]
            page: FleetPage,
            credit_warnings: Vec<credit::CreditWarning>,
        }
        value(SharedPage {
            page,
            credit_warnings: warnings,
        })
    }
}

#[derive(Default)]
struct ListHits {
    computers: BTreeMap<String, ComputerHits>,
}

struct ComputerHits {
    totals: Vec<usize>,
    rows: BTreeMap<Position, Vec<usize>>,
}

impl ListHits {
    fn record(&mut self, computer: &str, reply: FigureReply<RunsPart>) -> RunsPart {
        let FigureReply {
            figures,
            credit_hits,
            row_hits,
        } = reply;
        if let Some(row_hits) = row_hits {
            let rows = figures
                .rows
                .iter()
                .zip(row_hits)
                .filter(|(_, hits)| !hits.is_empty())
                .map(|(row, hits)| (row.position(), hits))
                .collect();
            self.computers.insert(
                computer.to_owned(),
                ComputerHits {
                    totals: credit_hits,
                    rows,
                },
            );
        }
        figures
    }

    fn selected(mut self, page: &FleetPage) -> BTreeSet<usize> {
        let mut hits = BTreeSet::new();
        // The merge may reject a computer even if its credit hits decoded.
        for computer in &page.computers {
            if computer.included {
                if let Some(part) = self.computers.get_mut(&computer.computer) {
                    hits.extend(part.totals.drain(..));
                }
            } else {
                self.computers.remove(&computer.computer);
            }
        }
        for row in &page.rows {
            if let Some(part) = self.computers.get_mut(&row.key.computer) {
                if let Some(row_hits) = part.rows.remove(&row.position()) {
                    hits.extend(row_hits);
                }
            }
        }
        hits
    }
}
