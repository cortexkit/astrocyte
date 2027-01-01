use super::*;
use crate::worker_folders::WorkerFolders;

#[derive(Default)]
struct ShareBucket {
    sum: RowSum<'static>,
    weights: Weights,
}

impl ShareBucket {
    fn add(&mut self, row: &ShareRow, extras: Option<PaidExtras>) -> Result<(), ReportError> {
        self.sum.add_figures(row, extras)?;
        for (member, numerator) in Weight::checked_weights(&row.weights)?.0 {
            self.weights.checked_add(member, numerator)?;
        }
        Ok(())
    }

    fn finish(
        self,
        key: BucketKey,
        count: u64,
    ) -> Result<(ShareRow, Option<PaidExtras>), ReportError> {
        let extras = self.sum.figures.paid_extras.finish()?;
        Ok((
            ShareRow {
                bucket_start_ms: key.start_ms,
                bucket_end_ms: key.end_ms,
                currency: key.currency,
                grouping: key.grouping.into_iter().collect(),
                figures: self.sum.figures.finish()?,
                measurements_total: self.sum.measurements_total,
                unpriced_events_by_reason: self.sum.unpriced_events_by_reason,
                unpriced_measurements_by_reason: self.sum.unpriced_measurements_by_reason,
                fetched: !self.sum.unfetched,
                weights: Weight::wire(&self.weights),
                worker_checkouts: count,
            },
            extras,
        ))
    }
}

fn count_key(key: &BucketKey, range: bool) -> BucketKey {
    let mut key = key.clone();
    if range {
        key.start_ms = 0;
        key.end_ms = 0;
    }
    key
}

impl ReportPart {
    pub(in crate::report) fn fold_worker_folders(
        &mut self,
        request: &ReportRequest,
        folders: &WorkerFolders,
    ) -> Result<(), ReportError> {
        if !request.grouping.iter().any(|name| name == "project") {
            return Ok(());
        }
        let range = request.grain == "range";
        let mut buckets = BTreeMap::<BucketKey, ShareBucket>::new();
        let mut checkouts = BTreeMap::<BucketKey, BTreeSet<String>>::new();
        let mut extras = PartPaidExtras::indexed(&self.paid_extras.rows, |i| {
            self.rows.get(i).map(|row| &row.currency)
        })?;
        for (i, mut row) in self.rows.drain(..).enumerate() {
            let checkout = worker_folders::fold_project(&mut row.grouping, folders);
            let key = row.key(&request.grouping)?;
            if let Some(checkout) = checkout {
                checkouts
                    .entry(count_key(&key, range))
                    .or_default()
                    .insert(checkout);
            }
            buckets
                .entry(key)
                .or_default()
                .add(&row, extras.remove(&i))?;
        }
        self.paid_extras.rows.clear();
        for (key, bucket) in buckets {
            // A range share keeps its day rows for fee rounding. Attach the
            // whole-range distinct count to the first row in each group so
            // the asker can add counts without receiving the checkout paths.
            let n = checkouts
                .remove(&count_key(&key, range))
                .map_or(0, |set| set.len());
            let (row, extras) = bucket.finish(key, to_u64(n)?)?;
            if let Some(extras) = extras {
                self.paid_extras.rows.push((self.rows.len(), extras));
            }
            self.rows.push(row);
        }
        Ok(())
    }
}
