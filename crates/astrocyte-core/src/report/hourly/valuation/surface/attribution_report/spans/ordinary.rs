use super::*;

const TABLE: Table = Table {
    name: "valuation_span_cell",
    keys: &["span_id", "currency", "provider", "model", "cell_key"],
    values: &["recorded", "list_numerator", "unvalued"],
    owned: "span_id=?1",
};

pub(super) fn merge(target: &mut Cells, cells: Cells) -> Result<bool, ReportError> {
    for ((mut key, member), cell) in cells {
        // A live credit fault is not serialized. Signed price heads can also
        // cancel across cells, hiding a conflict that an hourly read would hit.
        if cell.recorded.cell.credit_fault.is_some()
            || (credits::metered_usd(&key) && cell.recorded.cell.heads < 0)
        {
            return Ok(false);
        }
        key.0[Grouping::Project as usize] = None;
        merge_value(target.entry((key, member)).or_default(), cell)?;
    }
    Ok(true)
}

pub(super) fn publish(tx: &Transaction<'_>, id: i64, cells: Cells) -> Result<(), ReportError> {
    let mut ids = HashMap::new();
    let mut rows = Vec::with_capacity(cells.len());
    for ((mut key, member), cell) in cells {
        let provider = key.0[Grouping::Provider as usize].take();
        let model = key.0[Grouping::Model as usize].take();
        rows.push(vec![
            id.into(),
            value_id(tx, &mut ids, &key.1)?.into(),
            value_id(tx, &mut ids, &provider)?.into(),
            value_id(tx, &mut ids, &model)?.into(),
            encode(&(key.0, key.2, member))?.into(),
            encode(&cell.recorded)?.into(),
            cell.numerator.to_string().into(),
            encode(&cell.unvalued)?.into(),
        ]);
    }
    TABLE.publish(tx, params![id], rows)
}

pub(in crate::report::hourly::valuation::surface) fn read(
    conn: &Connection,
    values: &mut Values<'_>,
    built: Built,
) -> Result<Cells, ReportError> {
    let mut stmt = conn.prepare_cached(
        "SELECT currency,provider,model,cell_key,recorded,list_numerator,unvalued
         FROM valuation_span_cell WHERE span_id=?1",
    )?;
    let mut rows = stmt.query([built.id])?;
    let mut cells = Cells::new();
    while let Some(row) = rows.next()? {
        let (mut dimensions, payer, member): ([Option<String>; GROUPING_DIMENSIONS], _, _) =
            decode(required_text_column(row, 3)?)?;
        dimensions[Grouping::Provider as usize] = values.get(row.get(1)?)?;
        dimensions[Grouping::Model as usize] = values.get(row.get(2)?)?;
        cells.insert(
            ((dimensions, values.get(row.get(0)?)?, payer), member),
            ValuedCell {
                recorded: decode(required_text_column(row, 4)?)?,
                numerator: parse_exact(row.get(5)?)?,
                unvalued: decode(required_text_column(row, 6)?)?,
            },
        );
    }
    Ok(cells)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paid_extras::PaidExtraError;

    #[test]
    fn fast_reports_ordinary_merge_leaves_credit_faults_and_negative_prices_to_the_hours() {
        let mut key = (Default::default(), Some("USD".to_owned()), None);
        let dimensions: &mut [Option<String>; GROUPING_DIMENSIONS] = &mut key.0;
        dimensions[Grouping::Producer as usize] = Some("broca".into());
        dimensions[Grouping::ChargeBasis as usize] = Some("metered_api".into());
        assert!(credits::metered_usd(&key));
        let merges = |change: fn(&mut ValuedCell)| {
            let mut cell = ValuedCell::default();
            change(&mut cell);
            let member = PlanMember {
                plan: "api".into(),
                plan_account: None,
                record: None,
            };
            let cells = Cells::from([((key.clone(), member), cell)]);
            merge(&mut Cells::new(), cells).unwrap()
        };
        assert!(merges(|cell| cell.recorded.cell.heads = 1));
        assert!(!merges(|cell| cell.recorded.cell.heads = -1));
        assert!(!merges(
            |cell| cell.recorded.cell.credit_fault = Some(PaidExtraError::Mark)
        ));
    }
}
