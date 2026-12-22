//! Publishes a rebuilt set of derived rows by writing only what changed.
//!
//! A rebuild recomputes every row of an hour, but one new call changes only a
//! few of them. SQLite writes whole pages, and run keys are spread at random
//! through their index, so deleting and reinserting an unchanged row still
//! costs a page in the log and another at the checkpoint. Reading the stored
//! rows back and comparing them costs less than rewriting them.
use crate::report::ReportError;
use rusqlite::{
    params_from_iter,
    types::{Value, ValueRef},
    Connection, ToSql,
};
use std::{cmp::Ordering, collections::BTreeMap};

/// One row's `keys` followed by its `values`, in the order its table lists them.
pub(crate) type Row = Vec<Value>;

/// A derived table and the rows of it that one publication owns.
pub(crate) struct Table {
    pub(crate) name: &'static str,
    /// The columns of a primary or unique key. A row whose key stays the same
    /// is updated in place, so it keeps its rowid.
    pub(crate) keys: &'static [&'static str],
    /// Every other column the publication writes.
    pub(crate) values: &'static [&'static str],
    /// The condition selecting the owned rows, with numbered parameters.
    pub(crate) owned: &'static str,
}

impl Table {
    fn columns(&self) -> String {
        [self.keys, self.values].concat().join(",")
    }

    pub(super) fn stored_sql(&self) -> String {
        format!(
            "SELECT {} FROM {} WHERE {}",
            self.columns(),
            self.name,
            self.owned
        )
    }

    fn key_condition(&self) -> String {
        let terms: Vec<_> = self.keys.iter().map(|key| format!("{key}=?")).collect();
        terms.join(" AND ")
    }

    /// Makes the owned rows equal to `rows`, leaving equal rows untouched. The
    /// caller supplies the transaction, so readers see the old rows or the new.
    pub(crate) fn publish(
        &self,
        conn: &Connection,
        owned: &[&dyn ToSql],
        mut rows: Vec<Row>,
    ) -> Result<(), ReportError> {
        let width = self.keys.len();
        rows.sort_unstable_by(|left, right| {
            order(left[..width].iter().map(ValueRef::from), &right[..width])
        });
        // Finish the read first: SQLite leaves it undefined whether a query
        // still running sees rows written to the table it is reading.
        let mut stored = vec![false; rows.len()];
        let mut gone = Vec::new();
        let mut changed: BTreeMap<Vec<usize>, Vec<usize>> = BTreeMap::new();
        let mut select = conn.prepare_cached(&self.stored_sql())?;
        let mut old_rows = select.query(owned)?;
        while let Some(old) = old_rows.next()? {
            let key = (0..width)
                .map(|column| old.get_ref(column))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let found =
                rows.binary_search_by(|new| order(key.iter().copied(), &new[..width]).reverse());
            let Ok(index) = found else {
                gone.push(
                    key.into_iter()
                        .map(Value::try_from)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|_| ReportError::Integrity("invalid derived row key"))?,
                );
                continue;
            };
            stored[index] = true;
            let mut columns = Vec::new();
            for (column, new) in (width..).zip(&rows[index][width..]) {
                if old.get_ref(column)? != ValueRef::from(new) {
                    columns.push(column);
                }
            }
            if !columns.is_empty() {
                changed.entry(columns).or_default().push(index);
            }
        }
        drop(old_rows);

        if !gone.is_empty() {
            let mut delete = conn.prepare_cached(&format!(
                "DELETE FROM {} WHERE {}",
                self.name,
                self.key_condition()
            ))?;
            for key in gone {
                wrote_one(delete.execute(params_from_iter(key))?)?;
            }
        }
        for (columns, indexes) in changed {
            // SQLite rewrites the entry of every index over a column named in
            // SET, even when its value is the same. Name only what changed.
            let set: Vec<_> = columns
                .iter()
                .map(|column| format!("{}=?", self.values[column - width]))
                .collect();
            let mut update = conn.prepare_cached(&format!(
                "UPDATE {} SET {} WHERE {}",
                self.name,
                set.join(","),
                self.key_condition()
            ))?;
            for index in indexes {
                let row = &rows[index];
                let values = columns.iter().map(|column| &row[*column]);
                wrote_one(update.execute(params_from_iter(values.chain(&row[..width])))?)?;
            }
        }
        if stored.contains(&false) {
            let marks = vec!["?"; width + self.values.len()].join(",");
            let mut insert = conn.prepare_cached(&format!(
                "INSERT INTO {}({}) VALUES({marks})",
                self.name,
                self.columns()
            ))?;
            for (row, _) in rows.iter().zip(stored).filter(|(_, stored)| !stored) {
                insert.execute(params_from_iter(row))?;
            }
        }
        Ok(())
    }
}

fn wrote_one(rows: usize) -> Result<(), ReportError> {
    if rows == 1 {
        Ok(())
    } else {
        Err(ReportError::Integrity("derived row key is not unique"))
    }
}

fn order<'a>(left: impl Iterator<Item = ValueRef<'a>>, right: &[Value]) -> Ordering {
    left.zip(right)
        .map(|(left, right)| compare(left, ValueRef::from(right)))
        .find(|order| order.is_ne())
        .unwrap_or(Ordering::Equal)
}

/// Any total order works here: it only has to find a stored key among the new
/// ones, and a stored key damaged from outside must still compare.
fn compare(left: ValueRef<'_>, right: ValueRef<'_>) -> Ordering {
    let rank = |value| match value {
        ValueRef::Null => 0,
        ValueRef::Integer(_) => 1,
        ValueRef::Real(_) => 2,
        ValueRef::Text(_) => 3,
        ValueRef::Blob(_) => 4,
    };
    match (left, right) {
        (ValueRef::Integer(left), ValueRef::Integer(right)) => left.cmp(&right),
        (ValueRef::Real(left), ValueRef::Real(right)) => left.total_cmp(&right),
        (ValueRef::Text(left), ValueRef::Text(right))
        | (ValueRef::Blob(left), ValueRef::Blob(right)) => left.cmp(right),
        _ => rank(left).cmp(&rank(right)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::hourly::{
        atoms, attribution, runs_storage,
        valuation::{
            self,
            execution::{cells, days},
        },
        CELLS, FREQUENCIES, MONEY, QUANTITIES,
    };
    use std::collections::BTreeSet;

    /// A column left out of its table's description would never be updated.
    #[test]
    fn tables_name_every_column_and_seek_the_rows_they_own() {
        let conn = crate::test_support::conn();
        let tables = [
            &CELLS,
            &QUANTITIES,
            &MONEY,
            &FREQUENCIES,
            &crate::runs::CELLS,
            &atoms::CELLS,
            &valuation::CELLS,
            &attribution::CELLS,
            &attribution::VALUATION_CELLS,
            &cells::CELLS,
            &days::DAYS,
            &days::GLOBAL_HOURS,
        ];
        for table in tables.into_iter().chain(&runs_storage::DETAIL_TABLES) {
            let names = |sql: &str| -> BTreeSet<String> {
                conn.prepare(sql)
                    .unwrap()
                    .query_map([table.name], |row| row.get(0))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap()
            };
            let mut all = names("SELECT name FROM pragma_table_info(?1)");
            let mut key = names("SELECT name FROM pragma_table_info(?1) WHERE pk>0");
            if table.name == "summary_cell" {
                // Its primary key is an identifier SQLite assigns.
                assert!(all.remove("cell_id"));
                key = names(
                    "SELECT c.name FROM pragma_index_list(?1) i, pragma_index_info(i.name) c
                     WHERE i.origin='u'",
                );
            }
            let listed = |columns: &[&str]| -> BTreeSet<String> {
                columns.iter().map(|column| (*column).to_owned()).collect()
            };
            assert_eq!(listed(table.keys), key, "{}", table.name);
            assert_eq!(
                listed(&[table.keys, table.values].concat()),
                all,
                "{}",
                table.name
            );

            let mut plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {}", table.stored_sql()))
                .unwrap();
            let steps: Vec<String> = plan
                .query_map(
                    params_from_iter(vec![Value::Null; plan.parameter_count()]),
                    |row| row.get(3),
                )
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                steps
                    .iter()
                    .any(|step| step.starts_with(&format!("SEARCH {}", table.name))),
                "{}: {steps:?}",
                table.name
            );
            assert!(
                !steps
                    .iter()
                    .any(|step| step.starts_with("SCAN") && !step.contains("json_each")),
                "{}: {steps:?}",
                table.name
            );
        }
    }
}
