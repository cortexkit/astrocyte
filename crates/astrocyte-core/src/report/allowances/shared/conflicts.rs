use std::{collections::BTreeMap, sync::Arc};

use chrono::{Months, NaiveDate};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{decode_object, parse_zone, Error, Month, ReportError, MAX_PAIRS};
use crate::report::allowances::{midnight, month_of, Billing};

/// Disputed recorded keys and months, indexed in the order sent to readers.
/// This data never supplies an allowance fraction.
#[derive(Clone, Debug)]
pub struct CreditConflicts {
    zone: Tz,
    index: Arc<Index>,
}

pub(in crate::report::allowances) type MonthKeys = BTreeMap<Arc<str>, usize>;

#[derive(Debug)]
struct Index {
    pairs: Vec<(Arc<str>, Month)>,
    months: BTreeMap<NaiveDate, MonthKeys>,
}

impl CreditConflicts {
    pub fn decode(value: Value, billing: Option<&Billing>) -> Result<Self, Error> {
        if !value
            .get("pairs")
            .and_then(Value::as_array)
            .is_some_and(|pairs| (1..=MAX_PAIRS).contains(&pairs.len()))
        {
            return Err(Error::Invalid("invalid credit conflict pairs"));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            time_zone: String,
            pairs: Vec<(String, Month)>,
        }
        let Wire { time_zone, pairs } = decode_object(value)?;
        Self::new(
            parse_zone(&time_zone)?,
            pairs
                .into_iter()
                .map(|(key, month)| (key.into(), month))
                .collect(),
            billing,
        )
        .map_err(Error::Invalid)
    }

    /// Validate the index without reordering it. Pass the billing from an
    /// allowance part only when the request actually supplied that part.
    pub fn new(
        zone: Tz,
        pairs: Vec<(Arc<str>, Month)>,
        billing: Option<&Billing>,
    ) -> Result<Self, &'static str> {
        if pairs.is_empty()
            || pairs.len() > MAX_PAIRS
            || pairs.iter().any(|(key, _)| key.is_empty())
            || pairs.windows(2).any(|window| window[0] >= window[1])
        {
            return Err("invalid credit conflict pairs");
        }
        if billing.is_some_and(|billing| billing.zone != zone) {
            return Err("credit conflicts and allowance use different time zones");
        }
        let mut months = BTreeMap::<NaiveDate, MonthKeys>::new();
        for (index, (key, month)) in pairs.iter().enumerate() {
            months
                .entry(month.start())
                .or_default()
                .insert(Arc::clone(key), index);
        }
        if let Some(billing) = billing {
            for (&date, keys) in &billing.days {
                if months
                    .get(&month_of(date))
                    .is_some_and(|disputed| keys.keys().any(|key| disputed.contains_key(key)))
                {
                    return Err("credit conflict overlaps allowance fractions");
                }
            }
        }
        Ok(Self {
            zone,
            index: Arc::new(Index { pairs, months }),
        })
    }

    pub fn time_zone(&self) -> Tz {
        self.zone
    }

    pub fn pairs(&self) -> &[(Arc<str>, Month)] {
        &self.index.pairs
    }

    pub(crate) fn month_keys(&self, date: NaiveDate) -> Option<&MonthKeys> {
        self.index.months.get(&month_of(date))
    }

    pub(crate) fn keys_between(
        &self,
        first: NaiveDate,
        last: NaiveDate,
    ) -> impl Iterator<Item = &str> {
        self.index
            .months
            .range(month_of(first)..=month_of(last))
            .flat_map(|(_, keys)| keys.keys().map(AsRef::as_ref))
    }

    pub(crate) fn span(&self) -> Result<(i64, i64), ReportError> {
        let first = self
            .index
            .months
            .first_key_value()
            .expect("nonempty conflicts")
            .0;
        let last = self
            .index
            .months
            .last_key_value()
            .expect("nonempty conflicts")
            .0;
        // A clock change can bring back the last date after the next month starts.
        let after = last
            .checked_add_months(Months::new(1))
            .and_then(|date| date.succ_opt())
            .ok_or(ReportError::Calendar)?;
        Ok((midnight(self.zone, *first)?, midnight(self.zone, after)?))
    }
}

impl Serialize for CreditConflicts {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            time_zone: &'static str,
            pairs: Pairs<'a>,
        }
        struct Pairs<'a>(&'a [(Arc<str>, Month)]);
        impl Serialize for Pairs<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_seq(self.0.iter().map(|(key, month)| (key.as_ref(), month)))
            }
        }
        Wire {
            time_zone: self.zone.name(),
            pairs: Pairs(self.pairs()),
        }
        .serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono_tz::{Asia::Kolkata, UTC};
    use serde_json::json;

    #[test]
    fn shared_credit_witnesses_index_validates_order_zone_and_overlap() {
        let january = "2025-01".parse::<Month>().unwrap();
        let february = january.next().unwrap();
        let pair = |key: &str, month| (Arc::<str>::from(key), month);
        let part = serde_json::from_value(json!({
            "time_zone": "Asia/Kolkata", "fractions":{"a":{"2025-01-03":["1","2"]}},
        }))
        .unwrap();
        let billing = Billing::from_part(part).unwrap();
        for invalid in [
            vec![],
            vec![pair("", january)],
            vec![pair("a", january), pair("a", january)],
            vec![pair("b", january), pair("a", february)],
        ] {
            assert!(CreditConflicts::new(UTC, invalid, None).is_err());
        }
        assert!(CreditConflicts::new(UTC, vec![pair("a", february)], Some(&billing)).is_err());
        assert!(CreditConflicts::new(Kolkata, vec![pair("a", january)], Some(&billing)).is_err());
        let pairs = vec![pair("a", february), pair("b", january), pair("b", february)];
        let conflicts = CreditConflicts::new(Kolkata, pairs.clone(), Some(&billing)).unwrap();
        assert_eq!(conflicts.pairs(), pairs);
        assert_eq!(conflicts.time_zone(), Kolkata);
        assert_eq!(
            conflicts.month_keys(february.start()).unwrap().get("b"),
            Some(&2)
        );
    }
}
