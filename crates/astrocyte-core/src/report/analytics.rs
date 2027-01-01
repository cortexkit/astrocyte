use super::*;

pub(super) fn is_attribution_dimension(name: &str) -> bool {
    matches!(
        name,
        "alfonso" | "parent_alfonso" | "workload" | "project_id" | "workspace" | "device"
    )
}

pub(super) fn attribution_request(request: &ReportRequest) -> Result<bool, ReportError> {
    // `where.origin` selects a population without grouping by it: it neither
    // combines nor limits attribution dimensions. In `grouping` it stays an
    // unknown dimension and is refused below or by `parse_grouping`.
    let names: BTreeSet<_> = request
        .grouping
        .iter()
        .map(String::as_str)
        .chain(
            request
                .filters
                .keys()
                .map(String::as_str)
                .filter(|name| *name != "origin"),
        )
        .collect();
    if names.contains("task") {
        return Err(ReportError::Refused(ReportRefusal::DimensionUnavailable(
            "task".into(),
        )));
    }
    let attribution: Vec<_> = names
        .iter()
        .copied()
        .filter(|name| is_attribution_dimension(name))
        .collect();
    if attribution.is_empty() {
        return Ok(false);
    }
    for name in &names {
        if !is_attribution_dimension(name) && Grouping::parse(name).is_none() {
            return Err(ReportError::Refused(ReportRefusal::UnknownGrouping(
                (*name).into(),
            )));
        }
    }
    let mut seen = BTreeSet::new();
    for name in &request.grouping {
        if !seen.insert(name) {
            return Err(ReportError::Refused(ReportRefusal::DuplicateGrouping(
                name.clone(),
            )));
        }
    }
    for (name, values) in &request.filters {
        if values.is_empty() {
            return Err(ReportError::Refused(ReportRefusal::InvalidFilter(
                name.clone(),
            )));
        }
    }
    let refused = if attribution.len() > 2 {
        Some(attribution.iter().map(|name| (*name).into()).collect())
    } else if let Some(other) = names
        .iter()
        .find(|name| !is_attribution_dimension(name) && !matches!(**name, "model" | "provider"))
    {
        Some(vec![attribution[0].into(), (*other).into()])
    } else if names.contains("model") && names.contains("provider") {
        Some(vec!["model".into(), "provider".into()])
    } else {
        None
    };
    if let Some(pair) = refused {
        return Err(ReportError::Refused(ReportRefusal::CombinationUnavailable(
            pair,
        )));
    }
    Ok(true)
}
use chrono::Offset;
use rusqlite::types::Value as SqlValue;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

#[derive(Clone)]
pub(super) struct ParsedReport {
    pub grain: Grain,
    pub timezone: Tz,
    pub grouping: Vec<Grouping>,
    pub range: Option<(i64, i64)>,
    pub filters: Vec<(Grouping, Vec<Option<String>>)>,
    pub origin: crate::usage_origin::Origin,
    pub folders: Option<std::sync::Arc<crate::worker_folders::WorkerFolders>>,
}

/// Apply the ordinary report checks to a request before reading the store.
/// Range reports select day buckets, and the attribution classifier validates
/// attribution-only dimensions before the ordinary parser checks the rest.
pub(super) fn validate(request: &ReportRequest) -> Result<(ParsedReport, bool), ReportError> {
    let attribution = attribution_request(request)?;
    if request.grain != "range" && !attribution {
        return Ok((ParsedReport::new(request)?, attribution));
    }
    let mut ordinary = request.clone();
    if ordinary.grain == "range" {
        ordinary.grain = "day".into();
    }
    if attribution {
        ordinary
            .grouping
            .retain(|name| !is_attribution_dimension(name));
        ordinary
            .filters
            .retain(|name, _| !is_attribution_dimension(name));
    }
    Ok((ParsedReport::new(&ordinary)?, attribution))
}

/// Parses `where.origin`: absent means CortexKit, and the sole allowed form is a
/// one-element list holding `"cortexkit"` or `"unmanaged"`.
pub(super) fn origin_filter(
    filters: &BTreeMap<String, Vec<Option<String>>>,
) -> Result<crate::usage_origin::Origin, ReportError> {
    let invalid = || ReportError::Refused(ReportRefusal::InvalidFilter("origin".into()));
    match filters.get("origin") {
        None => Ok(crate::usage_origin::Origin::default()),
        Some(values) if values.len() == 1 => values[0]
            .as_deref()
            .and_then(crate::usage_origin::Origin::parse)
            .ok_or_else(invalid),
        _ => Err(invalid()),
    }
}

pub(super) fn dimension(name: &str) -> Result<Grouping, ReportError> {
    if matches!(
        name,
        "alfonso" | "workload" | "workspace" | "parent_alfonso"
    ) {
        return Err(ReportError::Refused(ReportRefusal::DimensionUnavailable(
            name.into(),
        )));
    }
    Grouping::parse(name)
        .ok_or_else(|| ReportError::Refused(ReportRefusal::UnknownGrouping(name.into())))
}

impl ParsedReport {
    pub fn read(conn: &Connection, request: &ReportRequest) -> Result<Self, ReportError> {
        let mut parsed = Self::new(request)?;
        if request.folds_worker_folders() {
            parsed.folders = Some(worker_folders::load(conn)?.into());
        }
        Ok(parsed)
    }

    pub fn new(request: &ReportRequest) -> Result<Self, ReportError> {
        let grain = Grain::parse(&request.grain).ok_or_else(|| {
            ReportError::Refused(ReportRefusal::UnknownGrain(request.grain.clone()))
        })?;
        let timezone: Tz = request.timezone.parse().map_err(|_| {
            ReportError::Refused(ReportRefusal::UnknownTimezone(request.timezone.clone()))
        })?;
        let grouping = parse_grouping(&request.grouping)?;
        let origin = origin_filter(&request.filters)?;
        let filters = request
            .filters
            .iter()
            .filter(|(name, _)| name.as_str() != "origin")
            .map(|(name, values)| {
                let dimension = dimension(name)?;
                if values.is_empty() {
                    return Err(ReportError::Refused(ReportRefusal::InvalidFilter(
                        name.clone(),
                    )));
                }
                let values = if dimension == Grouping::Project {
                    crate::project_root::both_spellings(values)
                } else {
                    values.clone()
                };
                Ok((dimension, values))
            })
            .collect::<Result<Vec<_>, ReportError>>()?;
        let range = match (request.from_ms, request.to_ms) {
            (None, None) if grain != Grain::Hour => None,
            (None, None) => return Err(ReportError::Refused(ReportRefusal::RangeTooLarge)),
            (Some(from), Some(to)) if from < to => {
                let span = i128::from(to) - i128::from(from);
                let max_days = if grain == Grain::Hour { 31 } else { 400 };
                if span > i128::from(max_days * DAY) {
                    return Err(ReportError::Refused(ReportRefusal::RangeTooLarge));
                }
                // The two endpoint dates can be reversed if the clock moved
                // back into yesterday. Both selected buckets still count.
                let first = bounds(from, timezone, grain)?;
                let last = bounds(to - 1, timezone, grain)?;
                let from = first.0.min(last.0);
                let to = first.1.max(last.1);
                if matches!(grain, Grain::Hour | Grain::Day)
                    && i128::from(to) - i128::from(from) > i128::from(max_days * DAY)
                {
                    return Err(ReportError::Refused(ReportRefusal::RangeTooLarge));
                }
                if grain == Grain::Hour {
                    // Hour buckets are UTC hours, so they are local hours only
                    // where the zone's offset is a whole number of hours. A zone
                    // keeps a fractional offset (India's +5:30, Nepal's +5:45) for
                    // years, never for minutes, so sampling the offset every 15
                    // minutes, plus the range's last instant, finds one anywhere in
                    // the range: 2,977 checks for 31 days, where checking every
                    // second would take 2.7 million.
                    let step = 15 * 60 * 1000;
                    let samples = (from..to).step_by(step).chain(std::iter::once(to - 1));
                    for at in samples {
                        let instant = Utc
                            .timestamp_millis_opt(at)
                            .single()
                            .ok_or(ReportError::Calendar)?;
                        if instant
                            .with_timezone(&timezone)
                            .offset()
                            .fix()
                            .local_minus_utc()
                            % 3600
                            != 0
                        {
                            return Err(ReportError::Refused(
                                ReportRefusal::HourTimezoneUnsupported,
                            ));
                        }
                    }
                }
                Some((from, to))
            }
            _ => return Err(ReportError::Refused(ReportRefusal::InvalidRange)),
        };
        Ok(Self {
            grain,
            timezone,
            grouping,
            range,
            filters,
            origin,
            folders: None,
        })
    }

    /// Compare the local bucket's label, not the physical time of the slice.
    /// Yesterday's last minutes can fall after today's first midnight.
    pub fn includes_bucket(&self, start: i64) -> bool {
        self.range
            .is_none_or(|(from, to)| (from..to).contains(&start))
    }

    /// Include the tail before a second midnight in the scan, even if it
    /// falls on the next UTC day. The fee period keeps its original bounds.
    pub fn last_scan_hour(&self, end: i64) -> Result<i64, ReportError> {
        let last = (end - 1).div_euclid(DAY) * 24 + 23;
        Ok(last.max((self.scan_end(end)? - 1).div_euclid(HOUR)))
    }

    pub(super) fn scan_end(&self, end: i64) -> Result<i64, ReportError> {
        if self.grain == Grain::Hour || self.timezone == chrono_tz::UTC {
            return Ok(end);
        }
        let midnight = local_date(end, self.timezone)?.and_time(chrono::NaiveTime::MIN);
        let chrono::LocalResult::Ambiguous(_, later) = self.timezone.from_local_datetime(&midnight)
        else {
            return Ok(end);
        };
        Ok(end.max(later.timestamp_millis()))
    }

    pub fn matches_origin(&self, producer: Option<&str>, runner: Option<&str>) -> bool {
        self.origin.includes(producer.unwrap_or_default(), runner)
    }

    pub fn selects(&self, dimensions: &[Option<String>; GROUPING_DIMENSIONS]) -> bool {
        self.matches_origin(
            dimensions[Grouping::Producer as usize].as_deref(),
            dimensions[Grouping::Runner as usize].as_deref(),
        ) && self.filters.iter().all(|(dimension, allowed)| {
            self.matches(
                *dimension,
                allowed,
                dimensions[*dimension as usize].as_deref(),
            )
        })
    }

    pub fn matches(
        &self,
        dimension: Grouping,
        allowed: &[Option<String>],
        value: Option<&str>,
    ) -> bool {
        if let Some(folders) = self
            .folders
            .as_ref()
            .filter(|_| dimension == Grouping::Project)
        {
            folders.matching(allowed, value)
        } else {
            allowed
                .iter()
                .any(|candidate| candidate.as_deref() == value)
        }
    }

    pub fn sql(&self, internal: Option<&str>) -> (String, Vec<SqlValue>) {
        let mut parts = Vec::new();
        let mut parameters = Vec::new();
        if let Some(internal) = internal {
            parts.push(format!("({internal})"));
        }
        parts.push(crate::usage_origin::event_sql(self.origin));
        if let Some((from, to)) = self.range {
            parts.push("occurred_at_ms>=? AND occurred_at_ms<?".into());
            parameters.extend([SqlValue::Integer(from), SqlValue::Integer(to)]);
        }
        for (dimension, values) in &self.filters {
            if let Some(folders) = self
                .folders
                .as_ref()
                .filter(|_| *dimension == Grouping::Project)
            {
                // A repository can have more checkouts than SQLite permits bind parameters.
                let values_json = serde_json::json!(folders.matching_values(values)).to_string();
                let include_null = if values.iter().any(Option::is_none) {
                    " OR project_root IS NULL"
                } else {
                    ""
                };
                parts.push(format!(
                    "(project_root IN (SELECT value FROM json_each(?)){include_null})"
                ));
                parameters.push(SqlValue::Text(values_json));
                continue;
            }
            let column = match dimension {
                Grouping::Account => "account_ref",
                Grouping::Project => "project_root",
                Grouping::Harness => {
                    "(CASE WHEN producer='thalamus-harness' THEN harness ELSE producer END)"
                }
                _ => dimension.name(),
            };
            let mut alternatives = Vec::new();
            for value in values {
                if let Some(value) = value {
                    alternatives.push(format!("{column}=?"));
                    parameters.push(SqlValue::Text(value.clone()));
                } else {
                    alternatives.push(format!("{column} IS NULL"));
                }
            }
            parts.push(format!("({})", alternatives.join(" OR ")));
        }
        (parts.join(" AND "), parameters)
    }
}

pub(super) fn bounds(ms: i64, timezone: Tz, grain: Grain) -> Result<(i64, i64), ReportError> {
    if grain == Grain::Hour {
        let start = ms
            .div_euclid(HOUR)
            .checked_mul(HOUR)
            .ok_or(ReportError::Calendar)?;
        return Ok((start, start.checked_add(HOUR).ok_or(ReportError::Calendar)?));
    }
    bucket_bounds_for_date(local_date(ms, timezone)?, timezone, grain)
}

/// A report labels a repeated midnight by its first occurrence. That label
/// isn't necessarily the next boundary: a clock can go back into yesterday
/// and then pass through midnight again. Slice one UTC hour in time order.
pub(super) fn slice_end(
    at: i64,
    hour_end: i64,
    bucket_end: i64,
    timezone: Tz,
    grain: Grain,
) -> Result<i64, ReportError> {
    debug_assert!(at < hour_end && hour_end - at <= HOUR);
    if grain == Grain::Hour || timezone == chrono_tz::UTC {
        return Ok(hour_end);
    }
    let offset = |ms| {
        let utc = DateTime::from_timestamp_millis(ms).ok_or(ReportError::Calendar)?;
        Ok::<_, ReportError>(
            timezone
                .offset_from_utc_datetime(&utc.naive_utc())
                .fix()
                .local_minus_utc(),
        )
    };
    let first = offset(at)?;
    let mut until = if bucket_end > at {
        hour_end.min(bucket_end)
    } else {
        // After the rollback the previous bucket's end is already behind
        // us. With the new offset, the next midnight ends that bucket.
        let local = (at.rem_euclid(DAY) + i64::from(first) * 1000).rem_euclid(DAY);
        hour_end.min(at.checked_add(DAY - local).ok_or(ReportError::Calendar)?)
    };
    // At most one offset transition occurs in a UTC hour in the time zone
    // database. Local dates alone can be equal on both sides of that hour.
    if offset(until - 1)? != first {
        let mut low = at;
        while until - low > 1 {
            let mid = low + (until - low) / 2;
            if offset(mid)? == first {
                low = mid;
            } else {
                until = mid;
            }
        }
    }
    Ok(until)
}

/// Parts of a UTC hour that visits more than one local date. An empty result
/// leaves the hour whole, including clock changes entirely within one date.
pub(super) fn day_parts(start: i64, end: i64, zone: Tz) -> Result<Vec<(i64, i64)>, ReportError> {
    if zone == chrono_tz::UTC || super::allowances::one_local_day(zone, start, end)? {
        return Ok(Vec::new());
    }
    let first = local_date(start, zone)?;
    let mut changes_date = false;
    let mut parts = Vec::new();
    let mut at = start;
    while at < end {
        let date = local_date(at, zone)?;
        changes_date |= date != first;
        let (_, bucket_end) = bucket_bounds_for_date(date, zone, Grain::Day)?;
        let until = slice_end(at, end, bucket_end, zone, Grain::Day)?;
        parts.push((at, until));
        at = until;
    }
    Ok(if changes_date { parts } else { Vec::new() })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReportTokens {
    #[serde(flatten)]
    pub counts: crate::runs::Tokens,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_5m: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_1h: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnitQuantity {
    pub role: String,
    pub unit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity: Option<crate::runs::Quantity>,
    #[serde(skip_serializing_if = "is_zero")]
    pub unknown_quantities: u64,
}
fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct UsageQuantities {
    pub tokens: ReportTokens,
    pub units: Vec<UnitQuantity>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub unknown_quantities: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Quantities(BTreeMap<(String, String), (DecimalSum, u64)>);
pub(super) type QuantityObservation<'a> = (&'a str, &'a str, Option<(i128, i32)>, u64);
fn whole_tokens(sum: &DecimalSum) -> Result<Option<u64>, ReportError> {
    if !sum.initialized {
        return Ok(None);
    }
    let value = if sum.exponent >= 0 {
        sum.units
            .checked_mul(pow10_i128(sum.exponent.unsigned_abs())?)
            .ok_or(ReportError::Arithmetic)?
    } else {
        let divisor = pow10_i128(sum.exponent.unsigned_abs())?;
        if sum.units % divisor != 0 {
            return Ok(None);
        }
        sum.units / divisor
    };
    Ok(Some(
        u64::try_from(value).map_err(|_| ReportError::Arithmetic)?,
    ))
}
impl Quantities {
    pub fn observations(&self) -> impl Iterator<Item = QuantityObservation<'_>> {
        self.0.iter().map(|((role, unit), (sum, unknown))| {
            (
                role.as_str(),
                unit.as_str(),
                sum.initialized.then_some((sum.units, sum.exponent)),
                *unknown,
            )
        })
    }

    pub fn observe(
        &mut self,
        role: &str,
        unit: &str,
        quantity: Option<(i128, i32)>,
        unknown: u64,
    ) -> Result<(), ReportError> {
        // Token totals usually have only a handful of distinct pairs, reused
        // for every cell. Avoid allocating two keys for every observation.
        let found = if self.0.len() <= 8 {
            self.0.iter_mut().find(|((r, u), _)| r == role && u == unit)
        } else {
            None
        };
        let target = match found {
            Some((_, target)) => target,
            None => self.0.entry((role.into(), unit.into())).or_default(),
        };
        if let Some((units, exponent)) = quantity {
            target.0.add_exact(units, exponent)?;
        }
        add_count(&mut target.1, unknown)
    }
    pub fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        for (role, unit, quantity, unknown) in other.observations() {
            self.observe(role, unit, quantity, unknown)?;
        }
        Ok(())
    }
    pub fn render(&self) -> Result<UsageQuantities, ReportError> {
        let mut result = UsageQuantities::default();
        let mut token_roles: BTreeMap<String, DecimalSum> = BTreeMap::new();
        for ((role, unit), (sum, unknown)) in &self.0 {
            if unit == "token" || unit.starts_with("token_cache_") {
                if *unknown != 0 {
                    add_count(
                        result.unknown_quantities.entry(role.clone()).or_default(),
                        *unknown,
                    )?;
                }
                if !sum.initialized {
                    continue;
                }
                token_roles
                    .entry(role.clone())
                    .or_default()
                    .add_exact(sum.units, sum.exponent)?;
                let split = match (role.as_str(), unit.as_str()) {
                    ("cache_write", "token_cache_5m") => Some(&mut result.tokens.cache_write_5m),
                    ("cache_write", "token_cache_1h") => Some(&mut result.tokens.cache_write_1h),
                    _ => None,
                };
                if let Some(split) = split {
                    *split = whole_tokens(sum)?;
                }
            } else {
                result.units.push(UnitQuantity {
                    role: role.clone(),
                    unit: unit.clone(),
                    quantity: sum
                        .initialized
                        .then(|| {
                            i64::try_from(sum.units)
                                .map(|units| crate::runs::Quantity {
                                    units,
                                    exponent: sum.exponent,
                                })
                                .map_err(|_| ReportError::Arithmetic)
                        })
                        .transpose()?,
                    unknown_quantities: *unknown,
                });
            }
        }
        for (role, sum) in token_roles {
            let target = match role.as_str() {
                "input" => &mut result.tokens.counts.input,
                "output" => &mut result.tokens.counts.output,
                "reasoning" => &mut result.tokens.counts.reasoning,
                "cache_read" => &mut result.tokens.counts.cache_read,
                "cache_write" => &mut result.tokens.counts.cache_write,
                _ => continue,
            };
            *target = whole_tokens(&sum)?;
        }
        let counts = &mut result.tokens.counts;
        if let Some(output) = counts.output {
            output
                .checked_add(counts.reasoning.unwrap_or(0))
                .ok_or(ReportError::Arithmetic)?;
        }
        result.tokens.counts.output =
            crate::cache_diagnostics::served_output(counts.output, counts.reasoning);
        Ok(result)
    }
}
