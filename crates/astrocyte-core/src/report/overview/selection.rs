use std::collections::{BTreeMap, BTreeSet};
use std::{fmt, marker::PhantomData};

use chrono_tz::Tz;
use rusqlite::Connection;
use serde::de::{value::MapAccessDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use super::super::{allowances::Plan, analytics, Grain, ReportError, ReportRefusal, ReportRequest};
use super::{comparisons_with_cutoffs, Comparisons, SlotReport, SpendReport, SpendRow, SpendTotal};
use crate::usage_origin::Origin;

macro_rules! wire_names {
    ($name:ident { $($variant:ident => $wire:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String")]
        pub enum $name {
            $(#[serde(rename = $wire)] $variant),+
        }

        impl TryFrom<String> for $name {
            type Error = &'static str;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                match value.as_str() {
                    $($wire => Ok(Self::$variant)),+,
                    _ => Err(concat!("invalid overview ", stringify!($name))),
                }
            }
        }

        impl $name {
            pub const NAMES: &'static [&'static str] = &[$($wire),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire),+
                }
            }
        }
    };
}

wire_names!(OverviewGrain {
    Hour => "hour",
    Day => "day",
});

wire_names!(Split {
    Model => "model",
    Alfonso => "alfonso",
    ParentAlfonso => "parent_alfonso",
    Workload => "workload",
    ProjectId => "project_id",
    Workspace => "workspace",
    Runner => "runner",
    Harness => "harness",
    Provider => "provider",
    Account => "account",
    ChargeBasis => "charge_basis",
    Plan => "plan",
    Project => "project",
});

wire_names!(ListDimension {
    Model => "model",
    Alfonso => "alfonso",
    Workload => "workload",
    ProjectId => "project_id",
    Provider => "provider",
    Harness => "harness",
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    from_ms: i64,
    to_ms: i64,
    compare_to_ms: i64,
}

impl Window {
    fn validate(self) -> Result<(), ReportError> {
        if self.from_ms <= self.to_ms && !(self.from_ms..=self.to_ms).contains(&self.compare_to_ms)
        {
            return Err(ReportError::Refused(ReportRefusal::InvalidRange));
        }
        Ok(())
    }

    fn comparison_cutoff(self) -> Option<i64> {
        // Widening can place a bucket before from_ms, even on a side for which
        // the caller asked to compare nothing.
        (self.compare_to_ms != self.from_ms).then_some(self.compare_to_ms)
    }
}

/// Report-selection fields shared by `spend.overview` and the `overview` part
/// of `spend.share.read`. Routing, the peer clock and allowance input are
/// decoded separately. Deserialize for shape, then validate the expanded reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SelectionRequest(#[serde(deserialize_with = "decode_object")] SelectionFields);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectionFields {
    timezone: String,
    #[serde(default, rename = "where")]
    filters: BTreeMap<String, Vec<Option<String>>>,
    #[serde(deserialize_with = "decode_object")]
    current: Window,
    #[serde(deserialize_with = "decode_object")]
    previous: Window,
    grain: OverviewGrain,
    split: Split,
    #[serde(deserialize_with = "decode_lists")]
    lists: Vec<ListDimension>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_compare_grain"
    )]
    compare_grain: Option<OverviewGrain>,
}

impl SelectionRequest {
    pub const MAX_LISTS: usize = 4;

    /// The private share decoder requires explicit origin before validation.
    pub fn has_explicit_origin(&self) -> bool {
        self.0.filters.contains_key("origin")
    }

    pub fn validate(self) -> Result<Selection, ReportError> {
        let Self(mut input) = self;
        let mut common = ReportRequest {
            timezone: input.timezone.clone(),
            filters: std::mem::take(&mut input.filters),
            ..ReportRequest::default()
        };
        let origin = common.origin()?;
        common
            .filters
            .entry("origin".into())
            .or_insert_with(|| vec![Some(origin.as_str().into())]);

        input.current.validate()?;
        input.previous.validate()?;
        let mut names = BTreeSet::from([input.split.as_str()]);
        for list in &input.lists {
            if !names.insert(list.as_str()) {
                return Err(ReportError::Refused(ReportRefusal::DuplicateGrouping(
                    list.as_str().into(),
                )));
            }
        }

        let mut reports =
            Vec::with_capacity(2 + usize::from(input.compare_grain.is_some()) + input.lists.len());
        let mut add = |slot, window: Window, grain: &str, dimension: Option<&str>| {
            let request = ReportRequest {
                grouping: dimension.into_iter().map(str::to_owned).collect(),
                grain: grain.into(),
                from_ms: Some(window.from_ms),
                to_ms: Some(window.to_ms),
                ..common.clone()
            };
            let (parsed, attribution) = analytics::validate(&request)?;
            let range = parsed.range.ok_or(ReportError::Integrity(
                "overview report needs a bounded interval",
            ))?;
            reports.push(SelectedReport {
                slot,
                request,
                range,
                buckets: (parsed.timezone, parsed.grain),
                attribution,
            });
            Ok::<_, ReportError>(())
        };
        let split = Some(input.split.as_str());
        add(Slot::Current, input.current, input.grain.as_str(), split)?;
        add(Slot::Previous, input.previous, input.grain.as_str(), split)?;
        if let Some(grain) = input.compare_grain {
            add(Slot::Compare, input.previous, grain.as_str(), None)?;
        }
        for &list in &input.lists {
            add(
                Slot::List(list),
                input.current,
                "range",
                Some(list.as_str()),
            )?;
        }
        input.filters = common.filters;
        Ok(Selection {
            request: Self(input),
            origin,
            reports,
        })
    }
}

// Serde's default struct visitor also accepts positional arrays. Windows and
// selections on the wire must be objects.
fn decode_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(PhantomData))
}

fn decode_lists<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<ListDimension>, D::Error> {
    let lists = Vec::deserialize(deserializer)?;
    if lists.len() > SelectionRequest::MAX_LISTS {
        return Err(serde::de::Error::custom(
            "overview accepts at most four lists",
        ));
    }
    Ok(lists)
}

fn decode_compare_grain<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<OverviewGrain>, D::Error> {
    OverviewGrain::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "&'static str")]
pub enum Slot {
    Current,
    Previous,
    Compare,
    List(ListDimension),
}

impl Slot {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Previous => "previous",
            Self::Compare => "compare",
            Self::List(list) => list.as_str(),
        }
    }
}

impl From<Slot> for &'static str {
    fn from(slot: Slot) -> Self {
        slot.as_str()
    }
}

impl TryFrom<String> for Slot {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "current" => Ok(Self::Current),
            "previous" => Ok(Self::Previous),
            "compare" => Ok(Self::Compare),
            _ => ListDimension::try_from(value)
                .map(Self::List)
                .map_err(|_| "invalid overview slot"),
        }
    }
}

#[derive(Debug)]
pub struct SelectedReport {
    slot: Slot,
    request: ReportRequest,
    range: (i64, i64),
    buckets: (Tz, Grain),
    attribution: bool,
}

impl SelectedReport {
    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn request(&self) -> &ReportRequest {
        &self.request
    }

    /// Bounds widened to whole buckets, with day buckets for a range list.
    pub fn normalized_range(&self) -> (i64, i64) {
        self.range
    }

    pub(super) fn bucket_grid(&self) -> (Tz, Grain) {
        self.buckets
    }

    pub fn is_attribution(&self) -> bool {
        self.attribution
    }
}

#[derive(Debug)]
pub struct Selection {
    request: SelectionRequest,
    origin: Origin,
    reports: Vec<SelectedReport>,
}

impl Selection {
    /// The validated request with an explicit origin, including the default.
    pub fn request(&self) -> &SelectionRequest {
        &self.request
    }

    pub fn origin(&self) -> Origin {
        self.origin
    }

    pub fn split(&self) -> Split {
        self.request.0.split
    }

    /// The single report order for calculation and projection.
    pub fn reports(&self) -> &[SelectedReport] {
        &self.reports
    }

    pub(super) fn check_order<T>(&self, reports: &[SlotReport<T>]) -> Result<(), ReportError> {
        if self
            .reports
            .iter()
            .map(SelectedReport::slot)
            .eq(reports.iter().map(|entry| entry.slot))
        {
            Ok(())
        } else {
            Err(ReportError::Integrity(
                "overview report slots differ from the selection",
            ))
        }
    }

    /// The plan spans every validated report in the allowance calendar. An
    /// unmanaged selection has no allowance plan and does not read the store.
    pub fn allowance_plan(&self, conn: &Connection, zone: Tz) -> Result<Option<Plan>, ReportError> {
        if self.origin == Origin::Unmanaged {
            return Ok(None);
        }
        Plan::for_spans(
            conn,
            zone,
            self.reports.iter().map(SelectedReport::normalized_range),
        )
        .map(Some)
    }

    pub fn comparisons(
        &self,
        current: &SpendReport,
        previous: &SpendReport,
    ) -> Result<Comparisons, ReportError> {
        self.compare_rows(&current.rows, &current.totals, &previous.rows)
    }

    pub(super) fn compare_rows(
        &self,
        current: &[SpendRow],
        totals: &[SpendTotal],
        previous: &[SpendRow],
    ) -> Result<Comparisons, ReportError> {
        comparisons_with_cutoffs(
            current,
            totals,
            previous,
            self.split().as_str(),
            self.request.0.current.comparison_cutoff(),
            self.request.0.previous.comparison_cutoff(),
        )
    }
}
