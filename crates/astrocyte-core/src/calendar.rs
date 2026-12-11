use chrono::{DateTime, NaiveDate, NaiveTime, Offset, TimeZone};
use chrono_tz::{GapInfo, Tz};

pub(crate) fn local_date(instant_ms: i64, zone: Tz) -> Option<NaiveDate> {
    let utc = DateTime::from_timestamp_millis(instant_ms)?;
    let offset = utc.with_timezone(&zone).offset().fix();
    Some(utc.naive_utc().checked_add_offset(offset)?.date())
}

// A repeated midnight starts at its first occurrence. A skipped midnight or
// date starts at the end of the gap so consecutive periods share a boundary.
pub(crate) fn local_midnight_ms(zone: Tz, date: NaiveDate) -> Option<i64> {
    let midnight = date.and_time(NaiveTime::MIN);
    zone.from_local_datetime(&midnight)
        .earliest()
        .or_else(|| GapInfo::new(&midnight, &zone).and_then(|gap| gap.end))
        .map(|instant| instant.timestamp_millis())
}
