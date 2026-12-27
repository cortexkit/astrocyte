use std::{fmt, io};

use serde::{
    de::{DeserializeSeed, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use serde_json::value::RawValue;

use super::{Bytes, MAX_PAYLOAD};
use crate::report::fleet::compact::{invalid, ReportError};

const BAD_JSON: &str = "invalid compact Overview JSON column";

impl io::Write for Bytes {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.extend(buf).map_err(|_| io::Error::other(BAD_JSON))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(in crate::report::fleet::compact) fn encode<T: Serialize + ?Sized>(
    value: &T,
) -> Result<Vec<u8>, ReportError> {
    let mut out = Bytes::new(MAX_PAYLOAD, "compact Overview JSON column exceeds limit");
    serde_json::to_writer(&mut out, value).map_err(|_| invalid(BAD_JSON))?;
    Ok(out.into_vec())
}

pub(in crate::report::fleet::compact) fn size<T: Serialize + ?Sized>(
    value: &T,
) -> Result<usize, ReportError> {
    #[derive(Default)]
    struct Count(usize);

    impl io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_add(buf.len())
                .ok_or_else(|| io::Error::other(BAD_JSON))?;
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut count = Count::default();
    serde_json::to_writer(&mut count, value).map_err(|_| invalid(BAD_JSON))?;
    Ok(count.0)
}

pub(in crate::report::fleet::compact) fn decode<'a, T: Deserialize<'a>>(
    data: &'a [u8],
) -> Result<T, ReportError> {
    serde_json::from_slice(data).map_err(|_| invalid(BAD_JSON))
}

/// Walk JSON entries without reserving or deserializing a collection of owned values.
pub(in crate::report::fleet::compact) fn sequence<'a>(
    data: &'a [u8],
    mut entry: impl FnMut(&'a RawValue) -> Result<(), ReportError>,
) -> Result<(), ReportError> {
    struct Entries<F> {
        entry: F,
        error: Option<ReportError>,
    }

    impl<'de, F: FnMut(&'de RawValue) -> Result<(), ReportError>> DeserializeSeed<'de>
        for &mut Entries<F>
    {
        type Value = ();

        fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
            deserializer.deserialize_seq(self)
        }
    }

    impl<'de, F: FnMut(&'de RawValue) -> Result<(), ReportError>> Visitor<'de> for &mut Entries<F> {
        type Value = ();

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a compact Overview JSON array")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            while let Some(raw) = seq.next_element::<&RawValue>()? {
                if let Err(error) = (self.entry)(raw) {
                    self.error = Some(error);
                    return Err(serde::de::Error::custom(BAD_JSON));
                }
            }
            Ok(())
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(data);
    let mut entries = Entries {
        entry: &mut entry,
        error: None,
    };
    (&mut entries)
        .deserialize(&mut decoder)
        .map_err(|_| entries.error.unwrap_or_else(|| invalid(BAD_JSON)))?;
    decoder.end().map_err(|_| invalid(BAD_JSON))
}
