use std::borrow::Cow;

use super::{take, Budget, Bytes, MAX_EXPANDED, NUMERIC};
use crate::report::fleet::compact::{invalid, ReportError};

pub(super) struct Varint {
    bytes: [u8; 19],
    len: usize,
}

impl Varint {
    pub(super) fn new(mut value: u128) -> Self {
        let mut bytes = [0; 19];
        let mut len = 0;
        loop {
            let low = value.to_le_bytes()[0] & 0x7f;
            value >>= 7;
            bytes[len] = low | if value == 0 { 0 } else { 0x80 };
            len += 1;
            if value == 0 {
                return Self { bytes, len };
            }
        }
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

fn read(input: &mut &[u8]) -> Result<u128, ReportError> {
    let mut value = 0;
    for shift in (0..128).step_by(7) {
        let byte = take(input, 1)?[0];
        let low = byte & 0x7f;
        if shift == 126 && byte > 3 {
            break;
        }
        value |= u128::from(low) << shift;
        if byte == low {
            if shift != 0 && low == 0 {
                break;
            }
            return Ok(value);
        }
    }
    Err(invalid("invalid compact Overview varint"))
}

pub(in crate::report::fleet::compact) fn get(input: &mut &[u8]) -> Result<usize, ReportError> {
    usize::try_from(read(input)?).map_err(|_| ReportError::Arithmetic)
}

pub(in crate::report::fleet::compact) fn put(
    out: &mut Bytes,
    value: u128,
) -> Result<(), ReportError> {
    out.extend(Varint::new(value).bytes())
}

fn zigzag(value: i128) -> u128 {
    u128::from_ne_bytes(((value << 1) ^ (value >> 127)).to_ne_bytes())
}

fn unzigzag(value: u128) -> i128 {
    i128::from_ne_bytes((value >> 1).to_ne_bytes()) ^ -i128::from(value & 1 != 0)
}

const SCALES: [i128; 4] = [1_000_000_000, 1_000_000, 1_000, 1];

pub(in crate::report::fleet::compact) struct Writer {
    columns: [Vec<u8>; NUMERIC],
    budget: Budget,
}

impl Writer {
    pub(in crate::report::fleet::compact) fn new() -> Self {
        Self {
            columns: std::array::from_fn(|_| Vec::new()),
            budget: Budget::new(
                MAX_EXPANDED,
                "compact Overview expanded columns exceed limit",
            ),
        }
    }

    pub(in crate::report::fleet::compact) fn columns(self) -> [Vec<u8>; NUMERIC] {
        self.columns
    }

    pub(in crate::report::fleet::compact) fn unsigned(
        &mut self,
        col: usize,
        value: u128,
    ) -> Result<(), ReportError> {
        let bytes = Varint::new(value);
        self.budget.spend(bytes.bytes().len())?;
        self.columns[col].extend_from_slice(bytes.bytes());
        Ok(())
    }

    pub(in crate::report::fleet::compact) fn signed(
        &mut self,
        col: usize,
        value: i128,
    ) -> Result<(), ReportError> {
        self.unsigned(col, zigzag(value))
    }

    pub(in crate::report::fleet::compact) fn exact(
        &mut self,
        col: usize,
        value: i128,
    ) -> Result<(), ReportError> {
        let (tag, scale) = SCALES
            .into_iter()
            .enumerate()
            .find(|&(_, s)| value % s == 0)
            .expect("the final scale divides every integer");
        let quotient = zigzag(value / scale);
        if quotient >= u128::MAX >> 2 {
            self.unsigned(col, u128::MAX)?;
            self.unsigned(col, quotient)?;
            self.unsigned(col, tag as u128)
        } else {
            self.unsigned(col, quotient * 4 + tag as u128)
        }
    }
}

pub(in crate::report::fleet::compact) struct Reader<'a> {
    columns: [&'a [u8]; NUMERIC],
}

impl<'a> Reader<'a> {
    pub(in crate::report::fleet::compact) fn new(columns: &'a [Cow<'_, [u8]>; NUMERIC]) -> Self {
        Self {
            columns: std::array::from_fn(|i| columns[i].as_ref()),
        }
    }

    pub(in crate::report::fleet::compact) fn finish(self) -> Result<(), ReportError> {
        if self.columns.into_iter().any(|col| !col.is_empty()) {
            return Err(invalid("trailing compact Overview numeric column data"));
        }
        Ok(())
    }

    pub(in crate::report::fleet::compact) fn unsigned<T: TryFrom<u128>>(
        &mut self,
        col: usize,
    ) -> Result<T, ReportError> {
        T::try_from(read(&mut self.columns[col])?).map_err(|_| ReportError::Arithmetic)
    }

    pub(in crate::report::fleet::compact) fn signed(
        &mut self,
        col: usize,
    ) -> Result<i128, ReportError> {
        self.unsigned(col).map(unzigzag)
    }

    pub(in crate::report::fleet::compact) fn exact<T: TryFrom<i128>>(
        &mut self,
        col: usize,
    ) -> Result<T, ReportError> {
        let code: u128 = self.unsigned(col)?;
        let (value, tag) = if code == u128::MAX {
            (self.unsigned(col)?, self.unsigned(col)?)
        } else {
            (
                code >> 2,
                usize::try_from(code & 3).map_err(|_| ReportError::Arithmetic)?,
            )
        };
        let scale = SCALES
            .get(tag)
            .ok_or_else(|| invalid("invalid compact Overview exact scale"))?;
        let value = unzigzag(value)
            .checked_mul(*scale)
            .ok_or(ReportError::Arithmetic)?;
        T::try_from(value).map_err(|_| ReportError::Arithmetic)
    }
}
