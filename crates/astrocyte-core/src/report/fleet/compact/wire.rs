//! Frame and column boundaries. Only the numeric columns use sparse masks.

pub(super) mod json;
mod number;

use std::{borrow::Cow, io::Read};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use ruzstd::{
    decoding::StreamingDecoder,
    encoding::{compress_to_vec, CompressionLevel},
};

use super::{invalid, ReportError};
pub(super) use number::{get, put, Reader, Writer};

pub(super) const MIB: usize = 1024 * 1024;
pub(super) const MAX_BODY: usize = 4 * MIB - 4 * 1024;
pub(super) const MAX_PAYLOAD: usize = 16 * MIB;
pub(super) const MAX_EXPANDED: usize = 32 * MIB;
const MAX_WINDOW: u64 = 8 * 1024 * 1024;
pub(super) const NUMERIC: usize = 29;
const VERSION: u8 = 1;

pub(super) struct Budget {
    left: usize,
    reason: &'static str,
}

impl Budget {
    pub(super) fn new(left: usize, reason: &'static str) -> Self {
        Self { left, reason }
    }

    pub(super) fn spend(&mut self, n: usize) -> Result<(), ReportError> {
        self.left = self
            .left
            .checked_sub(n)
            .ok_or_else(|| invalid(self.reason))?;
        Ok(())
    }
}

pub(super) struct Bytes {
    data: Vec<u8>,
    budget: Budget,
}

impl Bytes {
    pub(super) fn new(max: usize, reason: &'static str) -> Self {
        Self {
            data: Vec::new(),
            budget: Budget::new(max, reason),
        }
    }

    pub(super) fn extend(&mut self, bytes: &[u8]) -> Result<(), ReportError> {
        self.budget.spend(bytes.len())?;
        self.data.extend_from_slice(bytes);
        Ok(())
    }

    pub(super) fn into_vec(self) -> Vec<u8> {
        self.data
    }
}

pub(super) fn compress(payload: &[u8]) -> Result<String, ReportError> {
    if payload.len() > MAX_PAYLOAD {
        return Err(invalid("compact Overview payload exceeds limit"));
    }
    // The pinned Fastest encoder emits a single frame with a 128 KiB window.
    let compressed = compress_to_vec(payload, CompressionLevel::Fastest);
    if 4 * compressed.len().div_ceil(3) > MAX_BODY {
        return Err(invalid("compact Overview base64 body exceeds limit"));
    }
    Ok(STANDARD.encode(compressed))
}

pub(super) fn decompress(encoded: &str) -> Result<Vec<u8>, ReportError> {
    if encoded.len() > MAX_BODY {
        return Err(invalid("compact Overview base64 body exceeds limit"));
    }
    let compressed = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("invalid compact Overview base64"))?;
    let [0x28, 0xb5, 0x2f, 0xfd, descriptor, ..] = compressed.as_slice() else {
        return Err(invalid("invalid compact Overview zstd frame"));
    };
    let bad_frame = || invalid("invalid compact Overview zstd frame");
    let mut decoder = StreamingDecoder::new_with_max_window_size(compressed.as_slice(), MAX_WINDOW)
        .map_err(|_| bad_frame())?;
    let declared_size = usize::try_from(decoder.decoder.content_size()).map_err(|_| bad_frame())?;
    if declared_size > MAX_PAYLOAD {
        return Err(invalid("compact Overview payload exceeds limit"));
    }
    let mut payload = Bytes::new(MAX_PAYLOAD, "compact Overview payload exceeds limit");
    let mut buffer = [0; 8192];
    loop {
        let n = decoder.read(&mut buffer).map_err(|_| bad_frame())?;
        if n == 0 {
            break;
        }
        payload.extend(&buffer[..n])?;
    }
    let (tail, frame) = decoder.into_parts();
    let payload = payload.into_vec();
    // The content size is present for a single segment or a nonzero size flag.
    if !tail.is_empty()
        || !frame.is_finished()
        || (descriptor & 0xe0 != 0 && declared_size != payload.len())
        || frame
            .get_checksum_from_data()
            .is_some_and(|sum| frame.get_calculated_checksum() != Some(sum))
    {
        return Err(bad_frame());
    }
    Ok(payload)
}

pub(super) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], ReportError> {
    let (value, rest) = input
        .split_at_checked(n)
        .ok_or_else(|| invalid("truncated compact Overview column"))?;
    *input = rest;
    Ok(value)
}

fn expanded_budget(lengths: impl IntoIterator<Item = usize>) -> Result<(), ReportError> {
    let mut size = Budget::new(
        MAX_EXPANDED,
        "compact Overview expanded columns exceed limit",
    );
    size.spend(1)?;
    for len in lengths {
        size.spend(number::Varint::new(len as u128).bytes().len())?;
        size.spend(len)?;
    }
    Ok(())
}

pub(super) fn pack(
    numeric: [Vec<u8>; NUMERIC],
    json: [Vec<u8>; 3],
) -> Result<Vec<u8>, ReportError> {
    expanded_budget(numeric.iter().chain(&json).map(Vec::len))?;
    let mut payload = Bytes::new(MAX_PAYLOAD, "compact Overview payload exceeds limit");
    payload.extend(&[VERSION])?;
    for col in &numeric {
        let masked = col.len().div_ceil(8) + col.iter().filter(|&&b| b != 0).count();
        let use_masks = masked < col.len();
        let size_tag = number::Varint::new(if use_masks { col.len() as u128 } else { 0 });
        put(
            &mut payload,
            (size_tag.bytes().len() + if use_masks { masked } else { col.len() }) as u128,
        )?;
        payload.extend(size_tag.bytes())?;
        if use_masks {
            for chunk in col.chunks(8) {
                let mut mask = 0;
                for (i, &byte) in chunk.iter().enumerate() {
                    if byte != 0 {
                        mask |= 1 << i;
                    }
                }
                payload.extend(&[mask])?;
                for &byte in chunk.iter().filter(|&&b| b != 0) {
                    payload.extend(&[byte])?;
                }
            }
        } else {
            payload.extend(col)?;
        }
    }
    for col in &json {
        put(&mut payload, col.len() as u128)?;
        payload.extend(col)?;
    }
    Ok(payload.into_vec())
}

type Columns<'a> = ([Cow<'a, [u8]>; NUMERIC], [&'a [u8]; 3]);

pub(super) fn unpack(mut payload: &[u8]) -> Result<Columns<'_>, ReportError> {
    if take(&mut payload, 1)? != [VERSION] {
        return Err(invalid("unknown compact Overview version"));
    }
    let mut sparse = [(0, &[][..]); NUMERIC];
    for (expanded, content) in &mut sparse {
        let len = get(&mut payload)?;
        *content = take(&mut payload, len)?;
        *expanded = get(content)?;
    }
    let mut json = [&[][..]; 3];
    for col in &mut json {
        let len = get(&mut payload)?;
        *col = take(&mut payload, len)?;
    }
    if !payload.is_empty() {
        return Err(invalid("trailing compact Overview bytes"));
    }
    expanded_budget(
        sparse
            .iter()
            .map(|&(len, data)| if len == 0 { data.len() } else { len })
            .chain(json.iter().map(|col| col.len())),
    )?;

    let mut numeric = std::array::from_fn(|_| Cow::Borrowed(&[][..]));
    for (col, (len, data)) in numeric.iter_mut().zip(sparse) {
        *col = if len == 0 {
            Cow::Borrowed(data)
        } else {
            Cow::Owned(expand(len, data)?)
        };
    }
    Ok((numeric, json))
}

fn expand(len: usize, mut data: &[u8]) -> Result<Vec<u8>, ReportError> {
    let bad_mask = || invalid("invalid compact Overview sparse column");
    if data.len() < len.div_ceil(8) {
        return Err(bad_mask());
    }
    let mut out = vec![0; len];
    for chunk in out.chunks_mut(8) {
        let mask = take(&mut data, 1)?[0];
        if u16::from(mask) >> chunk.len() != 0 {
            return Err(bad_mask());
        }
        for (i, byte) in chunk.iter_mut().enumerate() {
            if mask & (1 << i) != 0 {
                *byte = take(&mut data, 1)?[0];
                if *byte == 0 {
                    return Err(bad_mask());
                }
            }
        }
    }
    if !data.is_empty() {
        return Err(bad_mask());
    }
    Ok(out)
}
