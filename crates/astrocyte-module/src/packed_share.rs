//! Wire format for packed report share results (inside the route's `result`).

use std::io::{self, Read};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use ruzstd::{
    decoding::StreamingDecoder,
    encoding::{compress_to_vec, CompressionLevel},
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

const MAX_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const ZSTD: &str = "zstd";

pub(crate) fn requested(params: &Value) -> bool {
    params["part"] == "report" && params["pack"] == ZSTD
}

pub(crate) fn pack(result: &Value) -> serde_json::Result<Value> {
    let json = serde_json::to_vec(result)?;
    let compressed = compress_to_vec(json.as_slice(), CompressionLevel::Fastest);
    Ok(json!({"packed":{"zstd":STANDARD.encode(compressed),"bytes":json.len()}}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    packed: Packed,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Packed {
    zstd: String,
    bytes: u64,
}

pub(crate) fn unpack<T: DeserializeOwned>(result: Value) -> serde_json::Result<T> {
    use serde::de::Error as _;

    let Envelope { packed } = serde_json::from_value(result)?;
    if packed.bytes > MAX_BYTES {
        return Err(serde_json::Error::custom("packed report exceeds 64 MiB"));
    }
    let compressed = STANDARD
        .decode(packed.zstd)
        .map_err(serde_json::Error::custom)?;
    let decoder = || {
        StreamingDecoder::new_with_max_window_size(compressed.as_slice(), MAX_BYTES)
            .map_err(serde_json::Error::custom)
    };

    // Verify the length before allocating a JSON buffer. Even a frame that
    // falsely declares 64 MiB cannot make us buffer its expanded payload.
    let mut verified = decoder()?.take(packed.bytes);
    let decoded = io::copy(&mut verified, &mut io::sink()).map_err(serde_json::Error::custom)?;
    let (tail, frame) = verified.into_inner().into_parts();
    if decoded != packed.bytes
        || !frame.is_finished()
        || frame.can_collect() != 0
        || (frame.content_size() != 0 && frame.content_size() != decoded)
    {
        return Err(serde_json::Error::custom("packed report length mismatch"));
    }
    if !tail.is_empty() {
        return Err(serde_json::Error::custom(
            "trailing data after packed report",
        ));
    }
    if frame
        .get_checksum_from_data()
        .is_some_and(|checksum| frame.get_calculated_checksum() != Some(checksum))
    {
        return Err(serde_json::Error::custom("packed report checksum mismatch"));
    }

    drop(frame);
    let len = usize::try_from(decoded).map_err(serde_json::Error::custom)?;
    let mut json = vec![0; len];
    decoder()?
        .read_exact(&mut json)
        .map_err(serde_json::Error::custom)?;
    serde_json::from_slice(&json)
}
