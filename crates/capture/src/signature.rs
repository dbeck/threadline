//! Details of the signature on a thinking block that arrived without text.
//!
//! The format is not published, so this reads only what has been observed: the
//! prefix and suffix that a relay adds, the kind of the block, and the size of
//! the opaque payload. Anything else is left out.

use base64::Engine;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Signature {
    pub received_bytes: usize,
    /// The routing label a relay put in front of the signature.
    pub prefix: Option<String>,
    /// The endpoint a relay appended after the signature.
    pub relay: Option<String>,
    /// The block kind the signature names, e.g. `thinking` or `narration`.
    pub label: Option<String>,
    pub opaque_bytes: Option<usize>,
}

impl Signature {
    pub fn inspect(signature: &str) -> Self {
        let mut found = Self {
            received_bytes: signature.len(),
            ..Self::default()
        };
        let mut rest = signature;
        if let Some((prefix, after)) = rest.split_once(':')
            && !prefix.is_empty()
            && prefix.bytes().all(|byte| byte.is_ascii_lowercase())
        {
            found.prefix = Some(prefix.to_string());
            rest = after;
        }
        let (core, suffix) = match rest.split_once('.') {
            Some((core, suffix)) => (core, Some(suffix)),
            None => (rest, None),
        };
        found.relay = suffix.and_then(relay);
        if let Some(bytes) = decode(core) {
            let (label, opaque_bytes) = payload_facts(&bytes);
            found.label = label;
            found.opaque_bytes = opaque_bytes;
        }
        found
    }

    /// Read the signature in the stored JSON of an opaque thinking block.
    pub fn of_block(content: &str) -> Option<Self> {
        let block: serde_json::Value = serde_json::from_str(content).ok()?;
        block["signature"].as_str().map(Self::inspect)
    }
}

/// The `endpoint_slug` of a relay suffix, or the whole suffix without one.
fn relay(suffix: &str) -> Option<String> {
    let bytes = decode(suffix)?;
    let text = String::from_utf8(bytes).ok()?;
    match serde_json::from_str::<serde_json::Value>(&text) {
        Ok(value) => Some(
            value["endpoint_slug"]
                .as_str()
                .map(str::to_string)
                .unwrap_or(text),
        ),
        Err(_) => Some(text),
    }
}

fn decode(text: &str) -> Option<Vec<u8>> {
    let engine = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let standard: String = text
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    engine.decode(standard).ok()
}

/// The observed layout is a message whose field 2 is the payload; the
/// payload's field 1 is a small message holding the label, and its field 5
/// is the opaque payload.
fn payload_facts(bytes: &[u8]) -> (Option<String>, Option<usize>) {
    let Some(top) = fields(bytes) else {
        return (None, None);
    };
    let Some(payload) = top
        .iter()
        .find_map(|(number, value)| (*number == 2).then_some(*value).flatten())
    else {
        return (None, None);
    };
    let Some(inner) = fields(payload) else {
        return (None, None);
    };
    let label = inner
        .iter()
        .find_map(|(number, value)| (*number == 1).then_some(*value).flatten())
        .and_then(fields)
        .and_then(|header| {
            header.into_iter().find_map(|(_, value)| {
                let text = std::str::from_utf8(value?).ok()?;
                (!text.is_empty() && text.bytes().all(|byte| byte.is_ascii_lowercase()))
                    .then(|| text.to_string())
            })
        });
    let opaque_bytes = inner
        .iter()
        .find_map(|(number, value)| (*number == 5).then_some(*value).flatten())
        .map(<[u8]>::len);
    (label, opaque_bytes)
}

/// A protobuf field: its number, and its bytes when it is length-delimited.
type Field<'a> = (u64, Option<&'a [u8]>);

/// The fields of a protobuf message. `None` when the bytes are not a
/// message.
fn fields(bytes: &[u8]) -> Option<Vec<Field<'_>>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let key = varint(bytes, &mut at)?;
        let number = key >> 3;
        match key & 7 {
            0 => {
                varint(bytes, &mut at)?;
                out.push((number, None));
            }
            1 => {
                at = at.checked_add(8).filter(|end| *end <= bytes.len())?;
                out.push((number, None));
            }
            2 => {
                let length = usize::try_from(varint(bytes, &mut at)?).ok()?;
                let end = at.checked_add(length).filter(|end| *end <= bytes.len())?;
                out.push((number, Some(&bytes[at..end])));
                at = end;
            }
            5 => {
                at = at.checked_add(4).filter(|end| *end <= bytes.len())?;
                out.push((number, None));
            }
            _ => return None,
        }
    }
    Some(out)
}

fn varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*at)?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_varint(mut value: usize, out: &mut Vec<u8>) {
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    fn bytes_field(number: u8, value: &[u8], out: &mut Vec<u8>) {
        out.push(number << 3 | 2);
        encode_varint(value.len(), out);
        out.extend_from_slice(value);
    }

    /// A signature core in the observed layout, base64-encoded.
    fn core(label: &str, opaque: usize) -> String {
        let mut header = vec![0x08, 0x14, 0x18, 0x02, 0x38, 0x01];
        bytes_field(8, label.as_bytes(), &mut header);
        let mut payload = Vec::new();
        bytes_field(1, &header, &mut payload);
        bytes_field(2, &[7; 12], &mut payload);
        bytes_field(3, &[9; 12], &mut payload);
        bytes_field(4, &[1; 48], &mut payload);
        bytes_field(5, &vec![0xab; opaque], &mut payload);
        let mut top = vec![0x08, 0x04];
        bytes_field(2, &payload, &mut top);
        top.extend_from_slice(&[0x18, 0x01]);
        base64::engine::general_purpose::STANDARD.encode(top)
    }

    #[test]
    fn an_unwrapped_signature_yields_its_label_and_payload_size() {
        let signature = core("thinking", 700);
        let found = Signature::inspect(&signature);
        assert_eq!(found.received_bytes, signature.len());
        assert_eq!(found.label.as_deref(), Some("thinking"));
        assert_eq!(found.opaque_bytes, Some(700));
        assert_eq!(found.prefix, None);
        assert_eq!(found.relay, None);
    }

    #[test]
    fn a_relay_prefix_is_split_off_before_decoding() {
        let found = Signature::inspect(&format!("azure:{}", core("narration", 90)));
        assert_eq!(found.prefix.as_deref(), Some("azure"));
        assert_eq!(found.label.as_deref(), Some("narration"));
        assert_eq!(found.opaque_bytes, Some(90));
    }

    #[test]
    fn a_relay_suffix_is_split_off_and_names_the_endpoint() {
        let suffix = base64::engine::general_purpose::STANDARD
            .encode(r#"{"endpoint_slug":"vendor/model|region"}"#);
        let found = Signature::inspect(&format!("{}.{suffix}", core("thinking", 4449)));
        assert_eq!(found.relay.as_deref(), Some("vendor/model|region"));
        assert_eq!(found.label.as_deref(), Some("thinking"));
        assert_eq!(found.opaque_bytes, Some(4449));
    }

    #[test]
    fn a_malformed_signature_keeps_only_its_size() {
        let found = Signature::inspect("not a signature!");
        assert_eq!(found.received_bytes, 16);
        assert_eq!(found.label, None);
        assert_eq!(found.opaque_bytes, None);

        let truncated = core("thinking", 300);
        let found = Signature::inspect(&truncated[..truncated.len() / 2]);
        assert_eq!(found.opaque_bytes, None);
    }

    #[test]
    fn a_stored_block_yields_its_signature() {
        let signature = core("thinking", 64);
        let block = serde_json::json!({"type": "thinking", "thinking": "", "signature": signature});
        assert_eq!(
            Signature::of_block(&block.to_string()),
            Some(Signature::inspect(&signature))
        );
        assert_eq!(Signature::of_block("plain text"), None);
    }
}
