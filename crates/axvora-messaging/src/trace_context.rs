//! W3C Trace Context header validation for outbox envelopes.

pub(crate) fn valid_traceparent(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 55
        || &bytes[..2] != b"00"
        || bytes[2] != b'-'
        || bytes[35] != b'-'
        || bytes[52] != b'-'
    {
        return false;
    }
    let trace_id = &bytes[3..35];
    let parent_id = &bytes[36..52];
    let flags = &bytes[53..55];
    trace_id.iter().all(is_lower_hex)
        && trace_id.iter().any(|byte| *byte != b'0')
        && parent_id.iter().all(is_lower_hex)
        && parent_id.iter().any(|byte| *byte != b'0')
        && flags.iter().all(is_lower_hex)
        && flags[0] == b'0'
        // W3C Trace Context Level 2 defines sampled (bit 0) and random
        // trace ID (bit 1); the remaining bits are reserved and must be 0.
        && matches!(flags[1], b'0'..=b'3')
}

pub(crate) fn is_lower_hex(byte: &u8) -> bool {
    matches!(*byte, b'0'..=b'9' | b'a'..=b'f')
}

pub(crate) fn valid_tracestate(value: &str) -> bool {
    if value.len() > 512 || !value.is_ascii() {
        return false;
    }
    if value.is_empty() {
        return true;
    }

    let mut keys = std::collections::BTreeSet::new();
    for (index, member) in value.split(',').enumerate() {
        if index >= 32 {
            return false;
        }
        let member = member.trim_matches([' ', '\t']);
        if member.is_empty() {
            continue;
        }
        let Some((key, item_value)) = member.split_once('=') else {
            return false;
        };
        if !valid_tracestate_key(key) || !valid_tracestate_value(item_value) || !keys.insert(key) {
            return false;
        }
    }
    true
}

pub(crate) fn valid_tracestate_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(*byte, b'_' | b'-' | b'*' | b'/' | b'@')
        })
}

pub(crate) fn valid_tracestate_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && bytes.last().is_some_and(|byte| *byte != b' ')
        && bytes
            .iter()
            .all(|byte| matches!(*byte, b' ' | 0x21..=0x2b | 0x2d..=0x3c | 0x3e..=0x7e))
}
