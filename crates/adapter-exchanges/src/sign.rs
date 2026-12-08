use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

pub const RECV_WINDOW: &str = "5000";
pub const SIGN_TYPE: &str = "2";

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
const UPPER_HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

pub fn percent_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if is_unreserved(byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(UPPER_HEX_DIGITS[usize::from(byte >> 4)]));
            encoded.push(char::from(UPPER_HEX_DIGITS[usize::from(byte & 0x0f)]));
        }
    }
    encoded
}

pub fn encode_query(params: &[(&str, String)]) -> String {
    let mut sorted: Vec<&(&str, String)> = params.iter().collect();
    sorted.sort_by(|left, right| left.0.cmp(right.0).then_with(|| left.1.cmp(&right.1)));
    sorted
        .into_iter()
        .map(|(key, value)| format!("{}={}", percent_encode(key), percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

pub fn sign_payload(
    api_secret: &str,
    timestamp_ms: i64,
    api_key: &str,
    recv_window: &str,
    raw_query: &str,
) -> Option<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(api_secret.as_bytes()).ok()?;
    mac.update(format!("{timestamp_ms}{api_key}{recv_window}{raw_query}").as_bytes());
    Some(hex_lower(&mac.finalize().into_bytes()))
}
