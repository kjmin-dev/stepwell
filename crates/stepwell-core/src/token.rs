//! Run tokens, which prove that a caller received an attempt.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::Millis;
use crate::hash::{Fields, Sink};

/// A secret that signs run tokens.
#[derive(Clone)]
pub struct TokenKey(Hmac<Sha256>);

impl std::fmt::Debug for TokenKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenKey")
    }
}

/// The attempt that a token belongs to.
#[derive(Clone, Copy, Debug)]
pub struct Subject<'a> {
    /// Namespace of the graph.
    pub namespace: &'a str,
    /// ID of the graph.
    pub graph: &'a str,
    /// Key of the task.
    pub task: &'a str,
    /// Number of the attempt.
    pub attempt: u32,
}

impl Sink for Hmac<Sha256> {
    fn put(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
}

impl TokenKey {
    /// Creates a key from its 32 secret bytes.
    ///
    /// # Panics
    ///
    /// Never, because HMAC accepts keys of every length.
    pub fn new(secret: &[u8; 32]) -> Self {
        Self(Hmac::new_from_slice(secret).expect("HMAC accepts keys of every length"))
    }

    fn mac(&self, subject: &Subject<'_>, incarnation: Millis) -> Hmac<Sha256> {
        let mut fields = Fields(self.0.clone());
        fields
            .text("stepwell.run.1")
            .text(subject.namespace)
            .text(subject.graph)
            .int(incarnation)
            .text(subject.task)
            .int(i64::from(subject.attempt));
        fields.0
    }

    /// Computes the token of an attempt. `number` is the number of this key.
    pub fn sign(&self, number: u32, subject: &Subject<'_>, incarnation: Millis) -> String {
        let mac = self.mac(subject, incarnation).finalize().into_bytes();
        format!("swr_{number}_{incarnation}_{}", encode(&mac))
    }

    /// Checks a token that was split by [`parse`].
    pub fn verify(&self, subject: &Subject<'_>, token: &Parsed) -> bool {
        self.mac(subject, token.incarnation)
            .verify_slice(&token.mac)
            .is_ok()
    }
}

/// The parts of a token. They are not verified yet.
#[derive(Clone, Copy, Debug)]
pub struct Parsed {
    /// Number of the key.
    pub key: u32,
    /// Incarnation of the graph.
    pub incarnation: Millis,
    mac: [u8; 32],
}

/// Splits a token into its parts.
pub fn parse(token: &str) -> Option<Parsed> {
    let mut parts = token.strip_prefix("swr_")?.splitn(3, '_');
    Some(Parsed {
        key: parts.next()?.parse().ok()?,
        incarnation: parts.next()?.parse().ok()?,
        mac: decode(parts.next()?)?,
    })
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let group = chunk
            .iter()
            .chain(std::iter::repeat(&0))
            .take(3)
            .fold(0u32, |group, byte| group << 8 | u32::from(*byte));
        for index in 0..=chunk.len() {
            let digit = group >> (18 - 6 * index) & 63;
            text.push(char::from(ALPHABET[digit as usize]));
        }
    }
    text
}

fn decode(text: &str) -> Option<[u8; 32]> {
    if text.len() != 43 {
        return None;
    }
    let mut bytes = [0; 32];
    let (mut group, mut bits, mut at) = (0u32, 0, 0);
    for byte in text.bytes() {
        let digit = ALPHABET.iter().position(|b| *b == byte)?;
        group = group << 6 | u32::try_from(digit).ok()?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            *bytes.get_mut(at)? = u8::try_from(group >> bits & 255).ok()?;
            at += 1;
        }
    }
    // The last digit has two unused bits. They must be zero, so that a token has only one form.
    (group.trailing_zeros() >= 2).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUBJECT: Subject<'_> = Subject {
        namespace: "press",
        graph: "book-9",
        task: "page-1/render",
        attempt: 311,
    };

    fn key() -> TokenKey {
        TokenKey::new(&std::array::from_fn(|i| u8::try_from(i).unwrap()))
    }

    #[test]
    fn test_vector() {
        let token = key().sign(1, &SUBJECT, 1_798_243_200_000);
        assert_eq!(
            token,
            "swr_1_1798243200000_3OQHUtV2n0o8CIYBPQDETDm4LmhQelxvOy6C7h5ytDA"
        );
        let parsed = parse(&token).unwrap();
        assert_eq!((parsed.key, parsed.incarnation), (1, 1_798_243_200_000));
        assert!(key().verify(&SUBJECT, &parsed));
    }

    #[test]
    fn a_token_is_valid_only_for_its_attempt() {
        let parsed = parse(&key().sign(1, &SUBJECT, 5)).unwrap();
        for other in [
            Subject {
                attempt: 312,
                ..SUBJECT
            },
            Subject {
                task: "page-2",
                ..SUBJECT
            },
            Subject {
                graph: "book-8",
                ..SUBJECT
            },
            Subject {
                namespace: "other",
                ..SUBJECT
            },
        ] {
            assert!(!key().verify(&other, &parsed));
        }
        let forged = key().sign(1, &SUBJECT, 5).replace("swr_1_5_", "swr_1_6_");
        assert!(!key().verify(&SUBJECT, &parse(&forged).unwrap()));
    }

    #[test]
    fn malformed_tokens_are_refused() {
        let token = key().sign(1, &SUBJECT, 5);
        let last = &token[..token.len() - 1];
        for text in [
            "",
            "swr_",
            "swr_1_5",
            "swr_x_5_a",
            last,
            &format!("{token}A"),
            &format!("{last}!"),
        ] {
            assert!(parse(text).is_none(), "{text}");
        }
        // A changed unused bit of the last digit must not give a second valid form.
        let forms = ALPHABET
            .iter()
            .filter(|digit| parse(&format!("{last}{}", char::from(**digit))).is_some())
            .count();
        assert_eq!(forms, 16);
    }
}
