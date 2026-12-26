//! Signatures of pushed events according to [Standard Webhooks](https://www.standardwebhooks.com).

use std::fmt;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// Header with the ID of the batch.
pub const ID_HEADER: &str = "webhook-id";
/// Header with the time of sending in seconds.
pub const TIMESTAMP_HEADER: &str = "webhook-timestamp";
/// Header with one signature for each key.
pub const SIGNATURE_HEADER: &str = "webhook-signature";
/// Greatest difference between the clocks of the sender and the receiver in seconds.
pub const TOLERANCE_SECONDS: i64 = 300;

/// A signing key, written as `whsec_` and Base64.
#[derive(Clone)]
pub struct Secret(Hmac<Sha256>);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret")
    }
}

/// The text is not a valid signing key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidSecret;

impl fmt::Display for InvalidSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a signing key consists of whsec_ and at least 24 bytes in Base64")
    }
}

impl std::error::Error for InvalidSecret {}

/// Why a request was not accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidSignature {
    /// A header is missing or malformed.
    Header,
    /// The request is too old, or the clocks disagree.
    Timestamp,
    /// No signature belongs to one of the keys and the body.
    Signature,
}

impl fmt::Display for InvalidSignature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Header => "a webhook header is missing or malformed",
            Self::Timestamp => "the timestamp differs from the clock by more than five minutes",
            Self::Signature => "no signature belongs to the body and one of the keys",
        })
    }
}

impl std::error::Error for InvalidSignature {}

impl Secret {
    /// Reads a key.
    ///
    /// # Errors
    ///
    /// Fails if the prefix is missing, the rest is not Base64, or the key is too short.
    pub fn parse(text: &str) -> Result<Self, InvalidSecret> {
        let encoded = text.trim().strip_prefix("whsec_").ok_or(InvalidSecret)?;
        let bytes = BASE64_STANDARD.decode(encoded).map_err(|_| InvalidSecret)?;
        if bytes.len() < 24 {
            return Err(InvalidSecret);
        }
        Hmac::new_from_slice(&bytes)
            .map(Self)
            .map_err(|_| InvalidSecret)
    }

    /// The text of a key made of random bytes.
    pub fn text(random: &[u8; 32]) -> String {
        format!("whsec_{}", BASE64_STANDARD.encode(random))
    }

    fn mac(&self, id: &str, timestamp: i64, body: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        mac.update(format!("{id}.{timestamp}.").as_bytes());
        mac.update(body);
        mac
    }
}

/// The value of [`ID_HEADER`]. The same batch always has the same ID.
pub fn batch_id(namespace: &str, graph: &str, incarnation: i64, first: i64, last: i64) -> String {
    use sha2::Digest;
    let text = format!("{namespace}|{graph}|{incarnation}|{first}|{last}");
    let digest = Sha256::digest(text.as_bytes());
    format!(
        "evb_{}",
        base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(&digest[..16])
    )
}

/// The value of [`SIGNATURE_HEADER`], with one signature for each key.
pub fn sign(secrets: &[Secret], id: &str, timestamp: i64, body: &[u8]) -> String {
    let signatures: Vec<String> = secrets
        .iter()
        .map(|secret| {
            let bytes = secret.mac(id, timestamp, body).finalize().into_bytes();
            format!("v1,{}", BASE64_STANDARD.encode(bytes))
        })
        .collect();
    signatures.join(" ")
}

/// Checks the headers of a request. `now` is the current time in seconds.
///
/// # Errors
///
/// Says which check failed.
pub fn verify(
    secrets: &[Secret],
    id: Option<&str>,
    timestamp: Option<&str>,
    signatures: Option<&str>,
    body: &[u8],
    now: i64,
) -> Result<(), InvalidSignature> {
    let (Some(id), Some(timestamp), Some(signatures)) = (id, timestamp, signatures) else {
        return Err(InvalidSignature::Header);
    };
    let timestamp: i64 = timestamp.parse().map_err(|_| InvalidSignature::Header)?;
    if (now - timestamp).abs() > TOLERANCE_SECONDS {
        return Err(InvalidSignature::Timestamp);
    }
    let is_valid = signatures
        .split(' ')
        .filter_map(|signature| signature.strip_prefix("v1,"))
        .filter_map(|text| BASE64_STANDARD.decode(text).ok())
        .any(|bytes| {
            secrets
                .iter()
                .any(|secret| secret.mac(id, timestamp, body).verify_slice(&bytes).is_ok())
        });
    if is_valid {
        Ok(())
    } else {
        Err(InvalidSignature::Signature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_of_the_specification_is_signed_the_same_way() {
        let secret = Secret::parse("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap();
        let (id, time) = ("msg_p5jXN8AQM9LWM0D4loKWxJek", 1_614_265_330);
        let body = br#"{"test": 2432232314}"#;
        let signature = sign(std::slice::from_ref(&secret), id, time, body);
        assert_eq!(signature, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
        let check = |body: &[u8], now| {
            let time = time.to_string();
            verify(
                std::slice::from_ref(&secret),
                Some(id),
                Some(&time),
                Some(&signature),
                body,
                now,
            )
        };
        assert_eq!(check(body, time + 300), Ok(()));
        assert_eq!(check(body, time + 301), Err(InvalidSignature::Timestamp));
        assert_eq!(check(b"{}", time), Err(InvalidSignature::Signature));
    }

    #[test]
    fn keys_can_be_changed_without_an_interruption() {
        let secrets = [Secret::text(&[1; 32]), Secret::text(&[2; 32])];
        let secrets = secrets.map(|text| Secret::parse(&text).unwrap());
        let both = sign(&secrets, "a", 5, b"x");
        for secret in &secrets {
            let own = std::slice::from_ref(secret);
            assert_eq!(
                verify(own, Some("a"), Some("5"), Some(&both), b"x", 5),
                Ok(())
            );
        }
        assert_eq!(
            verify(&secrets, None, None, None, b"", 0),
            Err(InvalidSignature::Header)
        );
        assert!(Secret::parse("whsec_AAAA").is_err() && Secret::parse("abc").is_err());
    }
}
