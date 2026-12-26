//! The byte format for lists of fields, and the hashes that decide whether a result is valid.

use std::fmt;

use sha2::{Digest, Sha256};

use crate::model::{Condition, TaskState};

/// Version byte and SHA-256 digest.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hash([u8; 33]);

/// Version of all current hash definitions.
const VERSION: u8 = 1;

impl Hash {
    /// The digest of the exact bytes of a result.
    pub fn of_bytes(bytes: &[u8]) -> Self {
        Self::from_digest(Sha256::digest(bytes).into())
    }

    /// A digest that an executor supplied.
    pub fn from_digest(digest: [u8; 32]) -> Self {
        let mut hash = [VERSION; 33];
        hash[1..].copy_from_slice(&digest);
        Self(hash)
    }

    /// The bytes as they are stored.
    pub fn as_bytes(&self) -> &[u8; 33] {
        &self.0
    }

    /// Reads stored bytes.
    pub fn from_stored(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self)
    }

    /// Reads the form `sha256:` with 64 hexadecimal digits.
    pub fn from_text(text: &str) -> Option<Self> {
        let hex = text.strip_prefix("sha256:")?.as_bytes();
        if hex.len() != 64 {
            return None;
        }
        let digit = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        };
        let mut digest = [0; 32];
        for (byte, [high, low]) in digest.iter_mut().zip(hex.as_chunks().0) {
            *byte = digit(*high)? << 4 | digit(*low)?;
        }
        Some(Self::from_digest(digest))
    }

    /// The form `sha256:` with 64 hexadecimal digits.
    pub fn to_text(&self) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut text = String::with_capacity(71);
        text.push_str("sha256:");
        for byte in &self.0[1..] {
            text.push(char::from(DIGITS[usize::from(byte >> 4)]));
            text.push(char::from(DIGITS[usize::from(byte & 15)]));
        }
        text
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.0[0], &self.to_text()[7..19])
    }
}

/// Receives the encoded bytes of a field list.
pub(crate) trait Sink {
    fn put(&mut self, bytes: &[u8]);
}

impl Sink for Sha256 {
    fn put(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
}

/// Encodes a list of fields: the length of each field as 32-bit big-endian integer, then its
/// content.
pub(crate) struct Fields<S>(pub S);

impl<S: Sink> Fields<S> {
    pub fn bytes(&mut self, bytes: &[u8]) -> &mut Self {
        let len = u32::try_from(bytes.len()).expect("fields are shorter than 4 GiB");
        self.0.put(&len.to_be_bytes());
        self.0.put(bytes);
        self
    }

    pub fn text(&mut self, text: &str) -> &mut Self {
        self.bytes(text.as_bytes())
    }

    pub fn int(&mut self, value: i64) -> &mut Self {
        self.bytes(&value.to_be_bytes())
    }

    pub fn missing(&mut self) -> &mut Self {
        self.0.put(&u32::MAX.to_be_bytes());
        self
    }
}

/// A hash over a field list.
pub(crate) struct Hasher(Fields<Sha256>);

impl Hasher {
    pub fn new(purpose: &str) -> Self {
        let mut fields = Fields(Sha256::new());
        fields.text(purpose);
        Self(fields)
    }

    pub fn fields(&mut self) -> &mut Fields<Sha256> {
        &mut self.0
    }

    pub fn finish(self) -> Hash {
        Hash::from_digest(self.0.0.finalize().into())
    }
}

/// Hash of a definition: kind, payload and dependencies in key order.
pub fn spec_hash<'a>(
    kind: &str,
    payload: &[u8],
    dependencies: impl IntoIterator<Item = (&'a str, Condition)>,
) -> Hash {
    let mut hasher = Hasher::new("stepwell.spec.1");
    hasher.fields().text(kind).bytes(payload);
    for (key, on) in dependencies {
        hasher.fields().text(key).int(on.code());
    }
    hasher.finish()
}

/// Hash of everything a task reads: its definition and the outcome of each dependency in key
/// order.
pub fn inputs_hash<'a>(
    spec: &Hash,
    dependencies: impl IntoIterator<Item = (&'a str, TaskState, Option<Hash>)>,
) -> Hash {
    let mut hasher = Hasher::new("stepwell.inputs.1");
    hasher.fields().bytes(spec.as_bytes());
    for (key, state, digest) in dependencies {
        hasher.fields().text(key).int(state.code());
        match digest.filter(|_| state == TaskState::Succeeded) {
            Some(digest) => hasher.fields().bytes(digest.as_bytes()),
            None => hasher.fields().missing(),
        };
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(hash: Hash) -> String {
        format!("{:02x}{}", hash.0[0], &hash.to_text()[7..])
    }

    #[test]
    fn test_vectors() {
        let a = spec_hash("render", br#"{"page":1}"#, []);
        assert_eq!(
            hex(a),
            "017d54ddb94e9d0b191a2ecc7e793fde3fc8357a80449c46c69f3f2e52194d983e"
        );
        let b = spec_hash(
            "bind",
            br#"{"format":"pdf"}"#,
            [("page-1/render", Condition::Settled)],
        );
        assert_eq!(
            hex(b),
            "0187afc7f10aa2fe26fcc24c16cd6dcefe5b21f6683cd2b9745706e130f2089e09"
        );
        let digest = Hash::of_bytes(br#"{"ref":"pages/1.png"}"#);
        assert_eq!(
            hex(digest),
            "0101a4693341b47c4e8fdfe45b14fc9374e132fd7066fdfca1f227967883aba276"
        );
        let ok = inputs_hash(&b, [("page-1/render", TaskState::Succeeded, Some(digest))]);
        assert_eq!(
            hex(ok),
            "017e2e560818da3ad6c9fe97a346b402b663eaa685931a9747538528d0e7979479"
        );
        let failed = inputs_hash(&b, [("page-1/render", TaskState::Failed, Some(digest))]);
        assert_eq!(
            hex(failed),
            "014baeaeed7438e91608bbd58a155383630c5c5bfecdaa0252965446c1efa371e4"
        );
    }

    #[test]
    fn text_form_is_reversible() {
        let hash = Hash::of_bytes(b"x");
        assert_eq!(Hash::from_text(&hash.to_text()), Some(hash));
        assert_eq!(Hash::from_text("sha256:00"), None);
        assert_eq!(Hash::from_text(&hash.to_text().to_uppercase()), None);
    }
}
