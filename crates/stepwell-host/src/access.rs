//! API tokens and the keys that sign run tokens.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use base64::Engine;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stepwell_core::Name;
use stepwell_core::graph::Dispatch;
use stepwell_core::token::{Subject, TokenKey, parse};
use stepwell_protocol::{AttemptMessage, ErrorCode, VERSION};

use crate::ApiError;

/// What a token allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    /// Submit, amend, cancel, read and delete graphs, and read events.
    Client,
    /// Claim, start, extend and complete attempts.
    Executor,
    /// Configure pools, and list and read graphs.
    Admin,
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Client => "client",
            Self::Executor => "executor",
            Self::Admin => "admin",
        })
    }
}

/// A token in the configuration. It contains only the hash of the token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenEntry {
    /// Name for logs.
    pub name: String,
    /// The namespace.
    pub namespace: String,
    /// What the token allows.
    pub scope: Scope,
    /// SHA-256 of the complete text of the token in hexadecimal digits.
    pub sha256: String,
}

/// A valid token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    /// Name for logs.
    pub name: String,
    /// The namespace.
    pub namespace: Name,
    /// What the token allows.
    pub scope: Scope,
}

/// All API tokens of an engine.
#[derive(Clone, Debug, Default)]
pub struct Tokens(HashMap<[u8; 32], Token>);

fn from_hex(text: &str) -> Option<[u8; 32]> {
    let digits = text.as_bytes();
    let mut out = [0; 32];
    if digits.len() != 64 || !text.is_ascii() {
        return None;
    }
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * index..2 * index + 2], 16).ok()?;
    }
    Some(out)
}

fn to_hex(bytes: &[u8]) -> String {
    use fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(2 * bytes.len()), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

impl Tokens {
    /// Checks the entries of a configuration.
    ///
    /// # Errors
    ///
    /// Returns a text that names the invalid entry.
    pub fn new(entries: &[TokenEntry]) -> Result<Self, String> {
        let mut tokens = HashMap::with_capacity(entries.len());
        for entry in entries {
            let namespace = Name::new(&entry.namespace)
                .map_err(|error| format!("the namespace of token {:?}: {error}", entry.name))?;
            let hash = from_hex(&entry.sha256).ok_or_else(|| {
                format!(
                    "sha256 of token {:?} has to be 64 hexadecimal digits",
                    entry.name
                )
            })?;
            let token = Token {
                name: entry.name.clone(),
                namespace,
                scope: entry.scope,
            };
            if tokens.insert(hash, token).is_some() {
                return Err(format!("token {:?} is listed twice", entry.name));
            }
        }
        Ok(Self(tokens))
    }

    /// Finds the token of an `Authorization` header. The table contains only hashes, so the time
    /// of the search tells nothing about valid tokens.
    ///
    /// # Errors
    ///
    /// Returns `unauthenticated` if the header is missing or the token is unknown.
    pub fn authenticate(&self, authorization: Option<&str>) -> Result<&Token, ApiError> {
        let text = authorization
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.trim())
            .ok_or_else(|| {
                ApiError::new(
                    ErrorCode::Unauthenticated,
                    "the header Authorization: Bearer <token> is missing",
                )
            })?;
        let hash: [u8; 32] = Sha256::digest(text.as_bytes()).into();
        self.0.get(&hash).ok_or_else(|| {
            ApiError::new(
                ErrorCode::Unauthenticated,
                "the API token is not known to this engine",
            )
        })
    }

    /// Whether no token is configured.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Token {
    /// Checks the scope.
    ///
    /// # Errors
    ///
    /// Returns `forbidden` if the token has none of the scopes.
    pub fn require(&self, allowed: &[Scope]) -> Result<(), ApiError> {
        if allowed.is_empty() || allowed.contains(&self.scope) {
            return Ok(());
        }
        let needed: Vec<String> = allowed.iter().map(Scope::to_string).collect();
        Err(ApiError::new(
            ErrorCode::Forbidden,
            format!(
                "this request needs a token with the scope {}, but this one has the scope {}",
                needed.join(" or "),
                self.scope
            ),
        ))
    }
}

/// Creates a token from 32 random bytes. Returns its text and the entry for the configuration.
pub fn new_token(
    random: &[u8; 32],
    name: &str,
    namespace: &Name,
    scope: Scope,
) -> (String, TokenEntry) {
    let text = format!("swt_{}", BASE64_URL_SAFE_NO_PAD.encode(random));
    let entry = TokenEntry {
        name: name.to_owned(),
        namespace: namespace.to_string(),
        scope,
        sha256: to_hex(&Sha256::digest(text.as_bytes())),
    };
    (text, entry)
}

/// The text of a signing key.
pub fn new_key(random: &[u8; 32]) -> String {
    BASE64_STANDARD.encode(random)
}

/// The keys that sign run tokens.
#[derive(Clone, Debug)]
pub struct Keys {
    current: u32,
    keys: BTreeMap<u32, TokenKey>,
}

impl Keys {
    /// Checks the keys of a configuration, which are numbers and Base64 texts.
    ///
    /// # Errors
    ///
    /// Returns a text that names the invalid key.
    pub fn new<'a>(
        current: u32,
        entries: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, String> {
        let mut keys = BTreeMap::new();
        for (number, text) in entries {
            let number: u32 = number
                .parse()
                .ok()
                .filter(|number| *number > 0)
                .ok_or_else(|| format!("the key number {number:?} has to be a positive number"))?;
            let bytes = BASE64_STANDARD.decode(text.trim()).ok();
            let secret: [u8; 32] = bytes
                .and_then(|bytes| bytes.try_into().ok())
                .ok_or_else(|| format!("key {number} has to be 32 bytes in Base64"))?;
            keys.insert(number, TokenKey::new(&secret));
        }
        if keys.contains_key(&current) {
            Ok(Self { current, keys })
        } else {
            Err(format!("the current key {current} is not in the list"))
        }
    }

    /// Number of the key for new attempts.
    pub fn current(&self) -> u32 {
        self.current
    }

    /// Checks a run token and returns the incarnation of its graph.
    ///
    /// # Errors
    ///
    /// Returns `unauthenticated` if the token does not belong to the attempt.
    pub fn verify(&self, subject: &Subject<'_>, token: &str) -> Result<i64, ApiError> {
        parse(token)
            .filter(|parsed| {
                self.keys
                    .get(&parsed.key)
                    .is_some_and(|key| key.verify(subject, parsed))
            })
            .map(|parsed| parsed.incarnation)
            .ok_or_else(|| {
                ApiError::new(
                    ErrorCode::Unauthenticated,
                    "the run token does not belong to this attempt",
                )
            })
    }

    /// The message for executors. Returns nothing if the key was removed from the configuration.
    pub fn message(&self, dispatch: &Dispatch) -> Option<AttemptMessage> {
        let subject = Subject {
            namespace: &dispatch.graph.namespace,
            graph: &dispatch.graph.id,
            task: &dispatch.task,
            attempt: dispatch.attempt,
        };
        let key = self.keys.get(&dispatch.token_key)?;
        Some(AttemptMessage {
            v: VERSION,
            graph: dispatch.graph.id.to_string(),
            task: dispatch.task.to_string(),
            kind: dispatch.kind.to_string(),
            attempt: dispatch.attempt,
            token: key.sign(dispatch.token_key, &subject, dispatch.graph.incarnation),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    #[test]
    fn a_new_token_is_accepted_and_others_are_not() {
        let (text, entry) = new_token(&[7; 32], "app", &name("press"), Scope::Client);
        assert_eq!(text.len(), 47);
        let tokens = Tokens::new(&[entry]).unwrap();
        for header in [format!("Bearer {text}"), format!("bearer  {text} ")] {
            assert_eq!(
                tokens.authenticate(Some(&header)).unwrap().namespace,
                name("press")
            );
        }
        for header in [
            None,
            Some(text.as_str()),
            Some("Bearer swt_x"),
            Some("Basic a"),
            Some(""),
        ] {
            let error = tokens.authenticate(header).unwrap_err();
            assert_eq!(error.code, ErrorCode::Unauthenticated);
            assert!(
                !error.message.contains("swt_"),
                "credentials must not appear in errors"
            );
        }
    }

    #[test]
    fn scopes_are_checked() {
        let token = Token {
            name: "a".into(),
            namespace: name("n"),
            scope: Scope::Client,
        };
        assert!(token.require(&[]).is_ok());
        assert!(token.require(&[Scope::Client, Scope::Admin]).is_ok());
        let error = token.require(&[Scope::Admin]).unwrap_err();
        assert_eq!((error.status(), error.code), (403, ErrorCode::Forbidden));
    }

    #[test]
    fn invalid_entries_are_refused() {
        let (_, entry) = new_token(&[7; 32], "app", &name("press"), Scope::Client);
        assert!(Tokens::new(&[entry.clone(), entry.clone()]).is_err());
        assert!(
            Tokens::new(&[TokenEntry {
                sha256: "ü".repeat(32),
                ..entry.clone()
            }])
            .is_err()
        );
        assert!(
            Tokens::new(&[TokenEntry {
                namespace: "a b".into(),
                ..entry
            }])
            .is_err()
        );
    }

    #[test]
    fn a_key_can_be_replaced_while_attempts_run() {
        let (old, new) = (new_key(&[1; 32]), new_key(&[2; 32]));
        let subject = Subject {
            namespace: "n",
            graph: "g",
            task: "t",
            attempt: 3,
        };
        let dispatch = |token_key| Dispatch {
            graph: stepwell_core::message::GraphRef {
                namespace: name("n"),
                id: name("g"),
                incarnation: 9,
            },
            route: name("r"),
            class: 0,
            task: name("t"),
            kind: name("k"),
            attempt: 3,
            token_key,
        };
        let first = Keys::new(1, [("1", old.as_str())]).unwrap();
        let token = first.message(&dispatch(1)).unwrap().token;
        let both = Keys::new(2, [("1", old.as_str()), ("2", new.as_str())]).unwrap();
        assert_eq!(both.verify(&subject, &token), Ok(9));
        let last = Keys::new(2, [("2", new.as_str())]).unwrap();
        assert!(last.verify(&subject, &token).is_err());
        assert!(last.message(&dispatch(1)).is_none());
        assert!(Keys::new(3, [("2", new.as_str())]).is_err());
        assert!(Keys::new(2, [("2", "c2hvcnQ=")]).is_err());
        assert!(Keys::new(0, [("0", new.as_str())]).is_err());
    }
}
