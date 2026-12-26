//! The configuration file.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use stepwell_core::Name;
use stepwell_host::{Keys, TokenEntry, Tokens};
use stepwell_protocol::webhook::Secret;

/// A text that can be read from an environment variable or a file.
#[derive(Clone, PartialEq, Eq)]
pub struct Text(String);

impl fmt::Debug for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // It may be a secret.
        f.write_str("…")
    }
}

impl std::ops::Deref for Text {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl Text {
    fn resolve(text: &str) -> Result<Self, String> {
        if let Some(name) = text.strip_prefix("env:") {
            return std::env::var(name)
                .map(Self)
                .map_err(|_| format!("the environment variable {name} is not set"));
        }
        if let Some(path) = text.strip_prefix("file:") {
            return std::fs::read_to_string(path)
                .map(|value| Self(value.trim().to_owned()))
                .map_err(|error| format!("cannot read {path}: {error}"));
        }
        Ok(Self(text.to_owned()))
    }
}

impl<'de> Deserialize<'de> for Text {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::resolve(&String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

/// Where graphs and pools are stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Storage {
    /// SQLite files in a directory.
    Sqlite(PathBuf),
    /// A PostgreSQL database.
    Postgres(Text),
    /// A MySQL database.
    Mysql(Text),
}

impl fmt::Display for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(path) => write!(f, "SQLite in {}", path.display()),
            Self::Postgres(_) => f.write_str("PostgreSQL"),
            Self::Mysql(_) => f.write_str("MySQL"),
        }
    }
}

impl<'de> Deserialize<'de> for Storage {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = Text::deserialize(deserializer)?;
        if let Some(path) = text.strip_prefix("sqlite:").filter(|path| !path.is_empty()) {
            return Ok(Self::Sqlite(path.into()));
        }
        match text.split_once("://").map(|(scheme, _)| scheme) {
            Some("postgres" | "postgresql") => Ok(Self::Postgres(text)),
            Some("mysql") => Ok(Self::Mysql(text)),
            _ => Err(D::Error::custom(
                "expected sqlite:<directory>, postgres://… or mysql://…",
            )),
        }
    }
}

/// How connections to a shared database are secured.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tls {
    /// Encrypted, and the certificate is verified.
    #[default]
    Verify,
    /// Not encrypted.
    Off,
}

/// Settings of a shared database.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Database {
    /// Connections of this instance.
    pub connections: u32,
    /// Encryption.
    pub tls: Tls,
    /// Certificates in PEM format that are trusted in addition to those of the system.
    pub ca_file: Option<PathBuf>,
}

impl Default for Database {
    fn default() -> Self {
        Self {
            connections: 16,
            tls: Tls::Verify,
            ca_file: None,
        }
    }
}

/// Limits that protect the server.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Limits {
    /// Requests that are processed at the same time.
    pub requests: usize,
    /// Requests that wait for attempts or events.
    pub waiting_requests: usize,
    /// SQLite databases that stay open at the same time.
    pub open_databases: usize,
    /// Time for running requests to finish after a stop signal.
    pub shutdown_seconds: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            requests: 1_024,
            waiting_requests: 10_000,
            open_databases: 2_048,
            shutdown_seconds: 30,
        }
    }
}

/// The least important messages that are written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[allow(missing_docs, reason = "the usual names of log levels")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

/// The form of log messages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// One JSON object for each line.
    #[default]
    Json,
    /// For people.
    Text,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinkFile {
    url: Text,
    #[serde(default)]
    secrets: Vec<Text>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    storage: Storage,
    #[serde(default = "listen")]
    listen: SocketAddr,
    #[serde(default = "admin_listen")]
    admin_listen: SocketAddr,
    #[serde(default)]
    log: LogLevel,
    #[serde(default)]
    log_format: LogFormat,
    #[serde(default)]
    database: Database,
    #[serde(default)]
    limits: Limits,
    #[serde(default)]
    tokens: Vec<TokenEntry>,
    #[serde(default)]
    sinks: BTreeMap<String, BTreeMap<String, SinkFile>>,
    keys: BTreeMap<String, KeyValue>,
}

/// `current` is a number, and the keys are texts.
enum KeyValue {
    Current(u32),
    Key(Text),
}

impl<'de> Deserialize<'de> for KeyValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl serde::de::Visitor<'_> for Visitor {
            type Value = KeyValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the number of a key, or a key")
            }

            fn visit_i64<E: serde::de::Error>(self, number: i64) -> Result<KeyValue, E> {
                u32::try_from(number)
                    .map(KeyValue::Current)
                    .map_err(E::custom)
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<KeyValue, E> {
                Text::resolve(text).map(KeyValue::Key).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

fn listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 7400))
}

fn admin_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 7401))
}

/// A destination of pushed events.
#[derive(Clone, Debug)]
pub struct Sink {
    /// The address.
    pub url: reqwest::Url,
    /// Keys that sign the requests.
    pub secrets: Vec<Secret>,
}

/// Settings that can change while the server runs.
#[derive(Debug)]
pub struct Access {
    /// API tokens.
    pub tokens: Tokens,
    /// Keys that sign run tokens.
    pub keys: Keys,
    /// Destinations by namespace and name.
    pub sinks: BTreeMap<(Name, Name), Sink>,
}

/// The checked configuration.
#[derive(Debug)]
pub struct Config {
    /// Where graphs and pools are stored.
    pub storage: Storage,
    /// Address of the public protocol.
    pub listen: SocketAddr,
    /// Address of health checks and metrics.
    pub admin_listen: SocketAddr,
    /// Log level.
    pub log: LogLevel,
    /// Log format.
    pub log_format: LogFormat,
    /// Settings of a shared database.
    pub database: Database,
    /// Limits.
    pub limits: Limits,
    /// Settings that can change while the server runs.
    pub access: Access,
}

impl Config {
    /// Reads and checks a file.
    ///
    /// # Errors
    ///
    /// Returns a text that says what is wrong.
    pub fn read(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
        Self::parse(&text).map_err(|error| format!("{}: {error}", path.display()))
    }

    /// Checks the text of a configuration.
    ///
    /// # Errors
    ///
    /// Returns a text that says what is wrong.
    pub fn parse(text: &str) -> Result<Self, String> {
        let file: File = toml::from_str(text).map_err(|error| {
            // The complete error shows the line, which can contain a secret.
            let before = error.span().and_then(|span| text.get(..span.start));
            let line = before.map_or(1, |before| before.matches('\n').count() + 1);
            format!("line {line}: {}", error.message())
        })?;
        if file.database.connections == 0 {
            return Err("database.connections has to be at least 1".into());
        }
        if file.limits.requests == 0 {
            return Err("limits.requests has to be at least 1".into());
        }
        if file.limits.open_databases == 0 {
            return Err("limits.open_databases has to be at least 1".into());
        }
        let access = Access {
            tokens: Tokens::new(&file.tokens)?,
            keys: keys(&file.keys)?,
            sinks: sinks(file.sinks)?,
        };
        Ok(Self {
            storage: file.storage,
            listen: file.listen,
            admin_listen: file.admin_listen,
            log: file.log,
            log_format: file.log_format,
            database: file.database,
            limits: file.limits,
            access,
        })
    }

    /// Time for running requests to finish after a stop signal.
    pub fn shutdown_time(&self) -> Duration {
        Duration::from_secs(self.limits.shutdown_seconds)
    }
}

fn keys(entries: &BTreeMap<String, KeyValue>) -> Result<Keys, String> {
    let current = match entries.get("current") {
        Some(KeyValue::Current(number)) => *number,
        _ => return Err("keys.current has to be the number of a key".into()),
    };
    let keys = entries.iter().filter_map(|(number, value)| match value {
        KeyValue::Key(text) => Some((number.as_str(), &**text)),
        KeyValue::Current(_) => None,
    });
    Keys::new(current, keys)
}

fn sinks(
    entries: BTreeMap<String, BTreeMap<String, SinkFile>>,
) -> Result<BTreeMap<(Name, Name), Sink>, String> {
    let mut sinks = BTreeMap::new();
    for (namespace, list) in entries {
        for (name, entry) in list {
            let at = format!("sinks.{namespace}.{name}");
            let check = |text: &str| Name::new(text).map_err(|error| format!("{at}: {error}"));
            let url = reqwest::Url::parse(&entry.url)
                .ok()
                .filter(|url| matches!(url.scheme(), "http" | "https"))
                .ok_or_else(|| format!("{at}.url has to be an http or https address"))?;
            if entry.secrets.is_empty() || entry.secrets.len() > 2 {
                return Err(format!(
                    "{at}.secrets has to contain one or two signing keys"
                ));
            }
            let secrets = entry
                .secrets
                .iter()
                .map(|text| Secret::parse(text))
                .collect();
            let secrets: Result<Vec<Secret>, _> = secrets;
            let secrets = secrets.map_err(|error| format!("{at}.secrets: {error}"))?;
            sinks.insert((check(&namespace)?, check(&name)?), Sink { url, secrets });
        }
    }
    Ok(sinks)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    #[test]
    fn a_minimal_configuration_has_defaults() {
        let text = format!("storage = \"sqlite:data\"\n[keys]\ncurrent = 1\n1 = \"{KEY}\"");
        let config = Config::parse(&text).unwrap();
        assert_eq!(config.storage, Storage::Sqlite("data".into()));
        assert_eq!(config.listen.port(), 7400);
        assert_eq!(
            (config.limits.requests, config.database.connections),
            (1_024, 16)
        );
        assert!(config.access.tokens.is_empty());
    }

    #[test]
    fn mistakes_are_explained() {
        let base = format!("storage = \"sqlite:data\"\n[keys]\ncurrent = 1\n1 = \"{KEY}\"\n");
        for (text, expected) in [
            (
                base.replace("sqlite:data", "oracle://x"),
                "expected sqlite:<directory>",
            ),
            (base.replace("current = 1", "current = 2"), "current key 2"),
            (base.replace(KEY, "short"), "key 1 has to be 32 bytes"),
            (
                base.replace(KEY, "env:STEPWELL_TEST_MISSING"),
                "STEPWELL_TEST_MISSING is not set",
            ),
            (base.replace(KEY, "file:/missing"), "cannot read /missing"),
            (format!("colour = 1\n{base}"), "unknown field `colour`"),
            (format!("{base}[limits]\nrequests = 0"), "limits.requests"),
            (
                format!("{base}[limits]\nopen_databases = 0"),
                "limits.open_databases",
            ),
            (
                format!("{base}[sinks.a.b]\nurl = \"ftp://x\"\nsecrets = [\"whsec_a\"]"),
                "sinks.a.b.url",
            ),
            (
                format!("{base}[sinks.a.b]\nurl = \"http://x\""),
                "sinks.a.b.secrets",
            ),
        ] {
            let error = Config::parse(&text).unwrap_err();
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains(KEY) && !error.contains("oracle"), "{error}");
        }
    }

    #[test]
    fn debug_output_contains_no_secrets() {
        let text =
            format!("storage = \"postgres://u:secret@h/d\"\n[keys]\ncurrent = 1\n1 = \"{KEY}\"");
        let shown = format!("{:?}", Config::parse(&text).unwrap());
        assert!(
            !shown.contains("secret@") && !shown.contains(KEY),
            "{shown}"
        );
    }
}
