//! Reading the configuration from variables and secrets.

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use stepwell_core::Name;
use stepwell_host::{Keys, TokenEntry, Tokens};
use stepwell_protocol::webhook::Secret;
use worker::Env;
use worker::wasm_bindgen::{JsCast, JsValue};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinkEntry {
    service: Option<String>,
    path: Option<String>,
    url: Option<String>,
    secret_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyEntry {
    current: u32,
    keys: BTreeMap<String, String>,
}

/// Where the events of a sink go.
#[derive(Debug)]
pub enum Destination {
    /// A service binding and a path.
    Service(String, String),
    /// An address on the internet.
    Url(String),
}

/// A destination of pushed events.
#[derive(Debug)]
pub struct Sink {
    pub destination: Destination,
    pub secrets: Vec<Secret>,
}

/// The checked configuration.
pub struct Config {
    pub tokens: Tokens,
    pub keys: Keys,
    /// Queue bindings by namespace and route.
    pub routes: BTreeMap<(Name, Name), String>,
    /// Destinations by namespace and name.
    pub sinks: BTreeMap<(Name, Name), Sink>,
    pub location: Option<String>,
}

type Named<T> = Vec<((Name, Name), T)>;
type Nested<T> = BTreeMap<String, BTreeMap<String, T>>;

/// Reads a variable or secret, which contains JSON. Plain variables can also be objects.
fn read<T: DeserializeOwned>(env: &Env, name: &str) -> Result<Option<T>, String> {
    let value = js_sys::Reflect::get(env.unchecked_ref::<JsValue>(), &name.into())
        .unwrap_or(JsValue::UNDEFINED);
    if value.is_undefined() {
        return Ok(None);
    }
    let text = value.as_string().unwrap_or_else(|| {
        js_sys::JSON::stringify(&value).map_or_else(|_| String::new(), String::from)
    });
    serde_json::from_str(&text).map(Some).map_err(|error| {
        // The complete error can show parts of a secret.
        format!(
            "{name} does not have the expected form (line {}, column {})",
            error.line(),
            error.column()
        )
    })
}

/// Reads a setting and its continuations.
fn read_all<T: DeserializeOwned>(env: &Env, name: &str) -> Result<Vec<T>, String> {
    let mut parts = Vec::from_iter(read(env, name)?);
    for number in 2..=9 {
        parts.extend(read(env, &format!("{name}_{number}"))?);
    }
    Ok(parts)
}

fn flatten<T>(name: &str, parts: Vec<Nested<T>>) -> Result<Named<T>, String> {
    let mut list = Vec::new();
    for (namespace, entries) in parts.into_iter().flatten() {
        for (key, value) in entries {
            let check = |text: &str| {
                Name::new(text).map_err(|error| format!("{name}: {namespace}.{key}: {error}"))
            };
            list.push(((check(&namespace)?, check(&key)?), value));
        }
    }
    Ok(list)
}

fn sink(env: &Env, at: &str, entry: SinkEntry) -> Result<Sink, String> {
    let secrets = match &entry.secret_name {
        Some(name) => {
            let text = env
                .secret(name)
                .map_err(|_| format!("{at}: the secret {name} is missing"))?;
            let text = text.to_string();
            let secrets: Result<Vec<Secret>, _> =
                text.split_ascii_whitespace().map(Secret::parse).collect();
            secrets.map_err(|error| format!("{at}: the secret {name}: {error}"))?
        }
        None => Vec::new(),
    };
    let destination = match (entry.service, entry.path, entry.url) {
        (Some(service), Some(path), None) if path.starts_with('/') => {
            env.service(&service)
                .map_err(|_| format!("{at}: the service binding {service} is missing"))?;
            Destination::Service(service, path)
        }
        (None, None, Some(url)) if url.starts_with("https://") && !secrets.is_empty() => {
            Destination::Url(url)
        }
        _ => {
            return Err(format!(
                "{at} needs `service` and `path`, or an https `url` and `secret_name`"
            ));
        }
    };
    Ok(Sink {
        destination,
        secrets,
    })
}

impl Config {
    fn read(env: &Env) -> Result<Self, String> {
        let tokens: Vec<Vec<TokenEntry>> = read_all(env, "STEPWELL_TOKENS")?;
        let keys: Vec<KeyEntry> = read_all(env, "STEPWELL_KEYS")?;
        let current = keys.first().ok_or("STEPWELL_KEYS is missing")?.current;
        let keys = keys.iter().flat_map(|part| &part.keys);
        let texts = keys.map(|(number, text)| (number.as_str(), text.as_str()));
        let routes: Vec<_> = flatten("STEPWELL_ROUTES", read_all(env, "STEPWELL_ROUTES")?)?;
        for ((namespace, route), binding) in &routes {
            let binding: &String = binding;
            env.queue(binding).map_err(|_| {
                format!(
                    "STEPWELL_ROUTES: {namespace}.{route}: the queue binding {binding} is missing"
                )
            })?;
        }
        let mut sinks = BTreeMap::new();
        for ((namespace, name), entry) in
            flatten("STEPWELL_SINKS", read_all(env, "STEPWELL_SINKS")?)?
        {
            let at = format!("STEPWELL_SINKS: {namespace}.{name}");
            sinks.insert((namespace, name), sink(env, &at, entry)?);
        }
        Ok(Self {
            tokens: Tokens::new(&tokens.concat())?,
            keys: Keys::new(current, texts)?,
            routes: routes.into_iter().collect(),
            sinks,
            location: env
                .var("STEPWELL_LOCATION")
                .ok()
                .map(|location| location.to_string()),
        })
    }

    /// The configuration of this Worker. It does not change while the isolate lives.
    pub fn get(env: &Env) -> Result<Rc<Self>, String> {
        thread_local! {
            static CONFIG: OnceCell<Rc<Config>> = const { OnceCell::new() };
        }
        CONFIG.with(|cell| {
            if let Some(config) = cell.get() {
                return Ok(config.clone());
            }
            let config = Rc::new(Self::read(env)?);
            Ok(cell.get_or_init(|| config).clone())
        })
    }
}
