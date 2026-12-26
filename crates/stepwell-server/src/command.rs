//! The command line.

use std::io::{IsTerminal, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use stepwell_core::Name;
use stepwell_host::{Scope, TokenEntry, new_key, new_token};
use stepwell_protocol::webhook::Secret;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

use stepwell_shared::{Options, Shared};

use crate::config::{Config, LogFormat, LogLevel, Storage as StorageConfig, Tls};
use crate::engine::Engine;
use crate::http;
use crate::listener::{Connection, Listener};
use crate::storage::sqlite::Files;
use crate::storage::{Storage, StorageError};

/// Time that load balancers have to notice that the server stops.
const DRAIN: Duration = Duration::from_secs(5);
/// Time that a database has to answer when the server starts.
const PATIENCE: Duration = Duration::from_secs(30);

#[derive(Parser)]
#[command(name = "stepwell-server", version, about, max_term_width = 100)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct ConfigArgument {
    /// The configuration file.
    #[arg(long, default_value = "stepwell.toml", value_name = "FILE")]
    config: PathBuf,
}

#[derive(Subcommand)]
enum Command {
    /// Write a configuration for a first try, with SQLite and new credentials.
    Init {
        #[command(flatten)]
        file: ConfigArgument,
        /// Namespace of the new tokens.
        #[arg(long, default_value = "app")]
        namespace: String,
        /// Address for applications and executors. In a container, use 0.0.0.0:7400.
        #[arg(long, default_value = "127.0.0.1:7400")]
        listen: SocketAddr,
        /// Address for health checks and metrics, which need no token.
        #[arg(long, default_value = "127.0.0.1:7401")]
        admin_listen: SocketAddr,
    },
    /// Run the server.
    Serve(ConfigArgument),
    /// Create or upgrade the schema of a shared database.
    Migrate(ConfigArgument),
    /// Check the configuration and the storage, then exit.
    Check(ConfigArgument),
    /// Create an API token and print its configuration entry.
    Token {
        /// The namespace that the token gives access to.
        #[arg(long)]
        namespace: String,
        /// What the token allows.
        #[arg(long)]
        scope: ScopeArgument,
        /// Name of the token in logs. By default, it is made of the namespace and the scope.
        #[arg(long)]
        name: Option<String>,
    },
    /// Create a signing key for run tokens, or for a sink.
    Key {
        /// Create a key that signs the events for a sink.
        #[arg(long)]
        sink: bool,
    },
    /// Prepare the data after a backup was restored. The server must not run.
    Recover(ConfigArgument),
}

#[derive(Clone, Copy, ValueEnum)]
enum ScopeArgument {
    /// Submit and read graphs.
    Client,
    /// Work on attempts.
    Executor,
    /// Configure pools.
    Admin,
}

impl From<ScopeArgument> for Scope {
    fn from(scope: ScopeArgument) -> Self {
        match scope {
            ScopeArgument::Client => Self::Client,
            ScopeArgument::Executor => Self::Executor,
            ScopeArgument::Admin => Self::Admin,
        }
    }
}

/// A failed command: the exit code and a message for people.
struct Failure(u8, String);

impl From<StorageError> for Failure {
    fn from(error: StorageError) -> Self {
        Self(1, error.to_string())
    }
}

fn invalid(message: impl Into<String>) -> Failure {
    Failure(2, message.into())
}

fn failed(message: impl Into<String>) -> Failure {
    Failure(1, message.into())
}

/// Runs the command from the command line.
pub fn main() -> ExitCode {
    let result = match Arguments::parse().command {
        Command::Init {
            file,
            namespace,
            listen,
            admin_listen,
        } => init(&file.config, &namespace, [listen, admin_listen]),
        Command::Serve(file) => with_runtime(&file, serve),
        Command::Migrate(file) => with_runtime(&file, migrate),
        Command::Check(file) => with_runtime(&file, check),
        Command::Token {
            namespace,
            scope,
            name,
        } => token(&namespace, scope.into(), name),
        Command::Key { sink } => key(sink),
        Command::Recover(file) => with_runtime(&file, recover),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure(code, message)) => {
            eprintln!("error: {message}");
            ExitCode::from(code)
        }
    }
}

fn random() -> Result<[u8; 32], Failure> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)
        .map_err(|error| failed(format!("the system gives no random numbers: {error}")))?;
    Ok(bytes)
}

fn token(namespace: &str, scope: Scope, name: Option<String>) -> Result<(), Failure> {
    let namespace =
        Name::new(namespace).map_err(|error| invalid(format!("the namespace: {error}")))?;
    let name = name.unwrap_or_else(|| format!("{namespace}-{scope}"));
    let (text, entry) = new_token(&random()?, &name, &namespace, scope);
    let json = serde_json::to_string(&entry).map_err(|error| failed(error.to_string()))?;
    println!("Give this token to the application. It is shown only once:\n\n  {text}\n");
    println!("Add this to stepwell.toml:\n\n{}", toml_entry(&entry));
    println!("Or add this to the list in STEPWELL_TOKENS on Cloudflare:\n\n  {json}");
    Ok(())
}

fn toml_entry(entry: &TokenEntry) -> String {
    let TokenEntry {
        name,
        namespace,
        scope,
        sha256,
    } = entry;
    format!(
        "[[tokens]]\nname = {name:?}\nnamespace = \"{namespace}\"\nscope = \"{scope}\"\nsha256 = \"{sha256}\"\n"
    )
}

fn key(sink: bool) -> Result<(), Failure> {
    let random = random()?;
    println!(
        "{}",
        if sink {
            Secret::text(&random)
        } else {
            new_key(&random)
        }
    );
    Ok(())
}

/// Writes a file that only its owner can read, unless it exists.
fn write_new(path: &Path, text: &str) -> Result<(), Failure> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let result = options
        .open(path)
        .and_then(|mut file| file.write_all(text.as_bytes()));
    result.map_err(|error| {
        failed(match error.kind() {
            std::io::ErrorKind::AlreadyExists => format!("{} exists already", path.display()),
            _ => format!("cannot write {}: {error}", path.display()),
        })
    })
}

fn init(path: &Path, namespace: &str, addresses: [SocketAddr; 2]) -> Result<(), Failure> {
    let namespace =
        Name::new(namespace).map_err(|error| invalid(format!("the namespace: {error}")))?;
    let [listen, admin_listen] = addresses;
    let mut text = format!(
        "# See docs/server.md for all settings.\nstorage = \"sqlite:data\"\n\
         listen = \"{listen}\"\nadmin_listen = \"{admin_listen}\"\nlog_format = \"text\"\n\n\
         # Signs the tokens of attempts. Keep it secret.\n[keys]\ncurrent = 1\n1 = \"{}\"\n",
        new_key(&random()?)
    );
    let mut shown = String::new();
    for scope in [Scope::Client, Scope::Executor, Scope::Admin] {
        let name = format!("{namespace}-{scope}");
        let (token, entry) = new_token(&random()?, &name, &namespace, scope);
        text.push('\n');
        text.push_str(&toml_entry(&entry));
        let variable = format!("STEPWELL_{}_TOKEN", scope.to_string().to_uppercase());
        shown.push_str(&["export ", &variable, "=", &token, "\n"].concat());
    }
    let tokens = path.with_extension("env");
    if tokens.exists() {
        return Err(failed(format!("{} exists already", tokens.display())));
    }
    write_new(path, &text)?;
    write_new(&tokens, &shown)?;
    println!("Wrote {} with all settings.", path.display());
    println!(
        "Wrote {} with the tokens for your application. The engine knows only their hashes.",
        tokens.display()
    );
    let option = if path == Path::new("stepwell.toml") {
        String::new()
    } else {
        format!(" --config {}", path.display())
    };
    println!("\nStart the engine:           stepwell-server serve{option}");
    let folder = if tokens.is_absolute() { "" } else { "./" };
    println!("Use the tokens in a shell: . {folder}{}", tokens.display());
    Ok(())
}

/// Reads the configuration and runs a command that needs it.
fn with_runtime<F>(
    file: &ConfigArgument,
    command: impl FnOnce(PathBuf, Config) -> F,
) -> Result<(), Failure>
where
    F: Future<Output = Result<(), Failure>>,
{
    let config = Config::read(&file.config).map_err(invalid)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| failed(format!("cannot start threads: {error}")))?;
    let result = runtime.block_on(command(file.config.clone(), config));
    // Do not wait for a request that never ends.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

fn start_log(
    level: LogLevel,
    format: LogFormat,
) -> tracing_subscriber::reload::Handle<
    tracing_subscriber::EnvFilter,
    impl tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
> {
    use tracing_subscriber::prelude::*;
    let (filter, handle) = tracing_subscriber::reload::Layer::new(filter(level));
    let layer = tracing_subscriber::fmt::layer()
        .with_target(false)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    let registry = tracing_subscriber::registry().with(filter);
    match format {
        LogFormat::Json => registry.with(layer.json().flatten_event(true)).init(),
        LogFormat::Text => registry.with(layer).init(),
    }
    handle
}

/// Messages of libraries are only interesting if something is wrong.
fn filter(level: LogLevel) -> tracing_subscriber::EnvFilter {
    let level = match level {
        LogLevel::Error => "error",
        LogLevel::Warn => "warn",
        LogLevel::Info => "info",
        LogLevel::Debug => "debug",
        LogLevel::Trace => "trace",
    };
    tracing_subscriber::EnvFilter::new(format!("warn,stepwell_server={level}"))
}

/// The options of a shared database, or nothing for SQLite.
fn shared_options(config: &Config) -> Option<Options> {
    let (StorageConfig::Postgres(url) | StorageConfig::Mysql(url)) = &config.storage else {
        return None;
    };
    Some(Options {
        url: (**url).to_owned(),
        connections: config.database.connections,
        tls: config.database.tls == Tls::Verify,
        ca_file: config.database.ca_file.clone(),
    })
}

/// Raises the limit of the system for open files, because every open database has two and every
/// connection has one. Returns how many databases may stay open: at most a quarter of the limit, so
/// that half of the files are left for connections.
fn open_databases(wanted: usize) -> usize {
    let files = rlimit::increase_nofile_limit(65_536).unwrap_or(256);
    let most = usize::try_from(files / 4).unwrap_or(usize::MAX).max(1);
    if wanted > most {
        tracing::warn!(
            wanted,
            used = most,
            "limits.open_databases is too high for the number of files that the system allows"
        );
    }
    wanted.min(most)
}

async fn open(config: &Config) -> Result<Storage, StorageError> {
    if let Some(options) = shared_options(config) {
        let shared = Shared::new(&options)?;
        shared.check().await?;
        return Ok(Storage::Shared(Arc::new(shared)));
    }
    let StorageConfig::Sqlite(directory) = &config.storage else {
        return Err(StorageError::Failed("unknown storage".into()));
    };
    let databases = open_databases(config.limits.open_databases);
    Ok(Storage::Sqlite(Files::open(directory, databases)?))
}

/// Opens the storage. A database that starts at the same time as the server may need a moment.
async fn open_patiently(config: &Config) -> Result<Storage, StorageError> {
    let started = tokio::time::Instant::now();
    loop {
        match open(config).await {
            Err(StorageError::Busy) if started.elapsed() < PATIENCE => {
                tracing::info!("trying again in a second");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            result => return result,
        }
    }
}

async fn listen(address: SocketAddr) -> Result<TcpListener, Failure> {
    let listener = TcpListener::bind(address).await;
    listener.map_err(|error| failed(format!("cannot listen on {address}: {error}")))
}

async fn serve(path: PathBuf, config: Config) -> Result<(), Failure> {
    let log = start_log(config.log, config.log_format);
    let storage = open_patiently(&config).await?;
    let (time, storage_name) = (config.shutdown_time(), config.storage.to_string());
    let engine = Engine::new(storage, config.access, &config.limits).map_err(failed)?;
    let public = listen(config.listen).await?;
    let admin = listen(config.admin_listen).await?;
    let admin = axum::serve(admin, http::admin(engine.clone()).into_make_service());
    tokio::spawn(admin.into_future());
    engine.start().await?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        listen = %config.listen,
        admin_listen = %config.admin_listen,
        storage = storage_name,
        "ready"
    );
    let reload = {
        let engine = engine.clone();
        move || match Config::read(&path) {
            Ok(config) => {
                engine.set_access(config.access);
                let _ = log.reload(filter(config.log));
                tracing::info!("the configuration was read again");
            }
            Err(error) => tracing::error!(error, "the old configuration stays in use"),
        }
    };
    let stopping = engine.clone();
    let server = axum::serve(
        Listener(public),
        http::public(engine.clone()).into_make_service_with_connect_info::<Connection>(),
    )
    .with_graceful_shutdown(async move { stopping.stopped().await });
    let server = tokio::spawn(server.into_future());
    let drain = wait_for_stop(reload).await?;
    tracing::info!("stopping");
    engine.set_ready(false);
    tokio::select! {
        () = tokio::time::sleep(drain) => {}
        // A second signal stops at once, which is as safe as a crash.
        _ = stop_signal() => return Ok(()),
    }
    tokio::select! {
        () = finish(&engine, server, time) => {}
        _ = stop_signal() => {}
    }
    tracing::info!("stopped");
    Ok(())
}

async fn finish(
    engine: &Arc<Engine>,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    time: Duration,
) {
    engine.shut_down(time).await;
    let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

/// Resolves at a stop signal. Returns how long the server continues to accept requests.
async fn stop_signal() -> Result<Duration, Failure> {
    let error = |error: std::io::Error| failed(format!("cannot receive signals: {error}"));
    let mut terminate = signal(SignalKind::terminate()).map_err(error)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(error)?;
    tokio::select! {
        _ = terminate.recv() => Ok(DRAIN),
        // Somebody has pressed Ctrl-C, so there is no load balancer that has to notice.
        _ = interrupt.recv() => Ok(Duration::ZERO),
    }
}

/// Resolves at the first stop signal. Reads the configuration again at every `SIGHUP`.
async fn wait_for_stop(reload: impl Fn()) -> Result<Duration, Failure> {
    let hang_up = signal(SignalKind::hangup());
    let mut hang_up =
        hang_up.map_err(|error| failed(format!("cannot receive signals: {error}")))?;
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            result = &mut stop => return result,
            _ = hang_up.recv() => reload(),
        }
    }
}

async fn check(_: PathBuf, config: Config) -> Result<(), Failure> {
    let files = match &config.storage {
        StorageConfig::Sqlite(directory) => {
            let databases = open_databases(config.limits.open_databases);
            Some(Files::open(directory, databases))
        }
        _ => None,
    };
    let storage = match files {
        Some(Err(StorageError::InUse(reason))) => {
            println!("The configuration is valid. The storage was not checked, because {reason}.");
            return Ok(());
        }
        Some(files) => Storage::Sqlite(files?),
        None => open(&config).await?,
    };
    storage.check().await?;
    println!(
        "The configuration is valid, and {} answers.",
        config.storage
    );
    Ok(())
}

async fn migrate(_: PathBuf, config: Config) -> Result<(), Failure> {
    match shared_options(&config) {
        Some(options) => {
            let steps = stepwell_shared::migrate(&options)
                .await
                .map_err(StorageError::from)?;
            println!("The schema is up to date. {steps} steps were necessary.");
        }
        None => println!("SQLite files are migrated when they are opened. There is nothing to do."),
    }
    Ok(())
}

async fn recover(_: PathBuf, config: Config) -> Result<(), Failure> {
    let storage = open(&config).await?;
    let (graphs, pools) = storage.recover().await?;
    println!("Prepared {graphs} graphs and {pools} pools. You can start the engine now.");
    Ok(())
}
