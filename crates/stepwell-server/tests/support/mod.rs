//! Starts servers and receives their events.

#![allow(dead_code, reason = "not every test uses everything")]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use stepwell::{Client, Event, Secret, SinkRequest, verify};

const SECRET: &str = "whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

/// A new directory below the build directory.
fn directory() -> PathBuf {
    static NUMBER: AtomicU32 = AtomicU32::new(0);
    let name = format!(
        "{}-{}",
        std::process::id(),
        NUMBER.fetch_add(1, Ordering::Relaxed)
    );
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    path
}

/// Creates an empty database on a server and returns its address.
async fn create_database(server: &str) -> String {
    static NUMBER: AtomicU32 = AtomicU32::new(0);
    let elapsed = std::time::UNIX_EPOCH.elapsed().unwrap().as_micros();
    // Tests run at the same time, so the time alone is not unique.
    let number = NUMBER.fetch_add(1, Ordering::Relaxed);
    let name = format!("stepwell_{elapsed}_{}_{number}", std::process::id());
    if server.starts_with("mysql") {
        use mysql_async::prelude::Queryable;
        let mut connection = mysql_async::Conn::from_url(server).await.unwrap();
        connection
            .query_drop(format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
    } else {
        let url = format!("{server}/postgres");
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
    }
    format!("{server}/{name}")
}

/// Closes all connections to a database from the side of the database server.
pub async fn cut_connections(database: &str) {
    if database.starts_with("mysql") {
        use mysql_async::prelude::Queryable;
        let mut connection = mysql_async::Conn::from_url(database).await.unwrap();
        let sql = "SELECT id FROM performance_schema.processlist \
                   WHERE db = DATABASE() AND id <> CONNECTION_ID()";
        let ids: Vec<u64> = connection.query(sql).await.unwrap();
        for id in ids {
            // The connection may be closed already.
            let _ = connection.query_drop(format!("KILL {id}")).await;
        }
    } else {
        let (client, connection) = tokio_postgres::connect(database, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        let sql = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                   WHERE datname = current_database() AND pid <> pg_backend_pid()";
        client.query(sql, &[]).await.unwrap();
    }
}

fn sink(name: &str, url: &str) -> String {
    format!("\n[sinks.app.{name}]\nurl = \"{url}\"\nsecrets = [\"{SECRET}\"]\n")
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A running server.
pub struct Server {
    directory: PathBuf,
    process: Child,
    pub address: String,
    admin_address: String,
    tokens: Vec<String>,
}

impl Server {
    /// Creates a configuration with the command `init`, adds sinks, and starts the server.
    pub async fn start(sinks: &[(&str, &str)]) -> Self {
        let directory = directory();
        let (port, admin_port) = (free_port(), free_port());
        let output = Command::new(env!("CARGO_BIN_EXE_stepwell-server"))
            .args(["init", "--listen", &format!("127.0.0.1:{port}")])
            .args(["--admin-listen", &format!("127.0.0.1:{admin_port}")])
            .current_dir(&directory)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let tokens = std::fs::read_to_string(directory.join("stepwell.env")).unwrap();
        let tokens: Vec<String> = tokens
            .lines()
            .filter_map(|line| Some(line.split_once('=')?.1.to_owned()))
            .collect();
        assert_eq!(tokens.len(), 3);
        let path = directory.join("stepwell.toml");
        let mut config = std::fs::read_to_string(&path).unwrap();
        if let Ok(storage) = std::env::var("STEPWELL_TEST_STORAGE") {
            config = config.replace("sqlite:data", &create_database(&storage).await);
            config += "\n[database]\ntls = \"off\"\n";
        }
        for (name, url) in sinks {
            config += &sink(name, url);
        }
        std::fs::write(&path, config).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_stepwell-server"))
            .arg("migrate")
            .current_dir(&directory)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let server = Self {
            process: run(&directory),
            directory,
            address: format!("http://127.0.0.1:{port}"),
            admin_address: format!("http://127.0.0.1:{admin_port}"),
            tokens,
        };
        server.wait_until_ready().await;
        server
    }

    async fn wait_until_ready(&self) {
        for _ in 0..500 {
            if self
                .try_admin_get("/readyz")
                .await
                .is_some_and(|(status, _)| status == 200)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the server did not start:\n{}", self.log());
    }

    /// Everything that the server has logged.
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.directory.join("log")).unwrap_or_default()
    }

    async fn try_admin_get(&self, path: &str) -> Option<(u16, String)> {
        let answer = reqwest::get(format!("{}{path}", self.admin_address))
            .await
            .ok()?;
        Some((answer.status().as_u16(), answer.text().await.ok()?))
    }

    /// Reads a page of the admin address.
    pub async fn admin_get(&self, path: &str) -> (u16, String) {
        self.try_admin_get(path).await.unwrap()
    }

    fn with_token(&self, index: usize) -> Client {
        Client::new(&self.address, &self.tokens[index]).unwrap()
    }

    /// A client that submits graphs.
    pub fn client(&self) -> Client {
        self.with_token(0)
    }

    /// A client for executors.
    pub fn executor(&self) -> Client {
        self.with_token(1)
    }

    /// A client that configures pools.
    pub fn admin(&self) -> Client {
        self.with_token(2)
    }

    /// Whether the server uses a shared database.
    #[allow(clippy::unused_self, reason = "all servers of a test run are the same")]
    pub fn is_shared(&self) -> bool {
        std::env::var("STEPWELL_TEST_STORAGE").is_ok()
    }

    /// Address of the shared database.
    pub fn database(&self) -> Option<String> {
        let config = std::fs::read_to_string(self.directory.join("stepwell.toml")).unwrap();
        let line = config
            .lines()
            .find_map(|line| line.strip_prefix("storage = \""));
        let address = line.unwrap().trim_end_matches('"').to_owned();
        self.is_shared().then_some(address)
    }

    /// Starts a second server with the same database.
    pub async fn start_another(&self) -> Self {
        let directory = directory();
        let (port, admin_port) = (free_port(), free_port());
        let config = std::fs::read_to_string(self.directory.join("stepwell.toml")).unwrap();
        let port_of = |address: &str| address.rsplit_once(':').unwrap().1.to_owned();
        let config = config
            .replace(&port_of(&self.address), &port.to_string())
            .replace(&port_of(&self.admin_address), &admin_port.to_string());
        std::fs::write(directory.join("stepwell.toml"), config).unwrap();
        let server = Self {
            process: run(&directory),
            directory,
            address: format!("http://127.0.0.1:{port}"),
            admin_address: format!("http://127.0.0.1:{admin_port}"),
            tokens: self.tokens.clone(),
        };
        server.wait_until_ready().await;
        server
    }

    /// Runs a command of the server and returns everything that it prints.
    pub fn command(&self, arguments: &[&str]) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_stepwell-server"))
            .args(arguments)
            .current_dir(&self.directory)
            .output()
            .unwrap();
        String::from_utf8([output.stdout, output.stderr].concat()).unwrap()
    }

    /// Copies the data directory.
    pub fn copy_data(&self, name: &str) -> PathBuf {
        let target = self.directory.join(name);
        copy(&self.directory.join("data"), &target);
        target
    }

    /// Replaces the data directory.
    pub fn restore_data(&self, source: &Path) {
        std::fs::remove_dir_all(self.directory.join("data")).unwrap();
        copy(source, &self.directory.join("data"));
    }

    /// Appends text to the configuration.
    pub fn append_config(&self, text: &str) {
        let path = self.directory.join("stepwell.toml");
        let config = std::fs::read_to_string(&path).unwrap() + text;
        std::fs::write(path, config).unwrap();
    }

    /// Adds a sink to the configuration.
    pub fn add_sink(&self, name: &str, url: &str) {
        self.append_config(&sink(name, url));
    }

    /// Asks the server to read its configuration again.
    pub fn reload(&self) {
        let id = self.process.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-HUP", &id])
                .status()
                .unwrap()
                .success()
        );
    }

    /// Kills the process without a warning.
    pub fn kill(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }

    /// Starts the server again.
    pub async fn restart(&mut self) {
        self.process = run(&self.directory);
        self.wait_until_ready().await;
    }

    /// Starts the server with another address of the database, where nobody answers at first.
    pub async fn restart_before_its_database(&mut self) {
        let path = self.directory.join("stepwell.toml");
        let config = std::fs::read_to_string(&path).unwrap();
        let url = self.database().unwrap();
        let host = url.rsplit_once('@').unwrap().1;
        let database = host.split_once('/').unwrap().0.to_owned();
        let late = format!("127.0.0.1:{}", free_port());
        std::fs::write(&path, config.replace(&database, &late)).unwrap();
        self.process = run(&self.directory);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(self.process.try_wait().unwrap().is_none(), "{}", self.log());
        let listener = tokio::net::TcpListener::bind(&late).await.unwrap();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut server = tokio::net::TcpStream::connect(&database).await.unwrap();
                tokio::spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                });
            }
        });
        self.wait_until_ready().await;
    }

    /// Kills the process without a warning and starts it again.
    pub async fn kill_and_restart(&mut self) {
        self.kill();
        self.restart().await;
    }

    /// Asks the server to stop. Returns how many seconds it took.
    pub async fn stop(&mut self) -> f64 {
        let started = Instant::now();
        let id = self.process.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &id])
                .status()
                .unwrap()
                .success()
        );
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                assert!(status.success(), "{status}\n{}", self.log());
                return started.elapsed().as_secs_f64();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Number of databases in a part of the data directory.
    pub fn data_files(&self, part: &str) -> usize {
        let Ok(folders) = std::fs::read_dir(self.directory.join("data").join(part)) else {
            return 0;
        };
        folders
            .flat_map(|folder| std::fs::read_dir(folder.unwrap().path()).unwrap())
            .filter(|file| {
                file.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|e| e == "db")
            })
            .count()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        if std::thread::panicking() {
            eprintln!("log of the server:\n{}", self.log());
        }
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn run(directory: &Path) -> Child {
    let log = std::fs::File::options()
        .create(true)
        .append(true)
        .open(directory.join("log"))
        .unwrap();
    Command::new(env!("CARGO_BIN_EXE_stepwell-server"))
        .arg("serve")
        .current_dir(directory)
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap()
}

#[derive(Default)]
struct Received {
    events: Mutex<Vec<Event>>,
    failures: AtomicU32,
}

/// An application that receives events.
pub struct Sink {
    pub url: String,
    received: Arc<Received>,
}

async fn receive(State(sink): State<Arc<Received>>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let request = SinkRequest::new(|name| headers.get(name)?.to_str().ok(), &body);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let now = i64::try_from(now.as_secs()).unwrap();
    let Ok(batch) = verify(&[Secret::parse(SECRET).unwrap()], &request, now) else {
        return StatusCode::BAD_REQUEST;
    };
    let fail = |left: u32| left.checked_sub(1);
    if sink
        .failures
        .try_update(Ordering::Relaxed, Ordering::Relaxed, fail)
        .is_ok()
    {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    sink.events.lock().unwrap().extend(batch.events);
    StatusCode::NO_CONTENT
}

impl Sink {
    pub async fn start() -> Self {
        let received = Arc::new(Received::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/events", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/events", post(receive))
            .with_state(received.clone());
        tokio::spawn(axum::serve(listener, router).into_future());
        Self { url, received }
    }

    /// Refuses the next requests.
    pub fn fail(&self, requests: u32) {
        self.received.failures.store(requests, Ordering::Relaxed);
    }

    /// Waits until at least this many different events have arrived.
    pub async fn wait_for_distinct(&self, count: usize) -> Vec<Event> {
        for _ in 0..7_500 {
            let events = self.received.events.lock().unwrap().clone();
            let numbers: std::collections::HashSet<i64> =
                events.iter().map(|event| event.seq).collect();
            if numbers.len() >= count {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("not all of {count} events have arrived");
    }

    /// Waits until at least this many events have arrived. If several servers share a database,
    /// a batch that was on its way when one of them was killed is sent again after one minute.
    pub async fn wait_for(&self, count: usize) -> Vec<Event> {
        for _ in 0..7_500 {
            let events = self.received.events.lock().unwrap().clone();
            if events.len() >= count {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let found = self.received.events.lock().unwrap().len();
        panic!("only {found} of {count} events have arrived");
    }
}
