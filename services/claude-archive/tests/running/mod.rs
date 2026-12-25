//! The real binary as a child process, for the tests of what the running service does.
//!
//! The configuration refuses port 0, so the helper asks the system for two free ports and gives
//! them to the service. Another process or an outgoing connection can take one in between. The
//! service then says that it could not bind, and the helper starts it again on other ports.

#![expect(
    clippy::panic,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use ratatoskr_claude_archive::blob_store::scratch;

/// How long a start may take, the schema included.
const START: Duration = Duration::from_secs(30);
/// How often the ports of a start may be taken by someone else.
const ATTEMPTS: usize = 5;

/// A running service. It ends and its log goes when the value does.
pub(crate) struct Running {
    pub(crate) process: Child,
    pub(crate) operator: SocketAddr,
    pub(crate) receipt: SocketAddr,
    root: PathBuf,
}

impl Running {
    /// Starts the service on this database and waits until it listens. `blobs` is its blob store,
    /// and `more` are the other variables of its environment.
    pub(crate) fn start(blobs: &Path, database: &str, more: &[(&str, &str)]) -> Self {
        for _ in 0..ATTEMPTS {
            let (operator, receipt) = free_addresses();
            let mut running = Self::spawn(blobs, database, more, operator, receipt);
            if running.listens() {
                return running;
            }
        }
        panic!("the ports of the service were taken {ATTEMPTS} times");
    }

    fn spawn(
        blobs: &Path,
        database: &str,
        more: &[(&str, &str)],
        operator: SocketAddr,
        receipt: SocketAddr,
    ) -> Self {
        let root = scratch::temp_root("running");
        let log = std::fs::File::create(root.join("log")).expect("the log file is created");
        let process = Command::new(env!("CARGO_BIN_EXE_ratatoskr-claude-archive"))
            .env_clear()
            .env("RATATOSKR__ADMIN__LISTEN_ADDRESS", operator.to_string())
            .env("RATATOSKR__RECEIPT__LISTEN_ADDRESS", receipt.to_string())
            .env("RATATOSKR__STORAGE__BLOB_ROOT", blobs)
            .env("RATATOSKR__STORAGE__DATABASE_URL", database)
            .envs(more.iter().copied())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("the service starts");
        Self {
            process,
            operator,
            receipt,
            root,
        }
    }

    /// Waits until the service listens. `false` says that one of its ports was taken.
    fn listens(&mut self) -> bool {
        let start = Instant::now();
        loop {
            let ended = self.ended();
            let log = self.log();
            if log.contains("\"listeners bound\"") {
                return true;
            }
            if ended.is_some() && log.contains("Address already in use") {
                return false;
            }
            assert!(
                ended.is_none() && start.elapsed() < START,
                "the service does not listen, exit {ended:?}:\n{log}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// What the service wrote to its log so far. A failed test shows it.
    pub(crate) fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("log")).unwrap_or_default()
    }

    /// Fails the test with the log of the service.
    pub(crate) fn fail(&self, what: &str) -> ! {
        panic!("{what}; the log of the service:\n{}", self.log());
    }

    /// Ends the process at once. A test calls it before it removes the files of the service.
    pub(crate) fn end(&mut self) {
        let _ended = self.process.kill();
        let _reaped = self.process.wait();
    }

    pub(crate) fn ended(&mut self) -> Option<ExitStatus> {
        self.process.try_wait().expect("the process is readable")
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.end();
        scratch::remove(&self.root);
    }
}

/// Two different free loopback addresses: both are held until both are known.
fn free_addresses() -> (SocketAddr, SocketAddr) {
    let hold = || TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a loopback port is free");
    let (one, two) = (hold(), hold());
    let address = |held: &TcpListener| held.local_addr().expect("the socket has an address");
    (address(&one), address(&two))
}
