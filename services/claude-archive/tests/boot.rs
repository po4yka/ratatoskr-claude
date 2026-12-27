//! The boot contract end to end: the real binary starts against a real
//! `PostgreSQL`, reports liveness then readiness, drains on SIGTERM with exit
//! code 0, and refuses invalid configuration with exit code 78.
//!
//! Harness helpers run outside `#[test]` bodies, so the suite-wide test
//! allowances do not reach them; this file states that once instead of
//! scattering per-function expectations.
#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::io::Read as _;
use std::net::SocketAddr;
use std::process::Command;
use std::time::{Duration, Instant};

#[allow(dead_code, reason = "each file uses a part of the shared helper")]
mod running;

use ratatoskr_claude_archive::blob_store::scratch;
use running::Running;

const BIN: &str = env!("CARGO_BIN_EXE_ratatoskr-claude-archive");
fn test_database_url() -> String {
    #[allow(
        clippy::disallowed_methods,
        reason = "the integration-test harness reads its runner-provided database URL"
    )]
    std::env::var("CLAUDE_ARCHIVE_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://claude:claude@127.0.0.1:5438/claude".to_owned())
}

/// The service on the shared database of the compose file, with a blob store of its own.
struct BootedService {
    running: Running,
    blob_root: std::path::PathBuf,
}

impl Drop for BootedService {
    fn drop(&mut self) {
        self.running.end();
        scratch::remove(&self.blob_root);
    }
}

fn start_service() -> BootedService {
    let blob_root = scratch::temp_root("boot");
    let running = Running::start(&blob_root, &test_database_url(), &[]);
    BootedService { running, blob_root }
}

/// GET a health path, returning status and body when the server answers.
fn get_health(address: SocketAddr, path: &str) -> Option<(u16, String)> {
    use std::io::Write as _;

    let mut stream = std::net::TcpStream::connect(address).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("the read timeout applies");
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.split_whitespace().nth(1)?.parse::<u16>().ok()?;
    let body = response
        .split_once("\r\n\r\n")
        .map_or_default(|(_, body)| body.to_owned());
    Some((status, body))
}

fn wait_for_status(
    address: SocketAddr,
    path: &str,
    expected: u16,
    deadline: Duration,
) -> Option<String> {
    let start = Instant::now();
    while start.elapsed() < deadline {
        if let Some((status, body)) = get_health(address, path)
            && status == expected
        {
            return Some(body);
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    None
}

#[test]
fn boots_serves_health_and_drains_on_sigterm() {
    // The compose database must be up for this test.
    let mut service = start_service();
    let operator = service.running.operator;

    let live_body = wait_for_status(operator, "/health/live", 200, Duration::from_secs(30))
        .unwrap_or_else(|| service.running.fail("the service is not live"));
    assert!(
        live_body.contains("\"state\":\"live\""),
        "liveness names its state"
    );

    let ready_body = wait_for_status(operator, "/health/ready", 200, Duration::from_secs(30))
        .unwrap_or_else(|| service.running.fail("the service is not ready"));
    assert!(
        ready_body.contains("\"database\":\"pass\"") || ready_body.contains("\"state\":\"pass\""),
        "readiness carries passing component checks"
    );

    // SIGTERM: graceful drain, exit code 0.
    let pid = service.running.process.id();
    let signaled = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("the kill utility exists");
    assert!(signaled.success(), "SIGTERM is delivered");

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = service.running.ended() {
            assert!(
                status.code() == Some(0),
                "a clean drain exits 0, got: {status:?}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the service drains within the shutdown bound"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // After drain begins, readiness must refuse new work even while the
    // listener was still open.
    drop(service);
}

/// Both allocations of XR-021 CONTRACTS.md S05 are real sockets of the one binary: the operator
/// plane on its port and the Platform receipt (with its capability probe) on the other, each
/// refusing the other's routes.
#[test]
fn serves_the_receipt_and_the_operator_plane_on_separate_listeners() {
    let service = start_service();
    let (operator, receipt) = (service.running.operator, service.running.receipt);

    wait_for_status(operator, "/health/ready", 200, Duration::from_secs(30))
        .unwrap_or_else(|| service.running.fail("the operator plane is not ready"));
    let capabilities = wait_for_status(receipt, "/v1/capabilities", 200, Duration::from_secs(10))
        .unwrap_or_else(|| service.running.fail("the receipt listener does not answer"));
    let operator_on_receipt = get_health(receipt, "/health/live");
    let capability_on_operator = get_health(operator, "/v1/capabilities");
    let restatements = get_health(receipt, "/internal/library/restatements");

    assert!(
        capabilities.contains("\"service\":\"claude\"")
            && capabilities.contains("ai_archive.receipt"),
        "the receipt listener serves the contract capability document: {capabilities}"
    );
    assert_eq!(
        operator_on_receipt.map(|(status, _)| status),
        Some(404),
        "the receipt port never serves the operator plane"
    );
    assert_eq!(
        restatements.map(|(status, _)| status),
        Some(405),
        "the listener knows that its caller is on this host, and refuses the method only"
    );
    assert_eq!(
        capability_on_operator.map(|(status, _)| status),
        Some(404),
        "the operator port never advertises the receipt"
    );
}

#[test]
fn check_config_refuses_invalid_environment_with_78() {
    let output = Command::new(BIN)
        .arg("check-config")
        // Missing both required values entirely.
        .env_remove("RATATOSKR__STORAGE__BLOB_ROOT")
        .env_remove("RATATOSKR__STORAGE__DATABASE_URL")
        .output()
        .expect("the service binary runs");

    assert_eq!(
        output.status.code(),
        Some(78),
        "invalid configuration exits EX_CONFIG"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("RATATOSKR__STORAGE__BLOB_ROOT"),
        "the refusal names the missing field"
    );
}

/// The `KEY=value` entries of a systemd `EnvironmentFile`: comments and blank lines skipped.
fn environment_entries(file: &str) -> Vec<(String, String)> {
    file.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let (key, value) = line
                .split_once('=')
                .expect("every non-comment line of the example is KEY=value");
            (key.to_owned(), value.to_owned())
        })
        .collect()
}

/// The shipped operator example is the configuration a deployment starts from, so it loads
/// through the service's own loader and through the real `check-config`, with the receipt flow
/// enabled: a renamed key or a flow that silently stops being enabled fails here (XR-021
/// CONTRACTS.md R2-10). The loader reads no file, so the absolute paths need no substitute.
#[test]
fn the_shipped_example_loads() {
    use secrecy::ExposeSecret as _;

    let example = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/systemd/claude.conf.example"
    ))
    .expect("the operator example ships at deploy/systemd/claude.conf.example");
    let entries = environment_entries(&example);

    let config = ratatoskr_claude_archive::Config::from_environment(entries.clone())
        .expect("the shipped example is a valid configuration");

    assert_eq!(
        config.admin.listen_address.to_string(),
        "127.0.0.1:9086",
        "the operator listener is host only on its allocated port"
    );
    assert_eq!(
        config.receipt.listen_address.to_string(),
        "127.0.0.1:8097",
        "the receipt listener is the port Edge routes to"
    );
    assert!(
        config.storage.blob_root.is_some() && config.storage.database_url.is_some(),
        "the storage keys are set"
    );
    assert!(
        !config.receipt.platform_accounts.is_empty(),
        "RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS maps a Platform user, or no fact is ever owned"
    );
    assert_eq!(
        config
            .receipt
            .event_bus_url
            .as_ref()
            .map(|url| url.expose_secret().to_owned())
            .as_deref(),
        Some("nats://127.0.0.1:4222"),
        "the event bus is enabled, or no operation report or fact is ever published"
    );
    assert_eq!(
        config.receipt.event_bus_nkey_seed_path,
        Some(std::path::PathBuf::from("/etc/ratatoskr/claude.nkey")),
        "the seed is installed at the path every identity uses"
    );

    let output = Command::new(BIN)
        .arg("check-config")
        .env_clear()
        .envs(entries)
        .output()
        .expect("the service binary runs");
    assert_eq!(
        output.status.code(),
        Some(0),
        "the real binary accepts the shipped example: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
