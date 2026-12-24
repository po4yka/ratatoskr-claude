//! The shipped systemd unit agrees with the shipped configuration example and with the binary.

#![expect(
    clippy::expect_used,
    reason = "a file that is missing from the repository is the failure under test"
)]

use std::path::Path;

fn deploy(path: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy")
        .join(path);
    std::fs::read_to_string(path).expect("the deploy file exists")
}

/// The value of the one `key=` line of `file`.
fn value<'file>(file: &'file str, key: &str) -> &'file str {
    let mut values = file
        .lines()
        .filter_map(|line| line.split_once('='))
        .filter(|(name, _)| *name == key)
        .map(|(_, value)| value);
    let value = values.next().expect("the file sets the key");
    assert!(values.next().is_none(), "{key} is set once");
    value
}

#[test]
fn the_unit_runs_the_binary_with_the_files_that_the_example_names() {
    let unit = deploy("systemd/ratatoskr-claude.service");
    let example = deploy("systemd/claude.conf.example");

    let binary = format!("/usr/local/bin/{}", binary_name());
    assert_eq!(value(&unit, "ExecStart"), binary);
    assert_eq!(
        value(&unit, "ExecStartPre"),
        format!("{binary} check-config")
    );
    let environment = value(&unit, "EnvironmentFile");
    assert!(example.starts_with(&format!("# {environment} ")));
    for (option, key) in [
        (
            "ReadOnlyPaths",
            "RATATOSKR__RECEIPT__EVENT_BUS_NKEY_SEED_PATH",
        ),
        ("ReadWritePaths", "RATATOSKR__STORAGE__BLOB_ROOT"),
    ] {
        assert_eq!(value(&unit, option), value(&example, key), "{option}");
    }
}

#[test]
fn the_unit_gives_the_process_longer_to_stop_than_its_own_window() {
    let unit = deploy("systemd/ratatoskr-claude.service");
    let limit: u64 = value(&unit, "TimeoutStopSec")
        .trim_end_matches('s')
        .parse()
        .expect("whole seconds");
    let config = ratatoskr_claude_archive::Config::from_environment(
        deploy("systemd/claude.conf.example")
            .lines()
            .filter(|line| !line.starts_with('#'))
            .filter_map(|line| line.split_once('='))
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
    )
    .expect("the example is a valid configuration");
    // The listeners stop first, and then the tasks, each within the window.
    let window = 2 * config.limits.shutdown_timeout_ms / 1000;
    assert!(limit > window, "{limit} s against {window} s");
}

#[test]
fn the_user_of_the_unit_is_declared() {
    let unit = deploy("systemd/ratatoskr-claude.service");
    let users = deploy("sysusers.d/ratatoskr-claude.conf");
    assert_eq!(value(&unit, "User"), value(&unit, "Group"));
    assert!(users.lines().any(|line| {
        line.split_whitespace().take(2).collect::<Vec<_>>() == ["u", value(&unit, "User")]
    }));
}

fn binary_name() -> &'static str {
    Path::new(env!("CARGO_BIN_EXE_ratatoskr-claude-archive"))
        .file_name()
        .and_then(|name| name.to_str())
        .expect("the binary has a name")
}
