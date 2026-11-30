//! What `Client::connect_with` holds the operator's `git` to before any
//! operation runs: present, no older than the first with
//! `config --show-scope`, and speaking the C locale whatever the operator's
//! shell exports. An operator may opt out of the kernel boundary, and must
//! set every limit above zero.

mod support;

use std::fs;

use omnia::Connect as _;
use omnia_git::{Client, ConnectOptions};
use support::{Hermetic, connect, connect_unbounded, options};

#[tokio::test]
async fn unbounded() {
    let git = Hermetic::new();
    connect_unbounded(git.binary()).await.expect("a client without the boundary");
}

// The refusal classes read what git says in English; `LC_ALL` outranks the
// `LANG`, `LANGUAGE`, and `LC_MESSAGES` an operator's shell exports.
#[tokio::test]
async fn operator_locale() {
    let git = Hermetic::new();
    let (script, record) = git.recording("LC_ALL");
    connect(script).await.expect("a current git");
    assert_eq!(fs::read_to_string(record).expect("the git recorded its locale"), "C\n");
}

#[tokio::test]
async fn git_version() {
    let git = Hermetic::new();
    for old in ["2.25.0", "2.5"] {
        let error = connect(git.reporting(old)).await.expect_err("too old");
        assert!(error.to_string().contains("older than 2.26"), "{error:#}");
    }

    for current in ["2.26.0", "2.50.1 (Apple Git-155)", "2.47.0.windows.1", "2.39.5-rc1"] {
        connect(git.reporting(current)).await.expect("supported git version");
    }

    let error = connect(git.reporting("x.y")).await.expect_err("unrecognised version");
    assert!(error.to_string().contains("unrecognised `git --version`"), "{error:#}");

    let error = connect(git.path("no-such-git")).await.expect_err("missing binary");
    assert!(error.to_string().contains("spawning"), "{error:#}");
}

#[tokio::test]
async fn zero_limits() {
    let git = Hermetic::new();
    let binary = git.binary();
    for (setting, options) in [
        (
            "timeout_secs",
            ConnectOptions {
                timeout_secs: 0,
                ..options(&binary)
            },
        ),
        (
            "max_output_bytes",
            ConnectOptions {
                max_output_bytes: 0,
                ..options(&binary)
            },
        ),
    ] {
        let error = Client::connect_with(options).await.expect_err("a zero limit");
        assert!(error.to_string().contains(setting), "{error:#}");
    }
}
