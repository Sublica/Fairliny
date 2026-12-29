//! fairliny — the unified model gateway.
//!
//! `fairliny serve` runs
//! the NDJSON sidecar: one request per stdin line, one reply per stdout
//! line. The process composes, it does not listen — the host owns the
//! sockets, the custody, and the epoch file it rotates to revoke.
//!
//! The routes document is `{"upstreamDeadlineSecs"?,
//! "routes":[{model,provider,upstreamModel?,protocol?,region?,auth?,vars?}]}` —
//! the deadline bounds one upstream call when the host sets it (`0` or
//! absent waits unbounded — the caller cancels; the sidecar never
//! self-times-out viable work), and a malformed entry refuses startup
//! rather than running half a table.

use std::path::PathBuf;
use std::process::exit;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

#[cfg(unix)]
use fairliny_gateway::leases::FileEpochSource;
use fairliny_gateway::leases::Leases;
use fairliny_gateway::meter::Meter;
use fairliny_gateway::router::Router;
use fairliny_gateway::service::Service;
use fairliny_gateway::{Error, Result};

/// The default data home without `--state-root`: `~/.fairliny`, else
/// `fairliny` under the platform state directory (`XDG_STATE_HOME`,
/// `LOCALAPPDATA`). Only absolute bases count, so metering data never
/// lands in the working directory — `None` when no base resolves.
fn default_state_root(var: impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let absolute = |name: &str| {
        var(name)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    absolute("HOME")
        .or_else(|| absolute("USERPROFILE"))
        .map(|home| home.join(".fairliny"))
        .or_else(|| {
            absolute("XDG_STATE_HOME")
                .or_else(|| absolute("LOCALAPPDATA"))
                .map(|state| state.join("fairliny"))
        })
}

#[derive(Default)]
struct Options {
    config: Option<String>,
    state_root: Option<PathBuf>,
    no_meter: bool,
    handoff_fd: Option<i32>,
    epoch_file: Option<PathBuf>,
}

impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let mut options = Self::default();
        let mut args = args.iter();
        while let Some(flag) = args.next() {
            let mut operand = || {
                args.next()
                    .filter(|arg| !arg.trim().is_empty() && !arg.starts_with('-'))
                    .ok_or_else(|| Error::Request(format!("{flag} requires a value")))
            };
            match flag.as_str() {
                "--config" if options.config.is_none() => options.config = Some(operand()?.clone()),
                "--state-root" if options.state_root.is_none() => {
                    options.state_root = Some(operand()?.into())
                }
                "--no-meter" if !options.no_meter => options.no_meter = true,
                "--handoff-fd" if options.handoff_fd.is_none() => {
                    let raw = operand()?;
                    let fd = raw
                        .parse::<i32>()
                        .ok()
                        .filter(|fd| *fd >= 3 && raw.bytes().all(|b| b.is_ascii_digit()))
                        .ok_or_else(|| {
                            Error::Request("--handoff-fd requires a descriptor >= 3".into())
                        })?;
                    options.handoff_fd = Some(fd);
                }
                "--epoch-file" if options.epoch_file.is_none() => {
                    options.epoch_file = Some(operand()?.into())
                }
                _ => return Err(Error::Request("unknown or repeated serve argument".into())),
            }
        }
        Ok(options)
    }
}

fn usage() -> ! {
    eprintln!(
        "usage: fairliny serve [--config FILE] [--state-root DIR] [--no-meter] \
         [--handoff-fd FD [--epoch-file FILE]]"
    );
    exit(2)
}

/// The upstream-deadline knob the routes document carries: absent or `0`
/// waits unbounded — a viable call ends by caller cancel or provider
/// answer. A positive value is the host's explicit bound on one upstream
/// call, so a hung upstream cannot stall the whole gateway.
fn upstream_deadline(config: &Value) -> Result<Option<Duration>> {
    match config.get("upstreamDeadlineSecs") {
        None => Ok(None),
        Some(value) => {
            let seconds = value.as_u64().ok_or_else(|| {
                Error::Request("upstreamDeadlineSecs requires a non-negative integer".to_owned())
            })?;
            Ok((seconds > 0).then(|| Duration::from_secs(seconds)))
        }
    }
}

/// Read the handoff document off the host-inherited descriptor.
///
/// The host owns the descriptor's lifetime and it must already be open,
/// so the channel reads through our own duplicate: the `File` may close
/// its copy freely without ever retiring the host's descriptor.
#[cfg(unix)]
fn read_handoff_fd(fd: std::os::fd::RawFd) -> Result<zeroize::Zeroizing<Vec<u8>>> {
    use std::os::fd::FromRawFd;
    // SAFETY: fcntl checks even a closed descriptor without first assuming
    // that an untrusted CLI number is a valid BorrowedFd.
    let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if copy < 0 {
        return Err(Error::Credential(format!(
            "handoff channel: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: F_DUPFD_CLOEXEC returned a fresh, nonnegative descriptor.
    // File is its only owner and closes only this duplicate on every exit.
    let channel = unsafe { std::fs::File::from_raw_fd(copy) };
    Leases::read_handoff(channel)
}

fn install_handoff_if_offered(leases: &Leases, options: &Options, config: &Value) -> Result<()> {
    let configured = config
        .get("custody")
        .map(|custody| {
            custody
                .as_object()
                .filter(|fields| fields.len() == 1)
                .and_then(|fields| fields.get("epoch_file"))
                .and_then(Value::as_str)
                .filter(|path| !path.trim().is_empty() && !path.contains('\0'))
                .map(PathBuf::from)
                .ok_or_else(|| {
                    Error::Request("custody requires only a nonempty epoch_file path".into())
                })
        })
        .transpose()?;
    let epoch = options.epoch_file.as_ref().or(configured.as_ref());
    let Some(fd) = options.handoff_fd else {
        if epoch.is_some() {
            return Err(Error::Request("an epoch file requires --handoff-fd".into()));
        }
        return Ok(());
    };
    #[cfg(unix)]
    {
        let document = read_handoff_fd(fd)?;
        match epoch {
            Some(path) => leases.install_handoff(&document, Arc::new(FileEpochSource::new(path))),
            None => leases.install_handoff_self_epoch(&document),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (fd, leases);
        Err(Error::Credential(
            "inherited-fd handoff requires a unix host".to_owned(),
        ))
    }
}

async fn serve(args: &[String]) -> Result<()> {
    let options = Options::parse(args)?;
    let config_text = options
        .config
        .as_ref()
        .map(|path| {
            std::fs::read_to_string(path)
                .map_err(|error| Error::Request(format!("config {path}: {error}")))
        })
        .transpose()?;
    let config: Value = match config_text {
        Some(text) => serde_json::from_str(&text)
            .map_err(|error| Error::Request(format!("config parse: {error}")))?,
        None => Value::Null,
    };

    let leases = Leases::disconnected();
    install_handoff_if_offered(&leases, &options, &config)?;
    let transport = Arc::new(a4mp::ReqwestTransport::new());
    let mut router = Router::new(transport, Arc::new(leases));
    router.load_routes(&config)?;
    let deadline = upstream_deadline(&config)?;

    let meter = if options.no_meter {
        Meter::unmetered()
    } else {
        let root = options
            .state_root
            .or_else(|| default_state_root(|name| std::env::var(name).ok()))
            .ok_or_else(|| Error::Request("set --state-root or pass --no-meter".into()))?;
        Meter::open(&root)?
    };
    let service = Service::new(router, meter).with_upstream_deadline(deadline);
    // Tokio's stdin reads through its blocking pool, so an idle sidecar
    // still yields the runtime to the settlement tasks replies spawned.
    let result = service
        .serve(
            tokio::io::BufReader::new(tokio::io::stdin()),
            tokio::io::stdout(),
        )
        .await
        .map_err(|error| Error::Request(format!("serve loop: {error}")));
    // Drain settlements so a settled request is never lost to process exit.
    service.flush_metering().await;
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("serve") => serve(&args[1..]).await,
        _ => usage(),
    };
    if let Err(error) = result {
        eprintln!("error: {error}");
        exit(1);
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    #[test]
    fn an_absent_deadline_waits_unbounded() {
        assert_eq!(
            upstream_deadline(&serde_json::json!({})).expect("deadline"),
            None
        );
        assert_eq!(
            upstream_deadline(&serde_json::Value::Null).expect("deadline"),
            None
        );
    }

    #[test]
    fn a_zero_deadline_waits_unbounded() {
        assert_eq!(
            upstream_deadline(&serde_json::json!({"upstreamDeadlineSecs": 0})).expect("deadline"),
            None
        );
    }

    #[test]
    fn a_positive_deadline_is_the_hosts_bound() {
        assert_eq!(
            upstream_deadline(&serde_json::json!({"upstreamDeadlineSecs": 60})).expect("deadline"),
            Some(Duration::from_secs(60))
        );
    }

    #[test]
    fn a_non_integer_deadline_is_refused() {
        assert!(upstream_deadline(&serde_json::json!({"upstreamDeadlineSecs": "60"})).is_err());
        assert!(upstream_deadline(&serde_json::json!({"upstreamDeadlineSecs": -1})).is_err());
        assert!(upstream_deadline(&serde_json::json!({"upstreamDeadlineSecs": 1.5})).is_err());
    }
}

#[cfg(test)]
mod state_root_tests {
    use super::*;

    #[test]
    fn malformed_options_never_fall_back_to_defaults() {
        for args in [
            "--config",
            "--state-root --no-meter",
            "--epoch-file",
            "--handoff-fd",
            "--handoff-fd bad",
            "--handoff-fd -1",
            "--handoff-fd 0",
            "--handoff-fd 2",
            "--handoff-fd 2147483648",
            "--handoff-fd 4 --handoff-fd 5",
            "--epoch-file --handoff-fd 3",
            "--no-meter extra",
            "--unknown",
        ] {
            let words: Vec<_> = args.split_whitespace().map(str::to_owned).collect();
            assert!(Options::parse(&words).is_err(), "{args}");
        }
        for flag in ["--config", "--state-root", "--epoch-file", "--handoff-fd"] {
            assert!(Options::parse(&[flag.into(), " ".into()]).is_err());
        }
        for custody in [
            serde_json::json!({"epoch_file": null}),
            serde_json::json!({"epoch_file": ""}),
            serde_json::json!({"epochFile":"file"}),
            serde_json::json!({"epoch_file":"file"}),
        ] {
            assert!(
                install_handoff_if_offered(
                    &Leases::disconnected(),
                    &Options::default(),
                    &serde_json::json!({"custody":custody})
                )
                .is_err()
            );
        }
    }

    /// An absolute path in this platform's form.
    fn absolute(name: &str) -> String {
        std::env::temp_dir()
            .join(name)
            .to_string_lossy()
            .into_owned()
    }

    fn lookup(vars: &[(&str, String)]) -> impl Fn(&str) -> Option<String> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect();
        move |name| {
            vars.iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        }
    }

    #[test]
    fn the_home_directory_is_the_default_base() {
        let home = absolute("home");
        assert_eq!(
            default_state_root(lookup(&[("HOME", home.clone())])),
            Some(PathBuf::from(home).join(".fairliny"))
        );
    }

    #[test]
    fn without_a_home_the_platform_state_dir_is_used() {
        let state = absolute("state");
        assert_eq!(
            default_state_root(lookup(&[("XDG_STATE_HOME", state.clone())])),
            Some(PathBuf::from(state).join("fairliny"))
        );
        let local = absolute("local");
        assert_eq!(
            default_state_root(lookup(&[("LOCALAPPDATA", local.clone())])),
            Some(PathBuf::from(local).join("fairliny"))
        );
    }

    #[test]
    fn relative_or_missing_bases_never_resolve_into_the_working_directory() {
        assert_eq!(default_state_root(lookup(&[])), None);
        assert_eq!(
            default_state_root(lookup(&[
                ("HOME", String::new()),
                ("USERPROFILE", ".".to_owned()),
                ("XDG_STATE_HOME", "state".to_owned()),
                ("LOCALAPPDATA", "local".to_owned()),
            ])),
            None
        );
        // A relative home is skipped in favour of an absolute state dir.
        let state = absolute("state");
        assert_eq!(
            default_state_root(lookup(&[
                ("HOME", ".".to_owned()),
                ("XDG_STATE_HOME", state.clone())
            ])),
            Some(PathBuf::from(state).join("fairliny"))
        );
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use fairliny_gateway::leases::ProviderCredential;
    use std::collections::BTreeMap;
    use std::os::fd::{AsRawFd, BorrowedFd};
    use std::time::Duration;

    /// One API-key handoff minted under a fresh epoch — the document the
    /// host would leave on the inherited descriptor.
    fn handoff_bytes(epoch: String) -> Vec<u8> {
        let credential = credential_lease::LeasedCredential::new(
            uuid::Uuid::new_v4().to_string(),
            credential_lease::SecretBytes::try_from_bytes(b"test-material".to_vec())
                .expect("secret"),
            None,
        )
        .expect("credential");
        let mut credentials = BTreeMap::new();
        credentials.insert(ProviderCredential::ApiKey, vec![credential]);
        credential_lease::CredentialHandoff::new(credentials, Duration::from_secs(3600), epoch)
            .expect("handoff")
            .to_json()
            .expect("document")
            .expose_bytes()
            .to_vec()
    }

    #[test]
    fn the_inherited_descriptor_survives_the_handoff_read() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("handoff.json");
        std::fs::write(&path, handoff_bytes(uuid::Uuid::new_v4().to_string())).expect("write");
        let file = std::fs::File::open(&path).expect("open");
        let fd = file.as_raw_fd();

        let document = read_handoff_fd(fd).expect("document");
        assert!(!document.is_empty());

        // The host-owned descriptor is still live: the File the channel
        // read through only ever owned a duplicate of it.
        // SAFETY: file owns fd for this entire borrow; try_clone creates a distinct descriptor.
        let still_open = unsafe { BorrowedFd::borrow_raw(fd) }
            .try_clone_to_owned()
            .expect("the inherited descriptor is still open");
        drop(still_open);

        // And the read document installs into a working lease.
        let leases = Leases::disconnected();
        leases
            .install_handoff_self_epoch(&document)
            .expect("install");
        assert!(leases.slot().resolve(ProviderCredential::ApiKey).is_ok());
    }

    #[test]
    fn either_epoch_source_revokes_on_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let epoch_path = dir.path().join("epoch");
        let document = dir.path().join("handoff");
        let epoch = uuid::Uuid::new_v4().to_string();
        std::fs::write(&document, handoff_bytes(epoch.clone())).unwrap();
        for from_cli in [false, true] {
            std::fs::write(&epoch_path, &epoch).unwrap();
            let file = std::fs::File::open(&document).unwrap();
            let mut args = vec!["--handoff-fd".into(), file.as_raw_fd().to_string()];
            let config = if from_cli {
                args.extend(["--epoch-file".into(), epoch_path.to_str().unwrap().into()]);
                Value::Null
            } else {
                serde_json::json!({"custody":{"epoch_file":epoch_path}})
            };
            let leases = Leases::disconnected();
            install_handoff_if_offered(&leases, &Options::parse(&args).unwrap(), &config).unwrap();
            assert!(leases.slot().resolve(ProviderCredential::ApiKey).is_ok());
            std::fs::write(&epoch_path, uuid::Uuid::new_v4().to_string()).unwrap();
            assert!(leases.slot().resolve(ProviderCredential::ApiKey).is_err());
        }
    }
}
