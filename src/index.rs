//! Reset of a corrupt index database. A corrupt index makes Syncthing exit at
//! start (`database disk image is malformed`) and crash-loop. The index is a
//! cache rebuilt by rescanning, so moving it aside recovers the instance; the
//! device identity (`cert.pem`, `key.pem`) and `config.xml` are never touched.

use std::path::{Path, PathBuf};

use plugin_toolkit::prelude::*;

/// Index directories across Syncthing versions (v2 SQLite, v1 LevelDB).
pub const INDEX_DIRS: &[&str] = &["index-v2", "index-v0.14.0.db"];

#[orca_struct]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexReset {
    pub data_dir: String,
    /// `from -> to` moves, planned or done.
    pub moves: Vec<String>,
    pub changed: bool,
    pub dry_run: bool,
}

pub fn plan(data_dir: &Path, stamp: &str) -> Result<Vec<(PathBuf, PathBuf)>> {
    if !data_dir.join("config.xml").is_file() {
        bail!(
            "{} has no config.xml; not a Syncthing data directory",
            data_dir.display()
        );
    }
    Ok(INDEX_DIRS
        .iter()
        .map(|d| data_dir.join(d))
        .filter(|p| p.exists())
        .map(|p| {
            let to = p.with_file_name(format!(
                "{}.corrupt-{stamp}",
                p.file_name().unwrap_or_default().to_string_lossy()
            ));
            (p, to)
        })
        .collect())
}

/// What the health probe proved about the instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    Healthy,
    /// The connection was refused: nothing listens on the GUI port.
    Refused,
    /// No positive evidence either way (timeout, TLS, DNS, unexpected answer).
    Unknown(String),
}

impl Probe {
    /// Only a refused connection counts as down; anything else may be a live
    /// instance behind a slow network, whose index must not be moved.
    pub fn classify(result: Result<Option<String>, String>) -> Self {
        match result {
            Ok(Some(status)) if status.eq_ignore_ascii_case("ok") => Probe::Healthy,
            Ok(other) => Probe::Unknown(format!("health answered {other:?}")),
            Err(e) if e.to_ascii_lowercase().contains("connection refused") => Probe::Refused,
            Err(e) => Probe::Unknown(e),
        }
    }
}

/// `host:port` of `<gui><address>` in `config.xml`.
pub fn gui_address(config_xml: &str) -> Option<String> {
    let gui = &config_xml[config_xml.find("<gui")?..];
    let start = gui.find("<address>")? + "<address>".len();
    let end = gui[start..].find("</address>")? + start;
    Some(gui[start..end].trim().to_string())
}

fn port_of(addr: &str) -> Option<&str> {
    addr.rsplit_once(':').map(|(_, p)| p.trim_end_matches('/'))
}

/// `data_dir` belongs to the instance `member_url` addresses: the URL points at
/// this host and its port is the GUI port in that dir's `config.xml`.
pub fn check_binding(data_dir: &Path, member_url: &str, hostname: &str) -> Result<()> {
    let xml = std::fs::read_to_string(data_dir.join("config.xml"))
        .with_context(|| format!("read {}/config.xml", data_dir.display()))?;
    let gui = gui_address(&xml).ok_or_else(|| anyhow!("config.xml has no <gui><address>"))?;
    let rest = member_url
        .split_once("://")
        .map_or(member_url, |(_, r)| r)
        .split('/')
        .next()
        .unwrap_or("");
    let (host, port) = match rest.rsplit_once(':') {
        Some((h, p)) => (h.trim_matches(['[', ']']), p),
        None => (rest, "8384"),
    };
    let local = matches!(host, "localhost" | "127.0.0.1" | "::1")
        || (!hostname.is_empty() && host.eq_ignore_ascii_case(hostname));
    if !local {
        bail!("member URL host {host} is not this host ({hostname}); run index.reset where the member runs");
    }
    if port_of(&gui) != Some(port) {
        bail!(
            "{} serves its GUI on {gui}, but the member URL uses port {port}: not this member's data dir",
            data_dir.display()
        );
    }
    Ok(())
}

/// Execute needs [`Probe::Refused`]; the dry run reports the plan and why it
/// would be refused.
pub fn reset(data_dir: &Path, stamp: &str, probe: &Probe, execute: bool) -> Result<IndexReset> {
    let moves = plan(data_dir, stamp)?;
    if execute {
        match probe {
            Probe::Refused => {}
            Probe::Healthy => {
                bail!("syncthing answers healthy; stop it before resetting its index")
            }
            Probe::Unknown(why) => bail!(
                "cannot confirm syncthing is down ({why}); refusing to move a possibly live index"
            ),
        }
        for (from, to) in &moves {
            std::fs::rename(from, to)
                .with_context(|| format!("move {} -> {}", from.display(), to.display()))?;
        }
    }
    Ok(IndexReset {
        data_dir: data_dir.display().to_string(),
        moves: moves
            .iter()
            .map(|(f, t)| format!("{} -> {}", f.display(), t.display()))
            .collect(),
        changed: execute && !moves.is_empty(),
        dry_run: !execute,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_dir() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        for f in ["cert.pem", "key.pem"] {
            std::fs::write(d.path().join(f), "x").unwrap();
        }
        std::fs::write(
            d.path().join("config.xml"),
            "<configuration><gui enabled=\"true\"><address>0.0.0.0:8384</address></gui></configuration>",
        )
        .unwrap();
        std::fs::create_dir(d.path().join("index-v2")).unwrap();
        std::fs::write(d.path().join("index-v2/db"), "corrupt").unwrap();
        d
    }

    #[test]
    fn dry_run_plans_and_moves_nothing() {
        let d = data_dir();
        let r = reset(d.path(), "t", &Probe::Refused, false).unwrap();
        assert_eq!(r.moves.len(), 1);
        assert!(d.path().join("index-v2").exists());
    }

    #[test]
    fn execute_moves_only_the_index() {
        let d = data_dir();
        let r = reset(d.path(), "t", &Probe::Refused, true).unwrap();
        assert!(r.changed);
        assert!(!d.path().join("index-v2").exists());
        assert!(d.path().join("index-v2.corrupt-t/db").exists());
        for f in ["config.xml", "cert.pem", "key.pem"] {
            assert!(d.path().join(f).exists(), "{f}");
        }
    }

    #[test]
    fn refuses_a_healthy_instance_and_a_non_syncthing_dir() {
        let d = data_dir();
        assert!(reset(d.path(), "t", &Probe::Healthy, true).is_err());
        assert!(reset(d.path(), "t", &Probe::Unknown("timeout".into()), true).is_err());
        assert!(reset(d.path(), "t", &Probe::Unknown("timeout".into()), false).is_ok());
        assert!(d.path().join("index-v2").exists());
        let empty = tempfile::tempdir().unwrap();
        assert!(reset(empty.path(), "t", &Probe::Refused, false).is_err());
    }

    #[test]
    fn only_a_refused_connection_counts_as_down() {
        assert_eq!(Probe::classify(Ok(Some("OK".into()))), Probe::Healthy);
        assert_eq!(
            Probe::classify(Err(
                "tcp connect error: Connection refused (os error 61)".into()
            )),
            Probe::Refused
        );
        assert!(matches!(
            Probe::classify(Err("operation timed out".into())),
            Probe::Unknown(_)
        ));
        assert!(matches!(Probe::classify(Ok(None)), Probe::Unknown(_)));
    }

    #[test]
    fn data_dir_must_belong_to_the_member() {
        let d = data_dir();
        assert!(check_binding(d.path(), "http://127.0.0.1:8384", "maple").is_ok());
        assert!(check_binding(d.path(), "http://MAPLE:8384/", "maple").is_ok());
        assert!(check_binding(d.path(), "http://127.0.0.1:8385", "maple").is_err());
        assert!(check_binding(d.path(), "http://willow:8384", "maple").is_err());
        assert!(check_binding(
            tempfile::tempdir().unwrap().path(),
            "http://127.0.0.1:8384",
            "m"
        )
        .is_err());
    }
}
