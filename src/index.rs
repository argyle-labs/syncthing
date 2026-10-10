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

/// `healthy` is the instance's own health answer: a running, healthy instance
/// is refused, since its index is in use and evidently readable.
pub fn reset(data_dir: &Path, stamp: &str, healthy: bool, execute: bool) -> Result<IndexReset> {
    let moves = plan(data_dir, stamp)?;
    if execute && healthy {
        bail!("syncthing answers healthy; stop it before resetting its index");
    }
    if execute {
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
        for f in ["config.xml", "cert.pem", "key.pem"] {
            std::fs::write(d.path().join(f), "x").unwrap();
        }
        std::fs::create_dir(d.path().join("index-v2")).unwrap();
        std::fs::write(d.path().join("index-v2/db"), "corrupt").unwrap();
        d
    }

    #[test]
    fn dry_run_plans_and_moves_nothing() {
        let d = data_dir();
        let r = reset(d.path(), "t", false, false).unwrap();
        assert_eq!(r.moves.len(), 1);
        assert!(d.path().join("index-v2").exists());
    }

    #[test]
    fn execute_moves_only_the_index() {
        let d = data_dir();
        let r = reset(d.path(), "t", false, true).unwrap();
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
        assert!(reset(d.path(), "t", true, true).is_err());
        assert!(d.path().join("index-v2").exists());
        let empty = tempfile::tempdir().unwrap();
        assert!(reset(empty.path(), "t", false, false).is_err());
    }
}
