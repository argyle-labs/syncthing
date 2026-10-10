//! syncthing tool surface.
//!
//!   - `syncthing.ignores.check_pbs`  whether a folder's ignore patterns exclude PBS datastore files
//!   - `syncthing.folders.status`     folder errors, missing paths, peer connection and completion
//!   - `syncthing.index.reset`        move a corrupt index aside so Syncthing rebuilds it (dry run by default)

use plugin_toolkit::client::Client;
use plugin_toolkit::prelude::*;

use crate::api;
use crate::health::{self, FolderHealth};
use crate::ignores::{self, Violation};
use crate::{execute, index};

#[orca_struct(args)]
pub struct IgnoresCheckPbsArgs {
    /// Syncthing member (host) whose REST API is read.
    #[arg(long)]
    pub member: String,
    /// Folder id holding a PBS datastore.
    #[arg(long)]
    pub folder: String,
}

#[orca_struct]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IgnoresCheckPbs {
    pub folder: String,
    /// Ignore lines as Syncthing reports them, `#include`s expanded.
    pub patterns: Vec<String>,
    /// Whether every PBS datastore path replicates.
    pub ok: bool,
    pub violations: Vec<Violation>,
}

/// `/rest/db/ignores` — `ignore` is the raw `.stignore`, `expanded` has
/// `#include`s resolved.
#[derive(Debug, serde::Deserialize)]
struct Ignores {
    #[serde(default)]
    ignore: Option<Vec<String>>,
    #[serde(default)]
    expanded: Option<Vec<String>>,
}

/// Unreserved characters pass; everything else is percent-encoded.
fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            b => format!("%{b:02X}"),
        })
        .collect()
}

fn ignores_path(folder: &str) -> String {
    format!("/rest/db/ignores?folder={}", encode(folder))
}

fn evaluate(folder: &str, ig: Ignores) -> IgnoresCheckPbs {
    // `#escape` lives only in the raw file; keep it ahead of the expanded lines.
    let escape: Vec<String> = ig
        .ignore
        .iter()
        .flatten()
        .filter(|l| l.trim_start().starts_with("#escape"))
        .cloned()
        .collect();
    let patterns: Vec<String> = escape
        .into_iter()
        .chain(ig.expanded.or(ig.ignore).unwrap_or_default())
        .collect();
    let violations = ignores::pbs_violations(&patterns.join("\n"));
    IgnoresCheckPbs {
        folder: folder.to_string(),
        ok: violations.is_empty(),
        patterns,
        violations,
    }
}

pub fn check_pbs(base: &str, key: &str, folder: &str) -> Result<IgnoresCheckPbs> {
    let ig: Ignores = api::get_json(&Client::new(), base, Some(key), &ignores_path(folder))
        .map_err(|e| anyhow!(e))?;
    Ok(evaluate(folder, ig))
}

/// Check that a PBS datastore folder's ignore patterns let chunks, indexes,
/// blobs and owner files replicate; a replica missing them cannot restore.
/// Read-only.
#[orca_tool(domain = "syncthing", verb = "ignores.check_pbs", role = "any")]
async fn syncthing_ignores_check_pbs(
    args: IgnoresCheckPbsArgs,
    _ctx: &ToolCtx,
) -> Result<IgnoresCheckPbs> {
    let base = api::base_url(&args.member).map_err(|e| anyhow!(e))?;
    let key = api::api_key(&args.member).map_err(|e| anyhow!(e))?;
    check_pbs(&base, &key, &args.folder)
}

#[orca_struct(args)]
pub struct FoldersStatusArgs {
    /// Syncthing member (host) whose REST API is read.
    #[arg(long)]
    pub member: String,
    /// Peer completion percent below which a folder is unhealthy.
    #[arg(long, default_value_t = 100.0)]
    #[serde(default = "full")]
    pub min_completion: f64,
}

fn full() -> f64 {
    100.0
}

#[orca_struct]
pub struct FoldersStatusOutput {
    pub ok: bool,
    pub folders: Vec<FolderHealth>,
}

/// Per folder: state, errors (including an unmounted folder path), and per
/// peer whether it is connected and how complete its copy is. Read-only.
#[orca_tool(domain = "syncthing", verb = "folders.status", role = "any")]
async fn syncthing_folders_status(
    args: FoldersStatusArgs,
    _ctx: &ToolCtx,
) -> Result<FoldersStatusOutput> {
    let base = api::base_url(&args.member).map_err(|e| anyhow!(e))?;
    let key = api::api_key(&args.member).map_err(|e| anyhow!(e))?;
    let folders = health::folders(&base, &key, args.min_completion)?;
    Ok(FoldersStatusOutput {
        ok: folders.iter().all(|f| f.ok),
        folders,
    })
}

#[orca_struct(args)]
pub struct IndexResetArgs {
    /// Syncthing member whose health is checked first.
    #[arg(long)]
    pub member: String,
    /// Syncthing data directory on this host (holds `config.xml`).
    #[arg(long)]
    pub data_dir: String,
    /// Move the index aside. Omitted, reports the plan only.
    #[arg(long)]
    #[serde(default)]
    pub execute: bool,
}

/// Move a corrupt index database aside so Syncthing rebuilds it on the next
/// start. Executes only with two positive signs the instance is down (its GUI
/// port refuses connections and no `syncthing` process runs on this host) and
/// only on the data dir whose GUI the probe reaches. Identity and config are
/// never touched; restart the instance afterwards.
#[orca_tool(
    domain = "syncthing",
    verb = "index.reset",
    role = "admin",
    execute_gated = false
)]
async fn syncthing_index_reset(args: IndexResetArgs, ctx: &ToolCtx) -> Result<index::IndexReset> {
    execute::require_admin("syncthing.index.reset", ctx)?;
    let base = api::base_url(&args.member).map_err(|e| anyhow!(e))?;
    let hostname = std::fs::read_to_string("/etc/hostname").unwrap_or_default();
    let pids = index::syncthing_pids(std::path::Path::new("/proc"));
    index_reset_with(&args, &base, hostname.trim(), pids, || {
        api::get_json::<plugin_toolkit::serde_json::Value>(
            &Client::new(),
            &base,
            None,
            "/rest/noauth/health",
        )
        .map(|v| v.get("status").and_then(|s| s.as_str()).map(str::to_string))
    })
}

/// `probe` performs the health request. The HTTP client runs on this thread:
/// capability calls go through a sink installed thread-locally on the
/// plugin's socket thread, so they cannot be moved to another thread.
fn index_reset_with(
    args: &IndexResetArgs,
    base: &str,
    hostname: &str,
    pids: std::result::Result<Vec<u32>, String>,
    probe: impl FnOnce() -> std::result::Result<Option<String>, String>,
) -> Result<index::IndexReset> {
    let dir = std::path::Path::new(&args.data_dir);
    index::check_binding(dir, base, hostname)?;
    let probe = index::Probe::classify(probe());
    let stamp = plugin_toolkit::time::Timestamp::now().compact();
    index::reset(dir, &stamp, &probe, &pids, args.execute)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ig(json: &str) -> Ignores {
        plugin_toolkit::serde_json::from_str(json).unwrap()
    }

    #[test]
    fn folder_id_is_percent_encoded() {
        assert_eq!(
            ignores_path("pbs store/x"),
            "/rest/db/ignores?folder=pbs%20store%2Fx"
        );
        assert_eq!(
            ignores_path("abcd-1234_x.y"),
            "/rest/db/ignores?folder=abcd-1234_x.y"
        );
    }

    #[test]
    fn expanded_ignores_are_checked_with_the_raw_escape() {
        let r = evaluate(
            "pbs",
            ig(r##"{"ignore":["#escape=|","#include more"],"expanded":["|*.fidx","*.didx"]}"##),
        );
        assert_eq!(r.patterns, vec!["#escape=|", "|*.fidx", "*.didx"]);
        assert!(!r.ok);
        assert!(r.violations.iter().all(|v| v.pattern == "*.didx"));
    }

    #[test]
    fn raw_ignores_are_used_without_expanded_and_clean_folder_is_ok() {
        assert!(evaluate("pbs", ig(r#"{"ignore":[".lock","*.tmp_*"]}"#)).ok);
        assert!(!evaluate("pbs", ig(r#"{"ignore":[".chunks"],"expanded":null}"#)).ok);
        assert!(evaluate("pbs", ig("{}")).ok);
    }

    fn st_dir() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join("config.xml"),
            "<configuration><gui><address>127.0.0.1:8384</address></gui></configuration>",
        )
        .unwrap();
        std::fs::create_dir(d.path().join("index-v2")).unwrap();
        d
    }

    fn reset_args(d: &tempfile::TempDir, execute: bool) -> IndexResetArgs {
        IndexResetArgs {
            member: "m".into(),
            data_dir: d.path().to_string_lossy().into_owned(),
            execute,
        }
    }

    #[test]
    fn index_reset_refuses_a_healthy_or_unknown_instance() {
        let d = st_dir();
        let base = "http://127.0.0.1:8384";
        let err = index_reset_with(&reset_args(&d, true), base, "h", Ok(vec![]), || {
            Ok(Some("OK".into()))
        })
        .unwrap_err();
        assert!(err.to_string().contains("healthy"), "{err}");
        let err = index_reset_with(&reset_args(&d, true), base, "h", Ok(vec![]), || {
            Err("timed out".into())
        })
        .unwrap_err();
        assert!(err.to_string().contains("cannot confirm"), "{err}");
        assert!(d.path().join("index-v2").exists());
        let ok = index_reset_with(&reset_args(&d, true), base, "h", Ok(vec![]), || {
            Err("Connection refused".into())
        })
        .unwrap();
        assert!(ok.changed && !d.path().join("index-v2").exists());
    }

    #[test]
    fn index_reset_refuses_while_a_syncthing_process_runs() {
        let d = st_dir();
        let err = index_reset_with(
            &reset_args(&d, true),
            "http://127.0.0.1:8384",
            "h",
            Ok(vec![7]),
            || Err("Connection refused".into()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("still running"), "{err}");
        assert!(d.path().join("index-v2").exists());
    }

    #[test]
    fn index_reset_refuses_another_members_data_dir() {
        let d = st_dir();
        let err = index_reset_with(
            &reset_args(&d, false),
            "http://127.0.0.1:9999",
            "h",
            Ok(vec![]),
            || Err("Connection refused".into()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("not this member"), "{err}");
    }
}
