use plugin_toolkit::client::Client;
use plugin_toolkit::contract::diagnostics::{
    finding, DiagnoseArgs, DiagnosticsProvider, Finding, FindingKind, Severity,
};
use plugin_toolkit::contract::BoxFuture;
use plugin_toolkit::prelude::*;

use crate::api;
use crate::ignores;
use crate::instance;
use crate::rest::{self, DbStatus, Folder, FolderErrors};

pub const FOLDER_UNHEALTHY: &str = "folder-unhealthy";
pub const PBS_IGNORED: &str = "pbs-ignored";
pub const CHMOD_BLOCKED: &str = "chmod-blocked";

const SCAN_STATES: [&str; 2] = ["scanning", "scan-waiting"];
const SCAN_STALL_SECS: i64 = 3600;

#[derive(Debug, Clone, Copy, Default)]
pub struct SyncthingDiagnostics;

impl DiagnosticsProvider for SyncthingDiagnostics {
    fn name(&self) -> &str {
        instance::PLUGIN
    }

    fn kinds(&self) -> Vec<FindingKind> {
        vec![FOLDER_UNHEALTHY.into(), PBS_IGNORED.into(), CHMOD_BLOCKED.into()]
    }

    fn diagnose(&self, _args: DiagnoseArgs) -> BoxFuture<'_, Result<Vec<Finding>>> {
        Box::pin(async {
            let mut out = Vec::new();
            for inst in instance::enabled().map_err(|e| anyhow!(e))? {
                let target = api::resolve(&inst.name).await.map_err(|e| anyhow!(e))?;
                let node = Target {
                    client: Client::new(),
                    name: &inst.name,
                    base: &target.base,
                    key: target.key.expose_secret(),
                };
                out.extend(node.diagnose(&inst.config.pbs_folders)?);
            }
            Ok(out)
        })
    }
}

struct Target<'a> {
    client: Client,
    name: &'a str,
    base: &'a str,
    key: &'a str,
}

impl Target<'_> {
    fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        api::get_json(&self.client, self.name, self.base, Some(self.key), path)
            .map_err(|e| anyhow!(e))
    }

    fn diagnose(&self, pbs_folders: &[String]) -> Result<Vec<Finding>> {
        let folders: Vec<Folder> = self.get(rest::FOLDERS)?;
        let now = plugin_toolkit::time::now().unix_seconds();
        let mut out = Vec::new();
        for f in folders.iter().filter(|f| !f.paused) {
            let subject = format!("{}/{}", self.name, f.id);
            let st: DbStatus = self.get(&rest::db_status_path(&f.id))?;
            let problems = folder_problems(st, now, SCAN_STALL_SECS);
            if !problems.is_empty() {
                out.push(finding(
                    FOLDER_UNHEALTHY,
                    &subject,
                    Severity::Warn,
                    format!("Folder '{}' is not syncing", f.label),
                    problems.join("; "),
                ));
            }
            if !f.ignore_perms {
                let blocked = self.get::<FolderErrors>(&rest::folder_errors_path(&f.id))?.chmod_blocked();
                if !blocked.is_empty() {
                    out.push(chmod_finding(&subject, &f.id, &blocked));
                }
            }
            if pbs_folders.iter().any(|p| f.is(p)) {
                let patterns = pbs_patterns(self.get(&ignores_path(&f.id))?);
                let violations = ignores::pbs_violations(&patterns.join("\n"));
                if !violations.is_empty() {
                    let detail = violations
                        .iter()
                        .map(|v| format!("{} excludes {}", v.pattern, v.path))
                        .collect::<Vec<_>>()
                        .join("; ");
                    out.push(finding(
                        PBS_IGNORED,
                        &subject,
                        Severity::Crit,
                        "Ignore patterns exclude PBS datastore files; the replica cannot restore",
                        detail,
                    ));
                }
            }
        }
        Ok(out)
    }
}

fn chmod_finding(subject: &str, folder: &str, blocked: &[String]) -> Finding {
    finding(
        CHMOD_BLOCKED,
        subject,
        Severity::Warn,
        "The share refuses chmod, so the folder never converges",
        blocked.join("; "),
    )
    .fix(ManualSteps::new("Turn on Ignore Permissions").step(
        "Repair the replication",
        format!("Run the replication repair `clear_errors` for folder '{folder}'; it turns on ignorePerms and restarts the folder."),
    ))
}

#[derive(Debug, serde::Deserialize)]
struct Ignores {
    #[serde(default)]
    ignore: Option<Vec<String>>,
    #[serde(default)]
    expanded: Option<Vec<String>>,
}

fn ignores_path(folder: &str) -> String {
    format!("/rest/db/ignores?folder={}", rest::encode(folder))
}

fn pbs_patterns(ig: Ignores) -> Vec<String> {
    let escape: Vec<String> = ig
        .ignore
        .iter()
        .flatten()
        .filter(|l| l.trim_start().starts_with("#escape"))
        .cloned()
        .collect();
    escape
        .into_iter()
        .chain(ig.expanded.or(ig.ignore).unwrap_or_default())
        .collect()
}

fn folder_problems(st: DbStatus, now: i64, scan_stall_secs: i64) -> Vec<String> {
    let age = st
        .state_changed
        .as_deref()
        .and_then(|t| plugin_toolkit::time::Timestamp::parse_rfc3339(t).ok())
        .map(|t| now - t.unix_seconds());
    let error = st.error.filter(|e| !e.is_empty());
    let mut problems = Vec::new();
    if st.state == "error" || error.is_some() {
        problems.push(format!(
            "folder in error: {}",
            error.as_deref().unwrap_or(&st.state)
        ));
    }
    if SCAN_STATES.contains(&st.state.as_str()) && age.is_some_and(|a| a > scan_stall_secs) {
        problems.push(format!(
            "{} for {}s (over {scan_stall_secs}s)",
            st.state,
            age.unwrap_or_default()
        ));
    }
    if st.pull_errors > 0 {
        problems.push(format!("{} pull error(s)", st.pull_errors));
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;
    use plugin_toolkit::serde_json::from_str;

    #[test]
    fn only_permission_failures_count_as_chmod_errors() {
        let errs: FolderErrors = from_str(
            r#"{"errors":[
                {"path":"gitea-offsite","error":"syncing: handling dir (setting permissions): chmod /backups/gitea-offsite: operation not permitted"},
                {"path":"a","error":"chmod /backups/a: Operation not permitted"},
                {"path":"b","error":"open /backups/b: permission denied"},
                {"path":"c","error":"chmod /backups/c: no such file or directory"}
            ]}"#,
        )
        .unwrap();
        let c = errs.chmod_blocked();
        assert_eq!(c.len(), 2, "{c:?}");
        assert!(c[0].starts_with("gitea-offsite: "));
        let none: FolderErrors = from_str(r#"{"errors":null}"#).unwrap();
        assert!(none.chmod_blocked().is_empty());
    }

    #[test]
    fn folder_config_reads_ignore_perms() {
        let c: Folder =
            from_str(r#"{"id":"x","path":"/backups","ignorePerms":true,"type":"sendreceive"}"#)
                .unwrap();
        assert!(c.ignore_perms);
        assert_eq!(c.path, "/backups");
    }

    fn status(json: &str) -> DbStatus {
        from_str(json).unwrap()
    }

    #[test]
    fn folder_problems_flag_error_and_stalled_scan() {
        let now = plugin_toolkit::time::Timestamp::parse_rfc3339("2026-10-20T12:00:00Z")
            .unwrap()
            .unix_seconds();
        assert_eq!(
            folder_problems(
                status(r#"{"state":"error","stateChanged":"2026-10-20T11:59:00Z","error":"folder path missing","pullErrors":2}"#),
                now,
                3600
            ),
            vec!["folder in error: folder path missing", "2 pull error(s)"]
        );
        assert_eq!(
            folder_problems(
                status(r#"{"state":"scanning","stateChanged":"2026-10-20T09:00:00.123456789+00:00"}"#),
                now,
                3600
            ),
            vec!["scanning for 10800s (over 3600s)"]
        );
        assert!(folder_problems(
            status(r#"{"state":"scanning","stateChanged":"2026-10-20T11:30:00Z"}"#),
            now,
            3600
        )
        .is_empty());
        assert!(folder_problems(status(r#"{"state":"idle","error":""}"#), now, 3600).is_empty());
    }

    #[test]
    fn folder_id_is_percent_encoded() {
        assert_eq!(
            ignores_path("pbs store/x"),
            "/rest/db/ignores?folder=pbs%20store%2Fx"
        );
        assert_eq!(rest::folder_path("pbs store"), "/rest/config/folders/pbs%20store");
    }

    fn ig(json: &str) -> Ignores {
        from_str(json).unwrap()
    }

    #[test]
    fn expanded_ignores_keep_the_raw_escape() {
        let p = pbs_patterns(ig(
            r##"{"ignore":["#escape=|","#include more"],"expanded":["|*.fidx","*.didx"]}"##,
        ));
        assert_eq!(p, vec!["#escape=|", "|*.fidx", "*.didx"]);
        let v = ignores::pbs_violations(&p.join("\n"));
        assert!(!v.is_empty());
        assert!(v.iter().all(|v| v.pattern == "*.didx"));
    }

    #[test]
    fn raw_ignores_are_used_without_expanded() {
        let clean = |j: &str| ignores::pbs_violations(&pbs_patterns(ig(j)).join("\n")).is_empty();
        assert!(clean(r#"{"ignore":[".lock","*.tmp_*"]}"#));
        assert!(!clean(r#"{"ignore":[".chunks"],"expanded":null}"#));
        assert!(clean("{}"));
    }

    #[test]
    fn chmod_finding_is_declared_and_fixable() {
        let f = chmod_finding("a/x", "x", &["p: chmod".into()]);
        assert!(SyncthingDiagnostics.kinds().contains(&f.kind));
        assert_eq!(f.remediation.len(), 1);
    }
}
