//! Folder and peer health from the REST API. A replica can sit at 0% for
//! months while Syncthing looks idle, so completion and outstanding bytes per
//! peer are reported as health, alongside folder errors such as an unmounted
//! folder path.

use plugin_toolkit::client::Client;
use plugin_toolkit::prelude::*;
use plugin_toolkit::serde_json::Value;

use crate::api;

#[orca_struct]
#[derive(Debug, Clone, PartialEq)]
pub struct PeerHealth {
    pub device_id: String,
    pub name: String,
    pub connected: bool,
    /// Percent of the folder this peer has, as Syncthing computes it.
    pub completion: f64,
    pub need_bytes: u64,
}

#[orca_struct]
#[derive(Debug, Clone, PartialEq)]
pub struct FolderHealth {
    pub id: String,
    pub label: String,
    pub path: String,
    pub paused: bool,
    pub state: String,
    pub error: Option<String>,
    /// The folder's directory or `.stfolder` marker is absent, typically an
    /// unmounted share.
    pub path_missing: bool,
    pub need_bytes: u64,
    pub peers: Vec<PeerHealth>,
    pub ok: bool,
    pub problems: Vec<String>,
}

fn s(v: &Value, k: &str) -> String {
    v.get(k).and_then(Value::as_str).unwrap_or("").to_string()
}

/// Peers below `min_completion` percent, or disconnected, are problems.
pub fn assess(
    folder: &Value,
    status: &Value,
    peers: Vec<PeerHealth>,
    min_completion: f64,
) -> FolderHealth {
    let error = Some(s(status, "error")).filter(|e| !e.is_empty());
    let lower = error.as_deref().unwrap_or("").to_lowercase();
    let path_missing =
        lower.contains("folder path missing") || lower.contains("folder marker missing");
    let paused = folder
        .get("paused")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut problems = Vec::new();
    if path_missing {
        problems.push(format!(
            "folder path {} is missing; is the share mounted into Syncthing?",
            s(folder, "path")
        ));
    } else if let Some(e) = &error {
        problems.push(e.clone());
    }
    if paused {
        problems.push("folder is paused".into());
    }
    for p in &peers {
        if !p.connected {
            problems.push(format!("peer {} is disconnected", p.name));
        } else if p.completion < min_completion {
            problems.push(format!(
                "peer {} is {:.1}% complete with {} bytes outstanding",
                p.name, p.completion, p.need_bytes
            ));
        }
    }
    FolderHealth {
        id: s(folder, "id"),
        label: s(folder, "label"),
        path: s(folder, "path"),
        paused,
        state: s(status, "state"),
        path_missing,
        need_bytes: status.get("needBytes").and_then(Value::as_u64).unwrap_or(0),
        ok: problems.is_empty(),
        error,
        peers,
        problems,
    }
}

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

/// Every folder on `base`, with each shared peer's connection and completion.
pub fn folders(base: &str, key: &str, min_completion: f64) -> Result<Vec<FolderHealth>> {
    let c = Client::new();
    let get = |path: &str| -> Result<Value> {
        api::get_json::<Value>(&c, base, Some(key), path).map_err(|e| anyhow!(e))
    };
    let me = s(&get("/rest/system/status")?, "myID");
    let names: Vec<(String, String)> = get("/rest/config/devices")?
        .as_array()
        .into_iter()
        .flatten()
        .map(|d| (s(d, "deviceID"), s(d, "name")))
        .collect();
    let conns = get("/rest/system/connections")?;
    let mut out = Vec::new();
    for f in get("/rest/config/folders")?
        .as_array()
        .into_iter()
        .flatten()
    {
        let id = s(f, "id");
        let status = get(&format!("/rest/db/status?folder={}", encode(&id)))?;
        let mut peers = Vec::new();
        for d in f
            .get("devices")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let dev = s(d, "deviceID");
            if dev == me {
                continue;
            }
            let comp = get(&format!(
                "/rest/db/completion?folder={}&device={}",
                encode(&id),
                encode(&dev)
            ))?;
            peers.push(PeerHealth {
                name: names
                    .iter()
                    .find(|(i, _)| *i == dev)
                    .map(|(_, n)| n.clone())
                    .unwrap_or_else(|| dev.clone()),
                connected: conns
                    .pointer(&format!("/connections/{dev}/connected"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                completion: comp
                    .get("completion")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0),
                need_bytes: comp.get("needBytes").and_then(Value::as_u64).unwrap_or(0),
                device_id: dev,
            });
        }
        out.push(assess(f, &status, peers, min_completion));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use plugin_toolkit::serde_json::json;

    fn peer(name: &str, connected: bool, completion: f64) -> PeerHealth {
        PeerHealth {
            device_id: name.into(),
            name: name.into(),
            connected,
            completion,
            need_bytes: if completion < 100.0 { 5 } else { 0 },
        }
    }

    #[test]
    fn healthy_folder() {
        let h = assess(
            &json!({"id": "pbs", "path": "/mnt/pbs"}),
            &json!({"state": "idle", "needBytes": 0}),
            vec![peer("maple", true, 100.0)],
            100.0,
        );
        assert!(h.ok, "{:?}", h.problems);
    }

    #[test]
    fn missing_path_disconnected_and_lagging_peers() {
        let h = assess(
            &json!({"id": "pbs", "path": "/mnt/pbs", "paused": false}),
            &json!({"state": "error", "error": "folder path missing"}),
            vec![peer("maple", false, 100.0), peer("willow", true, 0.0)],
            100.0,
        );
        assert!(h.path_missing);
        assert_eq!(h.problems.len(), 3, "{:?}", h.problems);
        assert!(h.problems[2].contains("0.0% complete"));
    }

    #[test]
    fn paused_folder_and_generic_errors_are_reported() {
        let h = assess(
            &json!({"paused": true}),
            &json!({"error": "permission denied"}),
            vec![],
            100.0,
        );
        assert_eq!(h.problems, vec!["permission denied", "folder is paused"]);
    }
}
