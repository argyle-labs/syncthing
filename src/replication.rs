use plugin_toolkit::client::Client;
use plugin_toolkit::storage::replication_status::ReplicationStatusProvider;
use plugin_toolkit::storage::{
    MemberError, MemberMode, MemberState, MemberStatus, RepairAction, ReplicationChange,
    ReplicationMember, ReplicationMode, ReplicationStatus, StorageError,
};
use plugin_toolkit::time::Timestamp;

use crate::node::{self, Node};
use crate::rest::{
    self, Connections, DbStatus, Device, Folder, FolderDevice, FolderErrors, FolderShare,
    NewDevice, Paused,
};

#[derive(Debug, Clone)]
pub struct SyncthingReplication {
    provider: &'static str,
}

impl SyncthingReplication {
    pub fn new(provider: &'static str) -> Self {
        Self { provider }
    }

    fn change(&self, changed: Vec<String>, notes: &[String]) -> ReplicationChange {
        ReplicationChange {
            provider: self.provider.to_owned(),
            changed,
            detail: (!notes.is_empty()).then(|| notes.join("; ")),
        }
    }
}

pub fn member_mode(folder_type: &str) -> Option<MemberMode> {
    match folder_type {
        "sendreceive" => Some(MemberMode::SendReceive),
        "sendonly" => Some(MemberMode::SendOnly),
        "receiveonly" | "receiveencrypted" => Some(MemberMode::ReceiveOnly),
        _ => None,
    }
}

fn folder_type(mode: MemberMode) -> &'static str {
    match mode {
        MemberMode::SendReceive => "sendreceive",
        MemberMode::SendOnly => "sendonly",
        MemberMode::ReceiveOnly => "receiveonly",
    }
}

fn member_state(db: &DbStatus) -> MemberState {
    if db.path_missing() {
        return MemberState::PathMissing;
    }
    match db.state.as_str() {
        "idle" => MemberState::Idle,
        "scanning" | "scan-waiting" => MemberState::Scanning,
        "syncing" | "sync-waiting" | "sync-preparing" | "cleaning" | "clean-waiting" => {
            MemberState::Syncing
        }
        "error" => MemberState::Error,
        _ => MemberState::Unknown,
    }
}

struct Reading {
    folder: Folder,
    db: DbStatus,
    errors: FolderErrors,
    connections: Connections,
}

impl Reading {
    fn take(client: &Client, node: &Node, folder: &str) -> Result<Option<Self>, String> {
        let Some(folder) = node.folder(client, folder)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            db: node.get(client, &rest::db_status_path(&folder.id))?,
            errors: node.get(client, &rest::folder_errors_path(&folder.id))?,
            connections: node.get(client, rest::CONNECTIONS)?,
            folder,
        }))
    }
}

struct Observed {
    status: MemberStatus,
    problems: Vec<String>,
}

fn observe(
    member: ReplicationMember,
    reading: Reading,
    peers: &[&str],
) -> Result<Observed, String> {
    let Reading {
        folder,
        db,
        errors,
        connections,
    } = reading;
    let mode = member_mode(&folder.folder_type)
        .ok_or_else(|| format!("unknown folder type `{}`", folder.folder_type))?;
    let connected = peers.iter().all(|p| connections.connected(p));
    let shared = peers.iter().all(|p| folder.shared_with(p));
    let state = member_state(&db);
    let errors: Vec<MemberError> = errors
        .errors
        .unwrap_or_default()
        .into_iter()
        .map(|e| MemberError {
            path: e.path,
            message: e.error,
        })
        .collect();
    let mut problems = Vec::new();
    if folder.paused {
        problems.push("folder paused".to_owned());
    }
    if !connected {
        problems.push("not connected to every member".to_owned());
    }
    if !shared {
        problems.push("not shared with every member".to_owned());
    }
    if state != MemberState::Idle {
        problems.push(format!("state {}", db.state));
    }
    if let Some(e) = db.error.as_deref().filter(|e| !e.is_empty()) {
        problems.push(e.to_owned());
    }
    if !errors.is_empty() {
        problems.push(format!("{} pull error(s)", errors.len()));
    }
    if db.need_bytes > 0 || db.need_items > 0 {
        problems.push(format!("behind by {} bytes", db.need_bytes));
    }
    if mode == MemberMode::SendReceive
        && db.global_bytes > 0
        && db.local_bytes * 100 < db.global_bytes
    {
        problems.push(format!(
            "sendreceive local nearly empty ({}B of {}B), deletion risk",
            db.local_bytes, db.global_bytes
        ));
    }
    Ok(Observed {
        status: MemberStatus {
            member,
            mode,
            connected,
            shared,
            state,
            state_since_ms: db
                .state_changed
                .as_deref()
                .and_then(|t| Timestamp::parse_rfc3339(t).ok())
                .map(|t| t.unix_millis()),
            errors,
        },
        problems,
    })
}

async fn connect_all(
    client: &Client,
    members: &[ReplicationMember],
) -> Result<Vec<Node>, StorageError> {
    let endpoints = node::registered()?;
    let mut nodes = Vec::with_capacity(members.len());
    for m in members {
        nodes.push(
            Node::connect(client, m, &endpoints)
                .await
                .map_err(StorageError::Transport)?,
        );
    }
    Ok(nodes)
}

fn peers<'a>(nodes: &'a [Node], me: &Node) -> Vec<&'a str> {
    nodes
        .iter()
        .filter(|n| n.device_id != me.device_id)
        .map(|n| n.device_id.as_str())
        .collect()
}

fn restart(client: &Client, node: &Node, folder: &str) -> Result<(), String> {
    let path = rest::folder_path(folder);
    node.send(client, "PATCH", &path, &Paused { paused: true })?;
    node.send(client, "PATCH", &path, &Paused { paused: false })
}

fn not_configured(node: &Node, folder: &str) -> String {
    format!("{}: folder '{folder}' not configured", node.name)
}

fn share_with_peers(client: &Client, node: &Node, peers: &[&Node]) -> Result<bool, String> {
    let devices: Vec<Device> = node.get(client, rest::DEVICES)?;
    let mut changed = false;
    for peer in peers {
        let path = rest::device_path(&peer.device_id);
        match devices.iter().find(|d| d.device_id == peer.device_id) {
            None => {
                let device = NewDevice {
                    device_id: &peer.device_id,
                    name: &peer.name,
                    addresses: ["dynamic"],
                    paused: false,
                };
                node.send(client, "PUT", &path, &device)?;
                changed = true;
            }
            Some(d) if d.paused => {
                node.send(client, "PATCH", &path, &Paused { paused: false })?;
                changed = true;
            }
            Some(_) => {}
        }
    }
    Ok(changed)
}

fn reconcile_node(
    client: &Client,
    node: &Node,
    folder: Folder,
    peers: &[&Node],
    mode: &ReplicationMode,
) -> Result<bool, String> {
    let mut changed = share_with_peers(client, node, peers)?;
    let want = folder_type(mode.expected_mode(&node.member));
    let mut devices = folder.devices;
    let before = devices.len();
    for peer in peers {
        if !devices.iter().any(|d| d.device_id == peer.device_id) {
            devices.push(FolderDevice {
                device_id: peer.device_id.clone(),
                ..FolderDevice::default()
            });
        }
    }
    if folder.folder_type != want || devices.len() != before {
        let share = FolderShare {
            folder_type: want,
            devices: &devices,
        };
        node.send(client, "PATCH", &rest::folder_path(&folder.id), &share)?;
        changed = true;
    }
    if folder.paused {
        node.send(
            client,
            "PATCH",
            &rest::folder_path(&folder.id),
            &Paused { paused: false },
        )?;
        changed = true;
    }
    Ok(changed)
}

fn repair_node(
    client: &Client,
    node: &Node,
    folder: &Folder,
    action: RepairAction,
) -> Result<bool, String> {
    match action {
        RepairAction::Rescan => {
            node.post(client, &rest::scan_path(&folder.id))?;
            Ok(true)
        }
        RepairAction::ClearErrors => {
            let errors: FolderErrors = node.get(client, &rest::folder_errors_path(&folder.id))?;
            if errors.errors.unwrap_or_default().is_empty() {
                return Ok(false);
            }
            restart(client, node, &folder.id)?;
            Ok(true)
        }
        RepairAction::RecreatePath => {
            let db: DbStatus = node.get(client, &rest::db_status_path(&folder.id))?;
            if !db.path_missing() {
                return Ok(false);
            }
            restart(client, node, &folder.id)?;
            Ok(true)
        }
    }
}

#[plugin_toolkit::derive::orca_async]
impl ReplicationStatusProvider for SyncthingReplication {
    fn name(&self) -> &str {
        self.provider
    }

    async fn status(
        &self,
        folder: &str,
        members: &[ReplicationMember],
    ) -> Result<ReplicationStatus, StorageError> {
        let client = Client::new();
        let endpoints = node::registered()?;
        let mut notes = Vec::new();
        let mut nodes = Vec::with_capacity(members.len());
        for m in members {
            match Node::connect(&client, m, &endpoints).await {
                Ok(n) => nodes.push(n),
                Err(e) => notes.push(e),
            }
        }
        let mut healthy = !members.is_empty() && notes.is_empty();
        if members.is_empty() {
            notes.push("no members in relationship".to_owned());
        }
        let mut statuses = Vec::with_capacity(nodes.len());
        for n in &nodes {
            let observed = Reading::take(&client, n, folder).and_then(|reading| {
                reading
                    .map(|r| observe(n.member.clone(), r, &peers(&nodes, n)))
                    .transpose()
            });
            match observed {
                Ok(Some(o)) => {
                    if o.problems.is_empty() {
                        notes.push(format!("{}: in sync", n.name));
                    } else {
                        healthy = false;
                        notes.push(format!("{}: {}", n.name, o.problems.join(", ")));
                    }
                    statuses.push(o.status);
                }
                Ok(None) => {
                    healthy = false;
                    notes.push(not_configured(n, folder));
                }
                Err(e) => {
                    healthy = false;
                    notes.push(format!("{}: {e}", n.name));
                }
            }
        }
        Ok(ReplicationStatus {
            provider: self.provider.to_owned(),
            healthy,
            last_sync_ms: None,
            detail: Some(format!("folder '{folder}': {}", notes.join("; "))),
            members: statuses,
        })
    }

    async fn reconcile(
        &self,
        folder: &str,
        members: &[ReplicationMember],
        mode: &ReplicationMode,
    ) -> Result<ReplicationChange, StorageError> {
        let client = Client::new();
        let nodes = connect_all(&client, members).await?;
        let mut changed = Vec::new();
        let mut notes = Vec::new();
        for n in &nodes {
            let peers: Vec<&Node> = nodes
                .iter()
                .filter(|p| p.device_id != n.device_id)
                .collect();
            let Some(f) = n.folder(&client, folder).map_err(StorageError::Transport)? else {
                notes.push(format!(
                    "{}; add it there with its local path",
                    not_configured(n, folder)
                ));
                continue;
            };
            if reconcile_node(&client, n, f, &peers, mode).map_err(StorageError::Transport)? {
                changed.push(n.name.clone());
            }
        }
        Ok(self.change(changed, &notes))
    }

    async fn repair(
        &self,
        folder: &str,
        members: &[ReplicationMember],
        action: RepairAction,
    ) -> Result<ReplicationChange, StorageError> {
        let client = Client::new();
        let nodes = connect_all(&client, members).await?;
        let mut changed = Vec::new();
        let mut notes = Vec::new();
        for n in &nodes {
            let Some(f) = n.folder(&client, folder).map_err(StorageError::Transport)? else {
                notes.push(not_configured(n, folder));
                continue;
            };
            if repair_node(&client, n, &f, action).map_err(StorageError::Transport)? {
                changed.push(n.name.clone());
            }
        }
        Ok(self.change(changed, &notes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plugin_toolkit::serde_json::from_str;

    const NODE_A: &str = "AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA";
    const NODE_B: &str = "BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB";

    fn reading(folder: &str, db: &str, errors: &str) -> Reading {
        let folders: Vec<Folder> =
            from_str(include_str!("../fixtures/config_folders.json")).unwrap();
        Reading {
            folder: folders.into_iter().find(|f| f.is(folder)).unwrap(),
            db: from_str(db).unwrap(),
            errors: from_str(errors).unwrap(),
            connections: from_str(include_str!("../fixtures/system_connections.json")).unwrap(),
        }
    }

    fn member(name: &str) -> ReplicationMember {
        ReplicationMember {
            endpoint: Some(name.into()),
            route: None,
        }
    }

    #[test]
    fn declares_provider_name() {
        assert_eq!(SyncthingReplication::new("syncthing").name(), "syncthing");
    }

    #[test]
    fn pull_errors_surface_with_their_paths() {
        let o = observe(
            member("node-a"),
            reading(
                "cxeas-5pc4g",
                include_str!("../fixtures/db_status_scanning.json"),
                include_str!("../fixtures/folder_errors.json"),
            ),
            &[NODE_B],
        )
        .unwrap();
        assert_eq!(o.status.mode, MemberMode::SendReceive);
        assert!(o.status.connected);
        assert!(o.status.shared);
        assert_eq!(o.status.state, MemberState::Scanning);
        assert_eq!(o.status.state_since_ms, Some(1_798_282_681_000));
        assert_eq!(
            o.status.errors,
            vec![
                MemberError {
                    path: "appdata/node-b/syncthing.tar.gz".into(),
                    message: "syncing: no connected device has the required version of this file"
                        .into(),
                },
                MemberError {
                    path: "flash-config/boot.tar.gz".into(),
                    message: "syncing: finishing: opening temp file: permission denied".into(),
                },
            ]
        );
        assert!(o.problems.iter().any(|p| p == "2 pull error(s)"));
    }

    #[test]
    fn missing_folder_path_reads_path_missing() {
        let o = observe(
            member("node-a"),
            reading(
                "downloads",
                include_str!("../fixtures/db_status_path_missing.json"),
                r#"{"folder":"downloads","errors":null}"#,
            ),
            &[NODE_B],
        )
        .unwrap();
        assert_eq!(o.status.state, MemberState::PathMissing);
        assert!(o.status.errors.is_empty());
        assert!(!o.problems.is_empty());
    }

    #[test]
    fn idle_shared_connected_member_has_no_problems() {
        let o = observe(
            member("node-a"),
            reading(
                "downloads",
                r#"{"state":"idle","stateChanged":"2026-12-28T09:16:48-07:00","error":"","needBytes":0,"localBytes":10,"globalBytes":10}"#,
                r#"{"folder":"downloads","errors":[]}"#,
            ),
            &[NODE_B],
        )
        .unwrap();
        assert_eq!(o.status.state, MemberState::Idle);
        assert!(o.problems.is_empty(), "{:?}", o.problems);
    }

    #[test]
    fn unknown_peer_is_neither_shared_nor_connected() {
        let o = observe(
            member("node-a"),
            reading(
                "isos",
                r#"{"state":"idle"}"#,
                r#"{"folder":"isos","errors":[]}"#,
            ),
            &[NODE_B, NODE_A],
        )
        .unwrap();
        assert!(!o.status.connected);
        assert_eq!(o.status.mode, MemberMode::ReceiveOnly);
    }

    #[test]
    fn modes_round_trip_through_folder_types() {
        for mode in [
            MemberMode::SendReceive,
            MemberMode::SendOnly,
            MemberMode::ReceiveOnly,
        ] {
            assert_eq!(member_mode(folder_type(mode)), Some(mode));
        }
        assert_eq!(member_mode("bogus"), None);
    }

    #[test]
    fn folder_share_patch_keeps_existing_devices() {
        let devices = [FolderDevice {
            device_id: NODE_B.into(),
            introduced_by: String::new(),
            encryption_password: "pw".into(),
        }];
        let body = plugin_toolkit::serde_json::to_string(&FolderShare {
            folder_type: "sendonly",
            devices: &devices,
        })
        .unwrap();
        assert_eq!(
            body,
            format!(
                r#"{{"type":"sendonly","devices":[{{"deviceID":"{NODE_B}","introducedBy":"","encryptionPassword":"pw"}}]}}"#
            )
        );
    }
}
