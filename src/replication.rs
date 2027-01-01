use plugin_toolkit::prelude::orca;
use plugin_toolkit::client::Client;
use plugin_toolkit::storage::replication_status::ReplicationStatusProvider;
use plugin_toolkit::storage::{
    MemberError, MemberMode, MemberState, MemberStatus, RepairAction, ReplicationChange,
    ReplicationMember, ReplicationMode, ReplicationStatus, StorageError,
};
use plugin_toolkit::time::Timestamp;

use crate::node::{self, Node};
use crate::rest::{
    self, Completion, Connections, DbStatus, Device, Folder, FolderDevice, FolderErrors,
    FolderShare, FolderType, NewDevice, Paused,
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
    completions: Vec<(String, Completion)>,
}

impl Reading {
    fn take(
        client: &Client,
        node: &Node,
        folder: &str,
        peers: &[&str],
    ) -> Result<Option<Self>, String> {
        let Some(folder) = node.folder(client, folder)? else {
            return Ok(None);
        };
        let mut completions = Vec::with_capacity(peers.len());
        for peer in peers {
            let c = node.get(client, &rest::completion_path(&folder.id, peer))?;
            completions.push(((*peer).to_owned(), c));
        }
        Ok(Some(Self {
            db: node.get(client, &rest::db_status_path(&folder.id))?,
            errors: node.get(client, &rest::folder_errors_path(&folder.id))?,
            connections: node.get(client, rest::CONNECTIONS)?,
            completions,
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
        completions,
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
    let pull_errors = db
        .pull_errors
        .max(db.errors)
        .max(i64::try_from(errors.len()).unwrap_or(i64::MAX));
    if pull_errors > 0 {
        problems.push(format!("{pull_errors} pull error(s)"));
    }
    if db.need_bytes > 0 || db.need_total_items > 0 || db.need_deletes > 0 {
        problems.push(format!(
            "behind by {} item(s), {} deletion(s), {} bytes",
            db.need_total_items, db.need_deletes, db.need_bytes
        ));
    }
    if db.receive_only_total_items > 0 {
        problems.push(format!(
            "{} local change(s) held back by receive_only",
            db.receive_only_total_items
        ));
    }
    for (peer, c) in &completions {
        if !c.complete() {
            problems.push(format!(
                "peer {} incomplete here (remote state `{}`, {} item(s), {} deletion(s), {} bytes)",
                short(peer),
                c.remote_state,
                c.need_items,
                c.need_deletes,
                c.need_bytes
            ));
        }
    }
    if mode != MemberMode::ReceiveOnly
        && db.global_bytes > 0
        && db.local_bytes * 100 < db.global_bytes
    {
        problems.push(format!(
            "sending member nearly empty ({}B of {}B), deletion risk",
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

fn short(device: &str) -> &str {
    device.get(..7).unwrap_or(device)
}

fn sends(mode: MemberMode) -> bool {
    mode != MemberMode::ReceiveOnly
}

async fn connect_all(
    client: &Client,
    members: &[ReplicationMember],
) -> Result<Vec<Node>, StorageError> {
    let endpoints = node::registered()?;
    let mut nodes: Vec<Node> = Vec::with_capacity(members.len());
    for m in members {
        let n = Node::connect(client, m, &endpoints)
            .await
            .map_err(StorageError::Transport)?;
        if let Some(dup) = nodes.iter().find(|o| o.device_id == n.device_id) {
            return Err(StorageError::Other(format!(
                "members `{}` and `{}` resolve to the same syncthing device",
                dup.member.label(),
                m.label()
            )));
        }
        nodes.push(n);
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

fn restart(client: &Client, node: &Node, folder: &Folder, folder_type: &str) -> Result<(), String> {
    let path = rest::folder_path(&folder.id);
    node.send(
        client,
        "PATCH",
        &path,
        &FolderType {
            folder_type,
            paused: true,
        },
    )?;
    node.send(client, "PATCH", &path, &Paused { paused: false })
        .map_err(|e| format!("{e}; folder '{}' left paused on {}", folder.id, node.name))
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

fn staged_mode(
    current: MemberMode,
    want: MemberMode,
    paused: bool,
    shared_all: bool,
) -> MemberMode {
    if sends(want) && (paused || !shared_all || !sends(current)) {
        MemberMode::ReceiveOnly
    } else {
        want
    }
}

enum Grant {
    Granted,
    Held(String),
}

fn stage_node(
    client: &Client,
    node: &Node,
    folder: Folder,
    peers: &[&Node],
    want: MemberMode,
) -> Result<(bool, Option<MemberMode>), String> {
    let current = member_mode(&folder.folder_type)
        .ok_or_else(|| format!("unknown folder type `{}`", folder.folder_type))?;
    let shared_all = peers.iter().all(|p| folder.shared_with(&p.device_id));
    let staged = staged_mode(current, want, folder.paused, shared_all);
    let mut changed = share_with_peers(client, node, peers)?;
    let mut devices = folder.devices;
    for peer in peers {
        if !devices.iter().any(|d| d.device_id == peer.device_id) {
            devices.push(FolderDevice {
                device_id: peer.device_id.clone(),
                ..FolderDevice::default()
            });
        }
    }
    if current != staged || !shared_all || folder.paused {
        let share = FolderShare {
            folder_type: folder_type(staged),
            devices: &devices,
            paused: false,
        };
        node.send(client, "PATCH", &rest::folder_path(&folder.id), &share)?;
        changed = true;
    }
    Ok((changed, (staged != want).then_some(want)))
}

fn grant(
    client: &Client,
    node: &Node,
    folder: &str,
    peers: &[&str],
    want: MemberMode,
) -> Result<Grant, String> {
    let Some(reading) = Reading::take(client, node, folder, peers)? else {
        return Ok(Grant::Held("folder disappeared".to_owned()));
    };
    let id = reading.folder.id.clone();
    let observed = observe(node.member.clone(), reading, peers)?;
    if !observed.problems.is_empty() {
        return Ok(Grant::Held(observed.problems.join(", ")));
    }
    node.send(
        client,
        "PATCH",
        &rest::folder_path(&id),
        &FolderType {
            folder_type: folder_type(want),
            paused: false,
        },
    )?;
    Ok(Grant::Granted)
}

fn repair_node(
    client: &Client,
    node: &Node,
    folder: &Folder,
    action: RepairAction,
    notes: &mut Vec<String>,
) -> Result<bool, String> {
    match action {
        RepairAction::Rescan => {
            node.post(client, &rest::scan_path(&folder.id))?;
            Ok(true)
        }
        RepairAction::ClearErrors => {
            let db: DbStatus = node.get(client, &rest::db_status_path(&folder.id))?;
            if db.path_missing() {
                notes.push(format!(
                    "{}: folder path missing, left untouched; use recreate_path",
                    node.name
                ));
                return Ok(false);
            }
            let errors: FolderErrors = node.get(client, &rest::folder_errors_path(&folder.id))?;
            if errors.errors.as_ref().is_none_or(Vec::is_empty) {
                return Ok(false);
            }
            if !folder.ignore_perms && !errors.chmod_blocked().is_empty() {
                node.send(
                    client,
                    "PATCH",
                    &rest::folder_path(&folder.id),
                    &plugin_toolkit::serde_json::json!({ "ignorePerms": true }),
                )?;
                notes.push(format!("{}: ignorePerms turned on", node.name));
            }
            restart(client, node, folder, &folder.folder_type)?;
            Ok(true)
        }
        RepairAction::RecreatePath => {
            let db: DbStatus = node.get(client, &rest::db_status_path(&folder.id))?;
            if !db.path_missing() {
                return Ok(false);
            }
            if folder.folder_type == rest::RECEIVE_ENCRYPTED {
                restart(client, node, folder, rest::RECEIVE_ENCRYPTED)?;
                return Ok(true);
            }
            restart(client, node, folder, folder_type(MemberMode::ReceiveOnly))?;
            if folder.folder_type != folder_type(MemberMode::ReceiveOnly) {
                notes.push(format!(
                    "{}: path recreated receive_only (was {}); reconcile restores the declared mode once it is in sync",
                    node.name, folder.folder_type
                ));
            }
            Ok(true)
        }
    }
}

#[orca::seam]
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
        let mut nodes: Vec<Node> = Vec::with_capacity(members.len());
        for m in members {
            match Node::connect(&client, m, &endpoints).await {
                Ok(n) if nodes.iter().any(|o| o.device_id == n.device_id) => notes.push(format!(
                    "{}: resolves to the same syncthing device as another member",
                    m.label()
                )),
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
            let peers = peers(&nodes, n);
            let observed = Reading::take(&client, n, folder, &peers).and_then(|reading| {
                reading
                    .map(|r| observe(n.member.clone(), r, &peers))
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
        let mut failures = Vec::new();
        let mut owed = Vec::new();
        for n in &nodes {
            let peers: Vec<&Node> = nodes
                .iter()
                .filter(|p| p.device_id != n.device_id)
                .collect();
            let f = match n.folder(&client, folder) {
                Ok(Some(f)) => f,
                Ok(None) => {
                    notes.push(format!(
                        "{}; add it there with its local path",
                        not_configured(n, folder)
                    ));
                    continue;
                }
                Err(e) => {
                    failures.push(format!("{}: {e}", n.name));
                    continue;
                }
            };
            if f.folder_type == rest::RECEIVE_ENCRYPTED {
                notes.push(format!(
                    "{}: folder is receive-encrypted (untrusted), left untouched",
                    n.name
                ));
                continue;
            }
            match stage_node(&client, n, f, &peers, mode.expected_mode(&n.member)) {
                Ok((did, want)) => {
                    if did {
                        changed.push(n.name.clone());
                    }
                    if let Some(want) = want {
                        owed.push((n, want));
                    }
                }
                Err(e) => failures.push(format!("{}: {e}", n.name)),
            }
        }
        for (n, want) in owed {
            match grant(&client, n, folder, &peers(&nodes, n), want) {
                Ok(Grant::Granted) => {
                    if !changed.contains(&n.name) {
                        changed.push(n.name.clone());
                    }
                }
                Ok(Grant::Held(why)) => notes.push(format!(
                    "{}: held receive_only, {:?} granted once in sync ({why}); re-run reconcile",
                    n.name, want
                )),
                Err(e) => failures.push(format!("{}: {e}", n.name)),
            }
        }
        if !failures.is_empty() {
            return Err(StorageError::Transport(format!(
                "reconcile failed on {}; changed [{}]; every member is left receive_only or in its prior mode",
                failures.join("; "),
                changed.join(", ")
            )));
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
        let mut failures = Vec::new();
        for n in &nodes {
            let f = match n.folder(&client, folder) {
                Ok(Some(f)) => f,
                Ok(None) => {
                    notes.push(not_configured(n, folder));
                    continue;
                }
                Err(e) => {
                    failures.push(format!("{}: {e}", n.name));
                    continue;
                }
            };
            match repair_node(&client, n, &f, action, &mut notes) {
                Ok(true) => changed.push(n.name.clone()),
                Ok(false) => {}
                Err(e) => failures.push(format!("{}: {e}", n.name)),
            }
        }
        if !failures.is_empty() {
            return Err(StorageError::Transport(format!(
                "repair failed on {}; changed [{}]",
                failures.join("; "),
                changed.join(", ")
            )));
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
            completions: vec![(NODE_B.to_owned(), complete())],
        }
    }

    fn complete() -> Completion {
        from_str(r#"{"remoteState":"valid","needBytes":0,"needItems":0,"needDeletes":0}"#).unwrap()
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
        assert!(o.problems.iter().any(|p| p == "66 pull error(s)"));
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
            paused: false,
        })
        .unwrap();
        assert_eq!(
            body,
            format!(
                r#"{{"type":"sendonly","devices":[{{"deviceID":"{NODE_B}","introducedBy":"","encryptionPassword":"pw"}}],"paused":false}}"#
            )
        );
    }

    const IDLE: &str = r#"{"state":"idle","localBytes":10,"globalBytes":10}"#;
    const NO_ERRORS: &str = r#"{"folder":"downloads","errors":[]}"#;

    #[test]
    fn pending_deletions_alone_are_unhealthy() {
        let o = observe(
            member("node-a"),
            reading(
                "downloads",
                r#"{"state":"idle","needDeletes":3,"localBytes":10,"globalBytes":10}"#,
                NO_ERRORS,
            ),
            &[NODE_B],
        )
        .unwrap();
        assert!(
            o.problems.iter().any(|p| p.contains("3 deletion(s)")),
            "{:?}",
            o.problems
        );
    }

    #[test]
    fn pending_items_read_from_need_total_items() {
        let o = observe(
            member("node-a"),
            reading(
                "downloads",
                r#"{"state":"idle","needTotalItems":2,"localBytes":10,"globalBytes":10}"#,
                NO_ERRORS,
            ),
            &[NODE_B],
        )
        .unwrap();
        assert!(!o.problems.is_empty());
    }

    #[test]
    fn receive_only_local_changes_are_unhealthy() {
        let o = observe(
            member("node-a"),
            reading(
                "downloads",
                r#"{"state":"idle","receiveOnlyTotalItems":4,"localBytes":10,"globalBytes":10}"#,
                NO_ERRORS,
            ),
            &[NODE_B],
        )
        .unwrap();
        assert!(o.problems.iter().any(|p| p.contains("receive_only")));
    }

    #[test]
    fn incomplete_peer_is_unhealthy() {
        let mut r = reading("downloads", IDLE, NO_ERRORS);
        r.completions = vec![(
            NODE_B.to_owned(),
            from_str(r#"{"remoteState":"valid","needBytes":0,"needItems":0,"needDeletes":5}"#)
                .unwrap(),
        )];
        let o = observe(member("node-a"), r, &[NODE_B]).unwrap();
        assert!(o.problems.iter().any(|p| p.starts_with("peer BBBBBBB")));
        let mut r = reading("downloads", IDLE, NO_ERRORS);
        r.completions = vec![(
            NODE_B.to_owned(),
            from_str(r#"{"remoteState":"unknown"}"#).unwrap(),
        )];
        assert!(!observe(member("node-a"), r, &[NODE_B])
            .unwrap()
            .problems
            .is_empty());
    }

    #[test]
    fn granting_send_is_always_staged_receive_only() {
        use MemberMode::{ReceiveOnly, SendOnly, SendReceive};
        assert_eq!(
            staged_mode(ReceiveOnly, SendReceive, false, true),
            ReceiveOnly
        );
        assert_eq!(staged_mode(ReceiveOnly, SendOnly, false, true), ReceiveOnly);
        assert_eq!(
            staged_mode(SendReceive, SendReceive, true, true),
            ReceiveOnly
        );
        assert_eq!(
            staged_mode(SendReceive, SendReceive, false, false),
            ReceiveOnly
        );
        assert_eq!(
            staged_mode(SendReceive, SendReceive, false, true),
            SendReceive
        );
        assert_eq!(staged_mode(SendOnly, SendReceive, false, true), SendReceive);
        assert_eq!(
            staged_mode(SendReceive, ReceiveOnly, true, false),
            ReceiveOnly
        );
    }

    #[test]
    fn restart_body_sets_type_and_pause_together() {
        let body = plugin_toolkit::serde_json::to_string(&FolderType {
            folder_type: "receiveonly",
            paused: true,
        })
        .unwrap();
        assert_eq!(body, r#"{"type":"receiveonly","paused":true}"#);
    }
}
