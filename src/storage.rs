use plugin_toolkit::prelude::orca;
use std::collections::{BTreeMap, BTreeSet};

use plugin_toolkit::client::Client;
use plugin_toolkit::storage::{
    MemberMode, ReplicationMember, Share, ShareAccess, ShareHealth, ShareKind, StorageBackend,
    StorageCapability, StorageError, StorageKind,
};

use crate::node::{self, Node};
use crate::replication::member_mode;
use crate::rest::{self, DbStatus, Device, Folder};

#[derive(Debug, Clone)]
pub struct SyncthingStorage {
    provider: &'static str,
}

impl SyncthingStorage {
    pub fn new(provider: &'static str) -> Self {
        Self { provider }
    }
}

#[derive(Default)]
struct Holding {
    paths: BTreeSet<String>,
    members: BTreeSet<String>,
    modes: Vec<Option<MemberMode>>,
    settled: Vec<bool>,
}

impl Holding {
    fn add(&mut self, folder: &Folder, devices: &[Device], db: Option<&DbStatus>) {
        self.paths.insert(folder.path.clone());
        self.members.extend(folder.devices.iter().map(|fd| {
            devices
                .iter()
                .find(|d| d.device_id == fd.device_id && !d.name.is_empty())
                .map_or_else(|| fd.device_id.clone(), |d| d.name.clone())
        }));
        let mode = member_mode(&folder.folder_type);
        if !self.modes.contains(&mode) {
            self.modes.push(mode);
        }
        self.settled
            .push(!folder.paused && db.is_some_and(DbStatus::settled));
    }

    fn share(self, id: String, every_endpoint_answered: bool) -> Share {
        let access = match self.modes.as_slice() {
            [Some(MemberMode::SendReceive)] => ShareAccess::ReadWrite,
            [Some(MemberMode::ReceiveOnly)] => ShareAccess::ReadOnly,
            _ => ShareAccess::Unknown,
        };
        let health = if self.settled.contains(&false) {
            ShareHealth::Degraded
        } else if every_endpoint_answered {
            ShareHealth::Healthy
        } else {
            ShareHealth::Unknown
        };
        let path = match self.paths.len() {
            1 => self.paths.into_iter().next(),
            _ => None,
        };
        Share {
            source: id.clone(),
            id,
            target: None,
            fstype: "syncthing".to_owned(),
            mounted: false,
            kind: ShareKind::Folder,
            path,
            members: self.members.into_iter().collect(),
            access,
            health,
        }
    }
}

fn read(client: &Client, node: &Node, held: &mut BTreeMap<String, Holding>) -> Result<(), String> {
    let folders: Vec<Folder> = node.get(client, rest::FOLDERS)?;
    let devices: Vec<Device> = node.get(client, rest::DEVICES)?;
    for folder in &folders {
        let db: Option<DbStatus> = node.get(client, &rest::db_status_path(&folder.id)).ok();
        held.entry(folder.id.clone())
            .or_default()
            .add(folder, &devices, db.as_ref());
    }
    Ok(())
}

#[orca::seam]
impl StorageBackend for SyncthingStorage {
    fn name(&self) -> &str {
        self.provider
    }

    fn kind(&self) -> StorageKind {
        StorageKind::DiskStorage
    }

    fn capabilities(&self) -> Vec<StorageCapability> {
        vec![StorageCapability::List]
    }

    fn endpoint(&self) -> String {
        self.provider.to_owned()
    }

    async fn list_shares(&self) -> Result<Vec<Share>, StorageError> {
        let client = Client::new();
        let mut held = BTreeMap::new();
        let mut every_endpoint_answered = true;
        for endpoint in node::registered()? {
            let member = ReplicationMember {
                endpoint: Some(endpoint.name.clone()),
                route: None,
            };
            let answered = match Node::open(&client, member, &endpoint.name).await {
                Ok(n) => read(&client, &n, &mut held),
                Err(e) => Err(e),
            };
            if let Err(e) = answered {
                plugin_toolkit::tracing::debug!(endpoint = %endpoint.name, error = %e, "syncthing endpoint did not answer");
                every_endpoint_answered = false;
            }
        }
        Ok(held
            .into_iter()
            .map(|(id, h)| h.share(id, every_endpoint_answered))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plugin_toolkit::serde_json::from_str;

    fn folders() -> Vec<Folder> {
        from_str(include_str!("../fixtures/config_folders.json")).unwrap()
    }

    fn devices() -> Vec<Device> {
        from_str(include_str!("../fixtures/config_devices.json")).unwrap()
    }

    fn holding(id: &str, db: &str) -> Holding {
        let folders = folders();
        let folder = folders.iter().find(|f| f.id == id).unwrap();
        let db: DbStatus = from_str(db).unwrap();
        let mut h = Holding::default();
        h.add(folder, &devices(), Some(&db));
        h
    }

    #[test]
    fn folder_lists_as_a_share_with_named_members() {
        let s = holding("downloads", r#"{"state":"idle"}"#).share("downloads".into(), true);
        assert_eq!(s.kind, ShareKind::Folder);
        assert_eq!(s.path.as_deref(), Some("/mnt/user/downloads"));
        assert_eq!(s.members, vec!["node-a", "node-b"]);
        assert_eq!(s.access, ShareAccess::ReadWrite);
        assert_eq!(s.health, ShareHealth::Healthy);
    }

    #[test]
    fn a_member_in_error_degrades_the_share() {
        let s = holding(
            "downloads",
            include_str!("../fixtures/db_status_path_missing.json"),
        )
        .share("downloads".into(), true);
        assert_eq!(s.health, ShareHealth::Degraded);
    }

    #[test]
    fn differing_paths_and_modes_are_not_guessed() {
        let folders = folders();
        let devices = devices();
        let idle: DbStatus = from_str(r#"{"state":"idle"}"#).unwrap();
        let mut h = Holding::default();
        for id in ["downloads", "isos"] {
            h.add(
                folders.iter().find(|f| f.id == id).unwrap(),
                &devices,
                Some(&idle),
            );
        }
        let s = h.share("x".into(), false);
        assert_eq!(s.path, None);
        assert_eq!(s.access, ShareAccess::Unknown);
        assert_eq!(s.health, ShareHealth::Unknown);
    }

    #[test]
    fn receive_only_folder_is_read_only() {
        let s = holding("isos", r#"{"state":"idle"}"#).share("isos".into(), true);
        assert_eq!(s.access, ShareAccess::ReadOnly);
        assert_eq!(s.members, vec!["node-a"]);
    }
}
