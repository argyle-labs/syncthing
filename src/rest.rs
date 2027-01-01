use std::collections::HashMap;

use serde::{Deserialize, Serialize};

pub fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            b => format!("%{b:02X}"),
        })
        .collect()
}

pub fn folder_path(folder: &str) -> String {
    format!("/rest/config/folders/{}", encode(folder))
}

pub fn device_path(device: &str) -> String {
    format!("/rest/config/devices/{}", encode(device))
}

pub fn db_status_path(folder: &str) -> String {
    format!("/rest/db/status?folder={}", encode(folder))
}

pub fn folder_errors_path(folder: &str) -> String {
    format!("/rest/folder/errors?folder={}", encode(folder))
}

pub fn completion_path(folder: &str, device: &str) -> String {
    format!(
        "/rest/db/completion?folder={}&device={}",
        encode(folder),
        encode(device)
    )
}

pub fn scan_path(folder: &str) -> String {
    format!("/rest/db/scan?folder={}", encode(folder))
}

pub const FOLDERS: &str = "/rest/config/folders";
pub const DEVICES: &str = "/rest/config/devices";
pub const CONNECTIONS: &str = "/rest/system/connections";
pub const SYSTEM_STATUS: &str = "/rest/system/status";
pub const RECEIVE_ENCRYPTED: &str = "receiveencrypted";
pub const PATH_MISSING: &str = "folder path missing";

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Folder {
    pub id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub path: String,
    #[serde(rename = "type", default)]
    pub folder_type: String,
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub ignore_perms: bool,
    #[serde(default)]
    pub devices: Vec<FolderDevice>,
}

impl Folder {
    pub fn is(&self, folder: &str) -> bool {
        self.id == folder || self.label == folder
    }

    pub fn shared_with(&self, device: &str) -> bool {
        self.devices.iter().any(|d| d.device_id == device)
    }
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FolderDevice {
    #[serde(rename = "deviceID")]
    pub device_id: String,
    #[serde(default)]
    pub introduced_by: String,
    #[serde(default)]
    pub encryption_password: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Device {
    #[serde(rename = "deviceID")]
    pub device_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NewDevice<'a> {
    #[serde(rename = "deviceID")]
    pub device_id: &'a str,
    pub name: &'a str,
    pub addresses: [&'a str; 1],
    pub paused: bool,
}

#[derive(Debug, Serialize)]
pub struct Paused {
    pub paused: bool,
}

#[derive(Debug, Serialize)]
pub struct FolderShare<'a> {
    #[serde(rename = "type")]
    pub folder_type: &'a str,
    pub devices: &'a [FolderDevice],
    pub paused: bool,
}

#[derive(Debug, Serialize)]
pub struct FolderType<'a> {
    #[serde(rename = "type")]
    pub folder_type: &'a str,
    pub paused: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Completion {
    #[serde(default)]
    pub remote_state: String,
    #[serde(default)]
    pub need_bytes: i64,
    #[serde(default)]
    pub need_items: i64,
    #[serde(default)]
    pub need_deletes: i64,
}

impl Completion {
    pub fn complete(&self) -> bool {
        self.remote_state == "valid"
            && self.need_bytes == 0
            && self.need_items == 0
            && self.need_deletes == 0
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DbStatus {
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub state_changed: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub errors: i64,
    #[serde(default)]
    pub pull_errors: i64,
    #[serde(default)]
    pub need_bytes: i64,
    #[serde(default)]
    pub need_total_items: i64,
    #[serde(default)]
    pub need_deletes: i64,
    #[serde(default)]
    pub receive_only_total_items: i64,
    #[serde(default)]
    pub local_bytes: i64,
    #[serde(default)]
    pub global_bytes: i64,
}

impl DbStatus {
    pub fn path_missing(&self) -> bool {
        self.error
            .as_deref()
            .is_some_and(|e| e.contains(PATH_MISSING))
    }

    pub fn settled(&self) -> bool {
        self.state == "idle"
            && self.error.as_deref().is_none_or(str::is_empty)
            && self.errors == 0
            && self.pull_errors == 0
            && self.in_sync()
    }

    pub fn in_sync(&self) -> bool {
        self.need_bytes == 0
            && self.need_total_items == 0
            && self.need_deletes == 0
            && self.receive_only_total_items == 0
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct FolderErrors {
    #[serde(default)]
    pub errors: Option<Vec<FolderError>>,
}

impl FolderErrors {
    pub fn chmod_blocked(self) -> Vec<String> {
        self.errors
            .unwrap_or_default()
            .into_iter()
            .filter(|e| {
                let msg = e.error.to_ascii_lowercase();
                (msg.contains("chmod") || msg.contains("setting permissions"))
                    && msg.contains("operation not permitted")
            })
            .map(|e| format!("{}: {}", e.path, e.error))
            .collect()
    }
}

#[derive(Debug, Deserialize)]
pub struct FolderError {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub error: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct Connections {
    #[serde(default)]
    pub connections: HashMap<String, Connection>,
}

impl Connections {
    pub fn connected(&self, device: &str) -> bool {
        self.connections.get(device).is_some_and(|c| c.connected)
    }
}

#[derive(Debug, Deserialize)]
pub struct Connection {
    #[serde(default)]
    pub connected: bool,
}

#[derive(Debug, Deserialize)]
pub struct SystemStatus {
    #[serde(rename = "myID")]
    pub my_id: String,
}
