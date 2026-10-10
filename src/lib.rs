//! syncthing service backend — Syncthing file synchronization.
//!
//! Implements `ServiceBackend` so the generic `service.*` tools
//! (deploy/backup/restore/configure/status/connect/sync) drive syncthing. No
//! `#[orca_tool]`s — the only orca dep is `plugin-toolkit`. Modeled on the
//! nfs StorageBackend. See orca/docs/PLUGIN-PROGRAM.md.
//!
//! The plugin also registers a [`SyncthingReplication`] over the `replication`
//! domain: the *observed* health side of an orca `storage.replication`
//! relationship that the mount-converge failover gate consults. Both backends
//! are advertised from one `[[bin]]` — registered as typed facets in `main.rs`.
#![allow(clippy::disallowed_types)]

use plugin_toolkit::client::Client;
use plugin_toolkit::service::{
    BoxFuture, Mount, Routes, Runtime, ServiceBackend, ServiceCapability, ServiceError,
    ServiceStatus, WorkloadSpec,
};

/// Host ports: the GUI from the primary route, sync and local discovery from
/// routes of kind `sync` / `discovery` when present, else Syncthing's defaults.
fn workload_ports(routes: &Routes) -> Vec<String> {
    let host = |kind: &str, default: u16| {
        routes
            .find_kind(kind)
            .and_then(|r| r.port)
            .unwrap_or(default)
    };
    let sync = host("sync", 22000);
    let disc = host("discovery", 21027);
    vec![
        format!("{}:8384", routes.publish_port(api::DEFAULT_PORT)),
        format!("{sync}:22000/tcp"),
        format!("{sync}:22000/udp"),
        format!("{disc}:21027/udp"),
    ]
}

/// Official image; its data directory holds config, identity and the index.
const IMAGE: &str = "docker.io/syncthing/syncthing:1";
const DATA_DIR: &str = "/var/syncthing";

pub mod api;
pub mod execute;
pub mod health;
pub mod ignores;
pub mod index;
pub mod replication;
pub mod tools;
pub use replication::SyncthingReplication;

// The service + replication backends are registered as typed facets on the
// `Plugin` builder in `main.rs`; the builder emits the `backends()` payload and
// the wire dispatch for both. This crate hand-writes no op-string routing.

/// syncthing backend. Holds only the provider name; per-instance endpoint/creds
/// come from the instance id and `Routes` the generic `service.*` tools hand each op.
#[derive(Debug, Clone)]
pub struct SyncthingBackend {
    provider: &'static str,
}

impl SyncthingBackend {
    pub fn new(provider: &'static str) -> Self {
        Self { provider }
    }
}

impl ServiceBackend for SyncthingBackend {
    fn provider(&self) -> &str {
        self.provider
    }

    /// Runtimes syncthing can be placed on. `service.deploy` hands the
    /// `workload_spec` below to a matching deploy target — this backend never
    /// drives pct/docker itself (that mechanic lives in the deploy-target domain).
    fn runtimes(&self) -> Vec<Runtime> {
        vec![Runtime::Docker, Runtime::Podman, Runtime::Lxc, Runtime::Vm]
    }

    fn capabilities(&self) -> Vec<ServiceCapability> {
        vec![
            ServiceCapability::Deploy,
            ServiceCapability::Backup,
            ServiceCapability::Restore,
            ServiceCapability::Configure,
            ServiceCapability::Status,
        ]
    }

    fn default_port(&self) -> u16 {
        8384
    }

    /// In-workload paths holding config/data. This is ALL syncthing declares for
    /// backup — the generic pluggable backup (tar for containers/LXC, PBS for
    /// Proxmox guests when available) snapshots these. No backup/restore code
    /// here; those are inherited from ServiceBackend's defaults.
    fn data_paths(&self) -> Vec<String> {
        vec![DATA_DIR.to_string()]
    }

    /// Shared folders are per-install and merged by the deploy target. The
    /// spec has no restart-policy field, so surviving a host reboot
    /// (`unless-stopped`) is the deploy target's default to apply.
    fn workload_spec<'a>(
        &'a self,
        runtime: Runtime,
        instance: &'a str,
        routes: &'a Routes,
    ) -> BoxFuture<'a, Result<WorkloadSpec, ServiceError>> {
        Box::pin(async move {
            match runtime {
                Runtime::Docker | Runtime::Podman => Ok(WorkloadSpec {
                    name: instance.to_string(),
                    image: Some(IMAGE.to_string()),
                    env: Vec::new(),
                    mounts: vec![Mount::bind(format!("{instance}-data"), DATA_DIR)],
                    ports: workload_ports(routes),
                }),
                Runtime::Lxc | Runtime::Vm => Err(ServiceError::unimplemented(
                    "syncthing.workload_spec (lxc/vm)",
                )),
            }
        })
    }

    fn configure<'a>(
        &'a self,
        _instance: &'a str,
        _routes: &'a Routes,
        _config: &'a str,
    ) -> BoxFuture<'a, Result<(), ServiceError>> {
        // TODO: apply syncthing-specific config idempotently.
        Box::pin(async move { Err(ServiceError::unimplemented("syncthing.configure")) })
    }

    /// Liveness + version for one instance.
    ///
    /// Probes `/rest/noauth/health`, which needs **no** API key — so an instance
    /// whose key is not in the secret store still reports honest liveness rather
    /// than erroring. When a key *is* configured the version is added as detail;
    /// its absence degrades detail, never health.
    ///
    /// The URL comes from the instance's `routes` via [`Routes::primary_url`]
    /// (orca has no scalar `base_url` — reachability is the ordered route set).
    /// An instance with no URL-addressable route is an unknown, not a false
    /// negative, so it is reported as an error rather than as "unhealthy".
    fn status<'a>(
        &'a self,
        instance: &'a str,
        routes: &'a Routes,
    ) -> BoxFuture<'a, Result<ServiceStatus, ServiceError>> {
        Box::pin(async move {
            let base = routes.primary_url();
            let base = base.trim_end_matches('/');
            if base.is_empty() {
                return Err(ServiceError::Other(format!(
                    "syncthing instance '{}' has no URL-addressable route; \
                     add one with `service.connect --route`",
                    instance
                )));
            }

            let client = Client::new();
            let health: Health = api::get_json(&client, base, None, "/rest/noauth/health")
                .map_err(ServiceError::Other)?;
            let healthy = health.status.eq_ignore_ascii_case("ok");

            // Version is best-effort detail: it needs the API key, and a missing
            // key must not turn a live instance into an unhealthy one.
            let detail = match api::api_key_opt(instance).and_then(|k| {
                api::get_json::<Version>(&client, base, Some(&k), "/rest/system/version").ok()
            }) {
                Some(v) => format!("{} ({})", health.status, v.version),
                None => format!("{} (version needs an API key)", health.status),
            };

            Ok(ServiceStatus {
                healthy,
                detail,
                ..Default::default()
            })
        })
    }
}

// ── Syncthing REST response shapes (only the fields `status` reads) ───────────

/// `/rest/noauth/health` — `{"status":"OK"}`. Unauthenticated by design.
#[derive(Debug, serde::Deserialize)]
struct Health {
    #[serde(default)]
    status: String,
}

/// `/rest/system/version` — requires the API key.
#[derive(Debug, serde::Deserialize)]
struct Version {
    #[serde(default)]
    version: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declares_provider() {
        let b = SyncthingBackend::new("syncthing");
        assert_eq!(b.provider(), "syncthing");
    }

    #[tokio::test]
    async fn docker_workload_persists_data_and_publishes_sync_ports() {
        let b = SyncthingBackend::new("syncthing");
        let spec = b
            .workload_spec(Runtime::Docker, "st", &Routes::default())
            .await
            .unwrap();
        assert_eq!(spec.image.as_deref(), Some(IMAGE));
        assert_eq!(spec.mounts[0].target, DATA_DIR);
        assert!(spec.ports.iter().any(|p| p == "22000:22000/tcp"));
        assert!(spec.ports.iter().any(|p| p.ends_with(":8384")));
        assert!(b
            .workload_spec(Runtime::Lxc, "st", &Routes::default())
            .await
            .is_err());
    }

    #[test]
    fn host_ports_come_from_routes() {
        use plugin_toolkit::route::Route;
        let mut routes = Routes::new();
        routes.push(Route::new("lan", "http", "10.0.0.5", Some(18384)));
        routes.push(Route::mesh("sync", "10.0.0.5", Some(22001)));
        let p = workload_ports(&routes);
        assert_eq!(
            p[0],
            format!("{}:8384", routes.publish_port(api::DEFAULT_PORT))
        );
        assert!(p.contains(&"22001:22000/tcp".to_string()));
        assert!(p.contains(&"21027:21027/udp".to_string()));
        assert_eq!(SyncthingBackend::new("s").data_paths(), vec![DATA_DIR]);
    }
}
