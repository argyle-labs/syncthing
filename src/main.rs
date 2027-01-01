plugin_toolkit::instrument::bootstrap!();
use plugin_toolkit::plugin::PluginServer;
use syncthing::{SyncthingBackend, SyncthingDiagnostics, SyncthingReplication, SyncthingStorage};

fn main() -> plugin_toolkit::anyhow::Result<()> {
    PluginServer::named("syncthing", plugin_toolkit::plugin_version!())
        .service(SyncthingBackend::new("syncthing"))
        .replication(SyncthingReplication::new("syncthing"))
        .storage(SyncthingStorage::new("syncthing"))
        .diagnostics(SyncthingDiagnostics)
        .instance_config::<syncthing::instance::SyncthingInstance>()
        .serve()
}
