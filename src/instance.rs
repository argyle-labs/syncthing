use plugin_toolkit::contract::config::OrcaEnv;
use plugin_toolkit::instances::{instances, InstanceConfig, PluginInstance};
use plugin_toolkit::route::Routes;
use plugin_toolkit::secrets::{get_required, Secret};
use plugin_toolkit::tool_manifest::minimal_ctx;
use serde::Deserialize;

pub const PLUGIN: &str = "syncthing";

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
pub struct SyncthingInstance {
    pub routes: Routes,
    #[serde(default)]
    pub insecure: bool,
    #[serde(default)]
    pub allow_plaintext: bool,
    #[serde(default)]
    pub pbs_folders: Vec<String>,
}

impl InstanceConfig for SyncthingInstance {
    const PLUGIN: &'static str = PLUGIN;
}

pub type Instance = PluginInstance<SyncthingInstance>;

pub fn enabled() -> Result<Vec<Instance>, String> {
    let mut ctx = minimal_ctx(OrcaEnv::default());
    ctx.set_plugin_principal(PLUGIN);
    let all = instances::<SyncthingInstance>(&ctx).map_err(|e| format!("{e:#}"))?;
    Ok(all.into_iter().filter(|i| i.enabled).collect())
}

pub fn named(name: &str) -> Result<Instance, String> {
    enabled()?
        .into_iter()
        .find(|i| i.name == name || i.id == name)
        .ok_or_else(|| format!("no enabled syncthing instance '{name}'"))
}

pub fn api_key(instance: &Instance) -> Result<Secret<String>, String> {
    let decl = instance
        .secrets
        .get("apikey")
        .ok_or_else(|| format!("syncthing instance '{}' has no `apikey` secret", instance.name))?;
    get_required(&decl.path.to_string()).map_err(|e| format!("syncthing instance '{}': {e}", instance.name))
}
