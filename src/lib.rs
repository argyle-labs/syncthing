
use plugin_toolkit::client::Client;
use plugin_toolkit::prelude::orca;
use plugin_toolkit::service::{
    BoxFuture, Routes, Runtime, ServiceBackend, ServiceError, ServiceStatus,
};

pub mod api;
pub mod diagnostics;
pub mod ignores;
pub mod instance;
pub mod node;
pub mod replication;
pub mod rest;
pub mod storage;
pub use diagnostics::SyncthingDiagnostics;
pub use replication::SyncthingReplication;
pub use storage::SyncthingStorage;

#[derive(Debug, Clone)]
pub struct SyncthingBackend {
    provider: &'static str,
}

impl SyncthingBackend {
    pub fn new(provider: &'static str) -> Self {
        Self { provider }
    }
}

#[orca::seam]
impl ServiceBackend for SyncthingBackend {
    fn provider(&self) -> &str {
        self.provider
    }

    fn runtimes(&self) -> Vec<Runtime> {
        vec![Runtime::Docker, Runtime::Podman, Runtime::Lxc, Runtime::Vm]
    }

    fn default_port(&self) -> u16 {
        8384
    }

    fn data_paths(&self) -> Vec<String> {
        vec!["/config".to_string()]
    }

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
            let target = api::resolve(instance).await;
            probe(&Client::new(), instance, base, target)
        })
    }
}

fn probe(
    client: &Client,
    instance: &str,
    health_base: &str,
    target: Result<api::SyncthingTarget, String>,
) -> Result<ServiceStatus, ServiceError> {
    let health: SyncthingHealth =
        api::get_json(client, instance, health_base, None, "/rest/noauth/health")
            .map_err(ServiceError::Other)?;
    let healthy = health.status.eq_ignore_ascii_case("ok");

    let detail = match target.and_then(|t| {
        api::get_json::<Version>(
            client,
            instance,
            &t.base,
            Some(t.key.expose_secret()),
            "/rest/system/version",
        )
    }) {
        Ok(v) => format!("{} ({})", health.status, v.version),
        Err(e) => format!("{} (version skipped: {e})", health.status),
    };

    Ok(ServiceStatus {
        healthy,
        detail,
        ..Default::default()
    })
}

#[derive(Debug, serde::Deserialize)]
struct SyncthingHealth {
    #[serde(default)]
    status: String,
}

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

    fn capture(
        seen: std::sync::Arc<std::sync::Mutex<Vec<plugin_toolkit::abi::HttpRequest>>>,
        body: impl FnOnce() -> Result<ServiceStatus, ServiceError>,
    ) -> Result<ServiceStatus, ServiceError> {
        let sink = Box::new(move |_cap: &str, op: &str| {
            let req: plugin_toolkit::abi::HttpRequest =
                plugin_toolkit::serde_json::from_str(op).map_err(|e| e.to_string())?;
            let reply = if req.url.ends_with("/rest/noauth/health") {
                r#"{"status":"OK"}"#
            } else {
                r#"{"version":"v1.27.0"}"#
            };
            seen.lock().unwrap().push(req);
            plugin_toolkit::serde_json::to_string(&plugin_toolkit::abi::HttpResponse {
                status: 200,
                headers: vec![],
                body: reply.as_bytes().to_vec(),
            })
            .map_err(|e| e.to_string())
        });
        plugin_toolkit::capsink::with_cap_sink(sink, body)
    }

    fn sends_key(req: &plugin_toolkit::abi::HttpRequest) -> bool {
        req.headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("x-api-key"))
    }

    #[test]
    fn key_goes_only_to_the_endpoint_base_never_the_service_route() {
        let seen = std::sync::Arc::default();
        let target = api::SyncthingTarget {
            base: "http://endpoint.test:8384".into(),
            key: plugin_toolkit::secrets::Secret::new("k".to_string()),
        };
        let st = capture(std::sync::Arc::clone(&seen), || {
            probe(
                &Client::new(),
                "svc",
                "http://service.test:8384",
                Ok(target),
            )
        })
        .unwrap();
        assert_eq!(st.detail, "OK (v1.27.0)");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for req in seen.iter() {
            if req.url.starts_with("http://service.test") {
                assert!(!sends_key(req), "key sent to service route: {}", req.url);
            } else {
                assert_eq!(req.url, "http://endpoint.test:8384/rest/system/version");
                assert!(sends_key(req));
            }
        }
    }

    #[test]
    fn unresolved_endpoint_skips_the_authenticated_call() {
        let seen = std::sync::Arc::default();
        let st = capture(std::sync::Arc::clone(&seen), || {
            probe(
                &Client::new(),
                "svc",
                "http://service.test:8384",
                Err("no endpoint 'x'".into()),
            )
        })
        .unwrap();
        assert!(st.healthy);
        assert_eq!(st.detail, "OK (version skipped: no endpoint 'x')");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(!sends_key(&seen[0]));
    }
}
