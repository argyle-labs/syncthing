use plugin_toolkit::client::Client;
use plugin_toolkit::route::Routes;
use plugin_toolkit::secrets::Secret;
use plugin_toolkit::storage::{ReplicationMember, StorageError};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::api;
use crate::rest::{self, Folder, SystemStatus};
use crate::tools::endpoint_db;

pub struct Registered {
    pub id: String,
    pub name: String,
    pub routes: Routes,
}

pub fn registered() -> Result<Vec<Registered>, StorageError> {
    let rows = endpoint_db::list_with_ids().map_err(|e| StorageError::Other(e.to_string()))?;
    Ok(rows
        .into_iter()
        .filter(|(_, row)| row.enabled)
        .map(|(id, row)| Registered {
            id,
            name: row.name,
            routes: row.routes,
        })
        .collect())
}

pub fn endpoint_name<'a>(
    member: &ReplicationMember,
    endpoints: &'a [Registered],
) -> Option<&'a str> {
    let by_endpoint = member
        .endpoint
        .as_deref()
        .and_then(|key| endpoints.iter().find(|e| e.name == key || e.id == key));
    let by_route = || {
        member.route.as_deref().and_then(|host| {
            endpoints
                .iter()
                .find(|e| e.routes.enabled().any(|r| r.value == host))
        })
    };
    by_endpoint.or_else(by_route).map(|e| e.name.as_str())
}

pub struct Node {
    pub member: ReplicationMember,
    pub name: String,
    pub device_id: String,
    base: String,
    key: Secret<String>,
}

impl Node {
    pub async fn connect(
        client: &Client,
        member: &ReplicationMember,
        endpoints: &[Registered],
    ) -> Result<Self, String> {
        let name = endpoint_name(member, endpoints)
            .ok_or_else(|| format!("{}: no registered syncthing endpoint", member.label()))?;
        Self::open(client, member.clone(), name).await
    }

    pub async fn open(
        client: &Client,
        member: ReplicationMember,
        name: &str,
    ) -> Result<Self, String> {
        let target = api::resolve(name).await?;
        let status: SystemStatus = api::get_json(
            client,
            name,
            &target.base,
            Some(target.key.expose_secret()),
            rest::SYSTEM_STATUS,
        )?;
        Ok(Self {
            member,
            name: name.to_owned(),
            device_id: status.my_id,
            base: target.base,
            key: target.key,
        })
    }

    pub fn get<T: DeserializeOwned>(&self, client: &Client, path: &str) -> Result<T, String> {
        api::get_json(
            client,
            &self.name,
            &self.base,
            Some(self.key.expose_secret()),
            path,
        )
    }

    pub fn send<B: Serialize>(
        &self,
        client: &Client,
        method: &str,
        path: &str,
        body: &B,
    ) -> Result<(), String> {
        api::send_json(
            client,
            method,
            &self.name,
            &self.base,
            self.key.expose_secret(),
            path,
            body,
        )
    }

    pub fn post(&self, client: &Client, path: &str) -> Result<(), String> {
        api::post(
            client,
            &self.name,
            &self.base,
            self.key.expose_secret(),
            path,
        )
    }

    pub fn folder(&self, client: &Client, folder: &str) -> Result<Option<Folder>, String> {
        let folders: Vec<Folder> = self.get(client, rest::FOLDERS)?;
        Ok(folders.into_iter().find(|f| f.is(folder)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plugin_toolkit::route::Route;

    fn endpoint(id: &str, name: &str, host: &str) -> Registered {
        let mut routes = Routes::new();
        routes.push(Route::mesh("lan_v4", host, Some(8384)));
        Registered {
            id: id.into(),
            name: name.into(),
            routes,
        }
    }

    fn member(endpoint: Option<&str>, route: Option<&str>) -> ReplicationMember {
        ReplicationMember {
            endpoint: endpoint.map(Into::into),
            route: route.map(Into::into),
        }
    }

    #[test]
    fn endpoint_resolves_by_name_or_id_before_route() {
        let eps = [
            endpoint("id-a", "node-a", "192.0.2.10"),
            endpoint("id-b", "node-b", "192.0.2.11"),
        ];
        assert_eq!(
            endpoint_name(&member(Some("node-a"), None), &eps),
            Some("node-a")
        );
        assert_eq!(
            endpoint_name(&member(Some("id-b"), None), &eps),
            Some("node-b")
        );
        assert_eq!(
            endpoint_name(&member(Some("node-a"), Some("192.0.2.11")), &eps),
            Some("node-a")
        );
    }

    #[test]
    fn route_matches_an_endpoint_route_and_is_never_a_name() {
        let eps = [endpoint("id-a", "node-a", "192.0.2.10")];
        assert_eq!(
            endpoint_name(&member(Some("gone"), Some("192.0.2.10")), &eps),
            Some("node-a")
        );
        assert_eq!(endpoint_name(&member(None, Some("node-a")), &eps), None);
        assert_eq!(endpoint_name(&member(None, Some("192.0.2.99")), &eps), None);
    }
}
