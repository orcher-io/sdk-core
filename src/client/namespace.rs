//! Client for creating, listing, updating, and deleting ORCHER namespaces.

use crate::client::connection::{ClientChannel, Connection};

use crate::error::{Error, Result};
use crate::types::{Namespace, NamespaceSettings};
use orcher_proto::orcher::v1::{
    namespace_service_client::NamespaceServiceClient, CreateNamespaceRequest,
    DeleteNamespaceRequest, DeprecateNamespaceRequest, GetNamespaceRequest, ListNamespacesRequest,
    UpdateNamespaceRequest,
};

/// Client for managing ORCHER namespaces.
///
/// A call the engine refuses fails with its status ([`Error::Status`]), so
/// a caller can tell a namespace that already exists from credentials the
/// engine does not accept. A reply without a namespace fails with
/// [`Error::Internal`].
#[derive(Clone)]
pub struct NamespaceClient {
    client: NamespaceServiceClient<ClientChannel>,
}

impl NamespaceClient {
    /// A client on `connection`.
    pub(crate) fn new(connection: &Connection) -> Self {
        Self {
            client: NamespaceServiceClient::new(connection.authenticated()),
        }
    }

    /// Creates a namespace that keeps ended runs `retention_period_days`
    /// days; 0 or less: the engine's own period.
    pub async fn create_namespace(
        &self,
        name: impl Into<String>,
        retention_period_days: i32,
    ) -> Result<Namespace> {
        self.create(CreateNamespaceRequest {
            name: name.into(),
            retention_period_days,
            retention_days: (retention_period_days > 0).then_some(retention_period_days),
            ..Default::default()
        })
        .await
    }

    /// Creates a namespace with `settings`.
    pub async fn create_namespace_with(
        &self,
        name: impl Into<String>,
        settings: NamespaceSettings,
    ) -> Result<Namespace> {
        self.create(CreateNamespaceRequest {
            name: name.into(),
            description: settings.description.unwrap_or_default(),
            owner_email: settings.owner_email.unwrap_or_default(),
            retention_days: settings.retention_days,
            ..Default::default()
        })
        .await
    }

    /// Sends a creation as it is.
    pub(crate) async fn create(&self, request: CreateNamespaceRequest) -> Result<Namespace> {
        let response = self
            .client
            .clone()
            .create_namespace(request)
            .await
            .map_err(crate::wire::status::error)?;

        response
            .into_inner()
            .namespace
            .map(crate::wire::client::namespace)
            .ok_or_else(|| Error::internal("Empty response from CreateNamespace".to_string()))
    }

    /// Creates a namespace with a description and owner as well as a
    /// retention period, in days; 0 or less: the engine's own period.
    pub async fn create_namespace_with_options(
        &self,
        name: impl Into<String>,
        description: impl Into<String>,
        retention_period_days: i32,
        owner_email: impl Into<String>,
    ) -> Result<Namespace> {
        self.create(CreateNamespaceRequest {
            name: name.into(),
            description: description.into(),
            retention_period_days,
            retention_days: (retention_period_days > 0).then_some(retention_period_days),
            owner_email: owner_email.into(),
            ..Default::default()
        })
        .await
    }

    /// Returns the namespace with the given name.
    pub async fn get_namespace(&self, name: impl Into<String>) -> Result<Namespace> {
        let mut client = self.client.clone();
        let response = client
            .get_namespace(GetNamespaceRequest {
                name: name.into(),
                ..Default::default()
            })
            .await
            .map_err(crate::wire::status::error)?;

        response
            .into_inner()
            .namespace
            .map(crate::wire::client::namespace)
            .ok_or_else(|| Error::internal("Empty response from GetNamespace".to_string()))
    }

    /// Lists one page of namespaces.
    ///
    /// Returns the page together with the total number of namespaces.
    pub async fn list_namespaces(
        &self,
        page_size: i32,
        page_offset: i32,
    ) -> Result<(Vec<Namespace>, i64)> {
        let mut client = self.client.clone();
        let response = client
            .list_namespaces(ListNamespacesRequest {
                page_size,
                page_offset,
                ..Default::default()
            })
            .await
            .map_err(crate::wire::status::error)?;

        let inner = response.into_inner();
        Ok((
            inner
                .namespaces
                .into_iter()
                .map(crate::wire::client::namespace)
                .collect(),
            inner.total_count,
        ))
    }

    /// Updates a namespace's description, owner, and retention period. An
    /// empty description or owner, or a retention period of 0, leaves that
    /// part as it is.
    pub async fn update_namespace(
        &self,
        name: impl Into<String>,
        description: impl Into<String>,
        owner_email: impl Into<String>,
        retention_period_days: i32,
    ) -> Result<Namespace> {
        self.update(UpdateNamespaceRequest {
            name: name.into(),
            description: description.into(),
            owner_email: owner_email.into(),
            retention_period_days,
            retention_days: (retention_period_days > 0).then_some(retention_period_days),
            ..Default::default()
        })
        .await
    }

    /// Changes what `settings` sets on a namespace, leaving the rest as it
    /// is. A retention period of 0 makes the namespace follow the engine's.
    pub async fn update_namespace_with(
        &self,
        name: impl Into<String>,
        settings: NamespaceSettings,
    ) -> Result<Namespace> {
        self.update(UpdateNamespaceRequest {
            name: name.into(),
            description: settings.description.unwrap_or_default(),
            owner_email: settings.owner_email.unwrap_or_default(),
            retention_days: settings.retention_days,
            ..Default::default()
        })
        .await
    }

    /// Sends an update as it is.
    pub(crate) async fn update(&self, request: UpdateNamespaceRequest) -> Result<Namespace> {
        let response = self
            .client
            .clone()
            .update_namespace(request)
            .await
            .map_err(crate::wire::status::error)?;

        response
            .into_inner()
            .namespace
            .map(crate::wire::client::namespace)
            .ok_or_else(|| Error::internal("Empty response from UpdateNamespace".to_string()))
    }

    /// Deprecates a namespace, so the server refuses to start further
    /// workflows in it.
    pub async fn deprecate_namespace(&self, name: impl Into<String>) -> Result<Namespace> {
        let mut client = self.client.clone();
        let response = client
            .deprecate_namespace(DeprecateNamespaceRequest {
                name: name.into(),
                ..Default::default()
            })
            .await
            .map_err(crate::wire::status::error)?;

        response
            .into_inner()
            .namespace
            .map(crate::wire::client::namespace)
            .ok_or_else(|| Error::internal("Empty response from DeprecateNamespace".to_string()))
    }

    /// Deletes a namespace.
    ///
    /// The deletion is soft: the server marks the namespace deleted rather
    /// than erasing it.
    pub async fn delete_namespace(&self, name: impl Into<String>) -> Result<()> {
        let mut client = self.client.clone();
        client
            .delete_namespace(DeleteNamespaceRequest {
                name: name.into(),
                ..Default::default()
            })
            .await
            .map_err(crate::wire::status::error)?;
        Ok(())
    }
}
