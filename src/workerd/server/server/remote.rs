// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! Bindings to a service or Durable Object namespace on another cluster instance.
//!
//! A remote binding names an instance by the cluster address it advertises (a slot's address
//! stays the same across in-place restarts) and a service there. Calls travel over the cluster
//! session the peer port serves (`ClusterNode`); the target instance runs them with its own
//! worker. A target equal to this instance's own advertised address resolves locally.
//!
//! A binding's target can be changed by `repointBinding` without reloading the Worker: requests
//! and stubs made later use the new target, while requests in flight, open WebSockets and
//! stubs made before keep the old one. A remote namespace's channel captures the target when the
//! stub is made (`DurableObjectNamespace.get()`), so an existing stub stays with its target.

use std::cell::RefCell;
use std::rc::Rc;
use std::rc::Weak;

use kj_rs::KjOwn;
use worker::Interface;
use worker::PromisedInterface;

use crate::Result;
use crate::actor::ActorNamespace;
use crate::actor::MovedHook;
use crate::bindings::RemoteNamespaceConfig;
use crate::bridge::ffi;
use crate::channels::ActorIdHandle;
use crate::channels::Channel;
use crate::channels::Frankenvalue;
use crate::channels::PendingToken;
use crate::channels::Persistent;
use crate::channels::RequestMetadata;
use crate::channels::TokenUsage;
use crate::channels::WorkerInterface;
use crate::config::Server;
use crate::config::Service;

/// The address of a remote binding's target has no live instance, or the connection to it failed.
/// Nothing ran on the target; the caller can repoint the binding and retry.
#[must_use]
pub fn remote_target_unavailable(description: &str) -> crate::Error {
    kj::failed!("jsg.Error: remote target unavailable: {description}")
        .with_details(vec![(ffi::remote_target_unavailable_detail_id(), vec![])])
}

/// The instance at a remote binding's target address is live but does not serve the bound
/// service or class. Nothing ran; the caller can repoint the binding and retry.
#[must_use]
pub fn remote_target_not_found(description: &str) -> crate::Error {
    kj::failed!("jsg.Error: remote target not found: {description}")
        .with_details(vec![(ffi::remote_target_not_found_detail_id(), vec![])])
}

/// Where a remote service binding points.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteServiceTarget {
    pub address: String,
    pub service: String,
}

/// Where a remote Durable Object namespace binding points, and which namespace it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteNamespaceTarget {
    pub address: String,
    pub service: String,
    pub class_name: String,
    /// The target namespace's uniqueKey; none for an ephemeral namespace.
    pub unique_key: Option<String>,
}

// =====================================================================================
// Services

/// A service entrypoint on another cluster instance, or locally when the target address is this
/// instance's own.
///
/// `entrypoint` and `props` come from the binding's config; only the target can change
/// (`repoint`).
pub struct RemoteServiceChannel {
    server: Weak<Server>,
    target: RefCell<RemoteServiceTarget>,
    /// `None` is the default entrypoint.
    entrypoint: Option<String>,
    props: Option<KjOwn<Frankenvalue>>,
    persistent: Persistent,
}

impl RemoteServiceChannel {
    pub fn new(
        server: Weak<Server>,
        target: RemoteServiceTarget,
        entrypoint: Option<String>,
        props: Option<KjOwn<Frankenvalue>>,
        persistent: Persistent,
    ) -> Rc<Self> {
        Rc::new(Self {
            server,
            target: RefCell::new(target),
            entrypoint,
            props,
            persistent,
        })
    }

    /// Points the binding at `service` on the instance advertising `address`.
    pub fn repoint(&self, address: String, service: String) {
        *self.target.borrow_mut() = RemoteServiceTarget { address, service };
    }

    /// The channel of the target on this instance, when the target address is this instance's
    /// own; `None` when the target is another instance.
    fn local_channel(
        &self,
        server: &Rc<Server>,
        target: &RemoteServiceTarget,
        entrypoint: Option<&str>,
        props: Option<KjOwn<Frankenvalue>>,
    ) -> Result<Option<Rc<dyn Channel>>> {
        let Some(cluster) = server.cluster() else {
            return Ok(None);
        };
        if target.address != cluster.own_address() {
            return Ok(None);
        }
        let Some(service) = server.graph().get(&target.service) else {
            return Err(remote_target_not_found(&format!(
                "service \"{}\" is not loaded on this instance",
                target.service
            )));
        };
        match &service {
            Service::Worker(worker) => {
                let props = props.unwrap_or_else(ffi::frankenvalue_new);
                let channel = worker
                    .entrypoint(entrypoint, Some(props), self.persistent)
                    .ok_or_else(|| {
                        kj::failed!(
                            "jsg.Error: Worker \"{}\" does not export an entrypoint named \"{}\"",
                            target.service,
                            entrypoint.unwrap_or("(default)")
                        )
                    })?;
                Ok(Some(channel))
            }
            service => {
                if let Some(entrypoint) = entrypoint {
                    return Err(kj::failed!(
                        "jsg.Error: Service \"{}\" is not a Worker, so has no named entrypoint \
                         \"{entrypoint}\"",
                        target.service
                    ));
                }
                let channel = match props {
                    Some(props) if !ffi::frankenvalue_is_empty(&props) => {
                        service.channel().for_props(props, self.persistent)?
                    }
                    _ => service.channel(),
                };
                Ok(Some(channel))
            }
        }
    }
}

impl Channel for RemoteServiceChannel {
    fn start_request(
        &self,
        mut metadata: KjOwn<RequestMetadata>,
    ) -> Result<KjOwn<WorkerInterface>> {
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
        let target = self.target.borrow().clone();
        let entrypoint = self.entrypoint.clone();
        let local_props = self.props.as_deref().map(ffi::frankenvalue_clone);
        if let Some(channel) =
            self.local_channel(&server, &target, entrypoint.as_deref(), local_props)?
        {
            return channel.start_request(metadata);
        }
        let props = self.props.as_deref().map(ffi::frankenvalue_clone);
        ffi::request_metadata_set_from_persistent_stub(metadata.as_mut(), self.persistent);
        let server = Rc::downgrade(&server);
        let persistent = self.persistent;
        Ok(PromisedInterface::new(async move {
            let server = server
                .upgrade()
                .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
            let cluster = server
                .cluster()
                .cloned()
                .ok_or_else(|| remote_target_unavailable("this instance is not in a cluster"))?;
            let node = cluster
                .node_for_address(&target.address)
                .await
                .ok_or_else(|| {
                    remote_target_unavailable(&format!(
                        "no live cluster instance advertises {}",
                        target.address
                    ))
                })?;
            let connection = cluster
                .connection(&node, &target.address)
                .await
                .map_err(|e| remote_target_unavailable(&format!("{}: {e}", target.address)))?;
            if connection.is_down() {
                return Err(remote_target_unavailable(&format!(
                    "the connection to {} was lost",
                    target.address
                )));
            }
            let client = Rc::new(ffi::rpc_client_peer_entrypoint(
                &connection.client,
                &target.service,
                entrypoint.as_deref().into(),
                props.as_deref().into(),
                persistent,
            )?);
            let interface = ffi::rpc_client_start_request(&client, metadata);
            Ok::<_, crate::Error>(crate::channels::attach(interface, client))
        })
        .into_kj())
    }

    fn token(&self, usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
        let target = self.target.borrow().clone();
        Ok(ffi::factory_encode_subrequest_token(
            server.factory().raw(),
            &target.service,
            self.entrypoint.as_deref().into(),
            self.props.as_deref().into(),
            self.persistent,
            usage,
            Some(target.address.as_str()).into(),
        )?)
    }
}

// =====================================================================================
// Durable Object namespaces

/// A Durable Object namespace of another cluster instance, or locally when the target address is
/// this instance's own.
///
/// It never claims objects itself: requests go to the target namespace, whose leader runs the
/// object.
pub struct RemoteNamespace {
    server: Weak<Server>,
    target: RefCell<RemoteNamespaceTarget>,
    /// The target namespace's description, once resolved (on first use for a binding's
    /// namespace). A binding's uniqueKey, once known, stays fixed across `repoint`.
    config: RefCell<Option<RemoteNamespaceConfig>>,
    /// Whether requests route to each object's leader directly, skipping the bound member
    /// (`RemoteActorChannel::start_request`). A binding's namespace does; channels restored from
    /// a token keep the bound address.
    direct_route: bool,
}

impl RemoteNamespace {
    /// A namespace whose target is already described: one made from a channel token.
    pub fn new(server: Weak<Server>, target: RemoteNamespaceTarget) -> Rc<Self> {
        let config = target
            .unique_key
            .as_ref()
            .map(|unique_key| RemoteNamespaceConfig::Durable {
                unique_key: unique_key.clone(),
            });
        Rc::new(Self {
            server,
            target: RefCell::new(target),
            config: RefCell::new(config),
            direct_route: false,
        })
    }

    /// A binding's namespace, whose target's description is resolved on first use.
    pub fn new_lazy(server: Weak<Server>, target: RemoteNamespaceTarget) -> Rc<Self> {
        Rc::new(Self {
            server,
            target: RefCell::new(target),
            config: RefCell::new(None),
            direct_route: true,
        })
    }

    pub fn is_resolved(&self) -> bool {
        self.config.borrow().is_some()
    }

    pub fn config(&self) -> Option<RemoteNamespaceConfig> {
        self.config.borrow().clone()
    }

    /// Resolves the target's description: whether its class is durable (and its uniqueKey) or
    /// ephemeral. Cached after the first success; a failure is retried on the next use.
    pub async fn resolve(self: &Rc<Self>) -> Result<()> {
        if self.is_resolved() {
            return Ok(());
        }
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
        loop {
            let target = self.target.borrow().clone();
            let config = resolve_remote_namespace_config(&server, &target).await?;
            let current = self.target.borrow();
            if current.address != target.address || current.service != target.service {
                // The binding was repointed while its old target was being described.
                continue;
            }
            drop(current);
            {
                let mut current = self.target.borrow_mut();
                match &config {
                    RemoteNamespaceConfig::Durable { unique_key } => {
                        current.unique_key = Some(unique_key.clone());
                    }
                    RemoteNamespaceConfig::Ephemeral => current.unique_key = None,
                }
            }
            *self.config.borrow_mut() = Some(config);
            return Ok(());
        }
    }

    pub fn unique_key(&self) -> Option<String> {
        self.target.borrow().unique_key.clone()
    }

    /// Points the namespace at `service` on the instance advertising `address`. A resolved
    /// namespace keeps its uniqueKey.
    pub fn repoint(&self, address: String, service: String) {
        let mut target = self.target.borrow_mut();
        let changed = target.address != address || target.service != service;
        target.address = address;
        target.service = service;
        drop(target);
        if changed
            && let Some(unique_key) = self.unique_key()
            && let Some(cluster) = self.server.upgrade().and_then(|s| s.cluster().cloned())
        {
            // A route cached for the namespace may have come from the old target.
            cluster.forget_remote_namespace(&unique_key);
        }
    }

    pub fn target(&self) -> RemoteNamespaceTarget {
        self.target.borrow().clone()
    }

    /// The channel of the actor `id`: it captures the namespace's current target, so this stub
    /// stays with that target across a repoint, as an existing stub stays with its instance.
    pub fn channel(
        self: &Rc<Self>,
        id: KjOwn<ActorIdHandle>,
        persistent: Persistent,
    ) -> Rc<dyn Channel> {
        Rc::new(RemoteActorChannel {
            server: Weak::clone(&self.server),
            target: self.target(),
            id,
            persistent,
            direct_route: self.direct_route,
        })
    }

    pub fn channel_by_name(self: &Rc<Self>, name: &str, persistent: Persistent) -> Rc<dyn Channel> {
        self.channel(ffi::actor_id_from_name(name), persistent)
    }

    pub fn evict_all_for_test(&self) -> Result<()> {
        Err(kj::failed!(
            "jsg.Error: Cannot evict a remote Durable Object namespace."
        ))
    }
}

struct RemoteActorChannel {
    server: Weak<Server>,
    target: RemoteNamespaceTarget,
    id: KjOwn<ActorIdHandle>,
    persistent: Persistent,
    direct_route: bool,
}

impl RemoteActorChannel {
    fn local_namespace(&self, server: &Server) -> Result<Option<Rc<ActorNamespace>>> {
        let Some(cluster) = server.cluster() else {
            return Ok(None);
        };
        if self.target.address != cluster.own_address() {
            return Ok(None);
        }
        let namespace = local_namespace(server, &self.target)?;
        Ok(Some(namespace))
    }
}

impl Channel for RemoteActorChannel {
    fn start_request(
        &self,
        mut metadata: KjOwn<RequestMetadata>,
    ) -> Result<KjOwn<WorkerInterface>> {
        ffi::request_metadata_set_from_persistent_stub(metadata.as_mut(), self.persistent);
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
        if let Some(namespace) = self.local_namespace(&server)? {
            let channel = namespace.channel(ffi::actor_id_clone(&self.id), self.persistent);
            return channel.start_request(metadata);
        }
        ffi::stamp_current_actor_cause(metadata.as_mut());
        let target = self.target.clone();
        let actor_key = ffi::actor_id_key(&self.id);
        let direct_route = self.direct_route;
        let server = Rc::downgrade(&server);
        Ok(PromisedInterface::new(async move {
            let server = server
                .upgrade()
                .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
            let cluster = server
                .cluster()
                .cloned()
                .ok_or_else(|| remote_target_unavailable("this instance is not in a cluster"))?;
            // A durable binding's object goes straight to the node its leader record names
            // while that node advertises the namespace, or, for an object no live holder leads,
            // to the holder it hashes to; the bound address is the fallback.
            let direct = if direct_route {
                match target.unique_key.as_deref() {
                    Some(unique_key) => cluster.remote_route(unique_key, &actor_key).await,
                    None => None,
                }
            } else {
                None
            };
            let (node, address, direct) = if let Some((node, address)) = direct {
                (node, address, true)
            } else {
                let address = target.address.clone();
                let node = cluster.node_for_address(&address).await.ok_or_else(|| {
                    remote_target_unavailable(&format!(
                        "no live cluster instance advertises {address}"
                    ))
                })?;
                (node, address, false)
            };
            let connection = cluster.connection(&node, &address).await.map_err(|e| {
                if direct && let Some(unique_key) = target.unique_key.as_deref() {
                    cluster.forget_remote_route(unique_key, &actor_key, &node);
                }
                remote_target_unavailable(&format!("{address}: {e}"))
            })?;
            if connection.is_down() {
                if direct && let Some(unique_key) = target.unique_key.as_deref() {
                    cluster.forget_remote_route(unique_key, &actor_key, &node);
                }
                return Err(remote_target_unavailable(&format!(
                    "the connection to {address} was lost"
                )));
            }
            let client = Rc::new(ffi::rpc_client_debug_actor(
                &connection.client,
                &target.service,
                &target.class_name,
                &actor_key,
                direct,
                direct,
            )?);
            let interface = ffi::rpc_client_start_request(&client, metadata);
            let interface = crate::channels::attach(interface, client);
            let interface = if direct
                && let (Some(unique_key), Some(cluster_node)) =
                    (target.unique_key.clone(), server.cluster())
            {
                let hook = MovedHook::remote(
                    Rc::downgrade(cluster_node),
                    unique_key,
                    actor_key.clone(),
                    node,
                );
                ffi::worker_interface_watch_peer(interface, Box::new(hook))
            } else {
                interface
            };
            Ok::<_, crate::Error>(interface)
        })
        .into_kj())
    }

    fn token(&self, usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| remote_target_unavailable("this instance is shutting down"))?;
        let unique_key = self
            .target
            .unique_key
            .as_deref()
            .ok_or_else(|| kj::failed!("only durable actors have channel tokens"))?;
        Ok(ffi::factory_encode_actor_token(
            server.factory().raw(),
            unique_key,
            &self.id,
            self.persistent,
            usage,
            Some(self.target.address.as_str()).into(),
            Some(self.target.service.as_str()).into(),
            Some(self.target.class_name.as_str()).into(),
        )?)
    }

    fn evict_for_test(&self, hibernate: bool) -> futures::future::LocalBoxFuture<'_, Result<()>> {
        let _ = hibernate;
        Box::pin(async {
            Err(kj::failed!(
                "jsg.Error: Cannot evict a Durable Object on another instance."
            ))
        })
    }

    fn lose_capture_for_test(&self) -> futures::future::LocalBoxFuture<'_, Result<()>> {
        Box::pin(async {
            Err(kj::failed!(
                "jsg.Error: Cannot lose the capture of a Durable Object on another instance."
            ))
        })
    }
}

// =====================================================================================
// Resolution helpers

/// `target`'s namespace on this instance.
fn local_namespace(server: &Server, target: &RemoteNamespaceTarget) -> Result<Rc<ActorNamespace>> {
    let Some(service) = server.graph().get(&target.service) else {
        return Err(remote_target_not_found(&format!(
            "service \"{}\" is not loaded on this instance",
            target.service
        )));
    };
    let Some(worker) = service.as_worker() else {
        return Err(remote_target_not_found(&format!(
            "service \"{}\" has no Durable Object class \"{}\"",
            target.service, target.class_name
        )));
    };
    let Some(namespace) = worker.namespace(&target.class_name) else {
        return Err(remote_target_not_found(&format!(
            "service \"{}\" has no Durable Object class \"{}\"",
            target.service, target.class_name
        )));
    };
    if let Some(unique_key) = &target.unique_key
        && namespace.unique_key() != Some(unique_key.as_str())
    {
        return Err(remote_target_not_found(&format!(
            "Durable Object class \"{}\" in service \"{}\" is not namespace {unique_key}",
            target.class_name, target.service
        )));
    }
    Ok(namespace)
}

/// Describes the Durable Object namespace of class `class_name` in service `service_name` on
/// this instance, as bytes: `Ok` with the uniqueKey, or `None` for an ephemeral namespace.
pub fn local_namespace_config(
    server: &Server,
    service_name: &str,
    class_name: &str,
) -> std::result::Result<RemoteNamespaceConfig, String> {
    let Some(service) = server.graph().get(service_name) else {
        return Err(format!("service \"{service_name}\" is not defined"));
    };
    let Some(worker) = service.as_worker() else {
        return Err(format!("service \"{service_name}\" is not a Worker"));
    };
    let Some(namespace) = worker.namespace(class_name) else {
        return Err(format!(
            "Worker \"{service_name}\" has no Durable Object namespace for class \"{class_name}\""
        ));
    };
    Ok(match namespace.unique_key() {
        Some(unique_key) => RemoteNamespaceConfig::Durable {
            unique_key: unique_key.to_owned(),
        },
        None => RemoteNamespaceConfig::Ephemeral,
    })
}

/// Describes a remote Durable Object namespace binding's target: asks the instance advertising
/// its address, or resolves locally when the address is this instance's own.
async fn resolve_remote_namespace_config(
    server: &Server,
    target: &RemoteNamespaceTarget,
) -> Result<RemoteNamespaceConfig> {
    let Some(cluster) = server.cluster() else {
        return Err(remote_target_unavailable(
            "this instance is not in a cluster",
        ));
    };
    if target.address == cluster.own_address() {
        return local_namespace_config(server, &target.service, &target.class_name)
            .map_err(|error| remote_target_not_found(&error));
    }
    let node = cluster
        .node_for_address(&target.address)
        .await
        .ok_or_else(|| {
            remote_target_unavailable(&format!(
                "no live cluster instance advertises {}",
                target.address
            ))
        })?;
    let connection = cluster
        .connection(&node, &target.address)
        .await
        .map_err(|error| remote_target_unavailable(&format!("{}: {error}", target.address)))?;
    if connection.is_down() {
        return Err(remote_target_unavailable(&format!(
            "the connection to {} was lost",
            target.address
        )));
    }
    let description = ffi::rpc_client_describe_actor_namespace(
        &connection.client,
        &target.service,
        &target.class_name,
    )
    .await
    .map_err(|error| {
        if connection.is_down() {
            remote_target_unavailable(&format!("{}: {}", target.address, error.what()))
        } else {
            remote_target_not_found(&format!(
                "service \"{}\" has no Durable Object class \"{}\": {}",
                target.service,
                target.class_name,
                error.what()
            ))
        }
    })?;
    Ok(if description.durable {
        RemoteNamespaceConfig::Durable {
            unique_key: description.unique_key,
        }
    } else {
        RemoteNamespaceConfig::Ephemeral
    })
}
