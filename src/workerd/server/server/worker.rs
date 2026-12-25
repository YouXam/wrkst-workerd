// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! A worker service: a compiled worker, its entrypoints and actor classes, and the I/O channel
//! table its requests see.
//!
//! The service is built in two steps. `WorkerService::new` compiles the worker through the
//! factory and keeps, as a [`PendingLink`], every designator its bindings name; once every
//! service exists the server resolves those into a [`LinkedChannels`] table and calls `link`.
//! Until then the service starts no requests.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::ptr;
use std::rc::Rc;
use std::rc::Weak;

use ::worker::Interface as _;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use hashlink::LinkedHashMap;
use kj_rs::KjMaybe;
use kj_rs::KjOwn;
use workerd_capnp::service_designator;
use workerd_capnp::worker;

use crate::Result;
use crate::actor::ActorNamespace;
use crate::bindings::ActorConfig;
use crate::bindings::ActorConfigMap;
use crate::bindings::ActorConfigs;
use crate::bindings::CompiledBindings;
use crate::bindings::Designator;
use crate::bindings::Exports;
use crate::bindings::LoopbackGlobals;
use crate::bindings::RemoteNamespaceConfig;
use crate::bindings::SPECIAL_SUBREQUEST_CHANNEL_COUNT;
use crate::bindings::compile_bindings;
use crate::bindings::len_u32;
use crate::bindings::loopback_globals;
use crate::bridge::ffi;
use crate::channels::ActorClass;
use crate::channels::ActorClassChannel;
use crate::channels::ActorIdHandle;
use crate::channels::Channel;
use crate::channels::ChannelFactory;
use crate::channels::DynamicSource;
use crate::channels::Frankenvalue;
use crate::channels::NewActor;
use crate::channels::PendingToken;
use crate::channels::Persistent;
use crate::channels::RequestMetadata;
use crate::channels::SubrequestChannel;
use crate::channels::Tail;
use crate::channels::TailTarget;
use crate::channels::TokenUsage;
use crate::channels::WorkerEntrypoint;
use crate::channels::WorkerInterface;
use crate::channels::WorkerInterfaceList;
use crate::channels::WorkerStub;
use crate::channels::attach;
use crate::cluster::ClusterNode;
use crate::config::Factory;
use crate::config::Reporter;
use crate::config::Server;
use crate::config::capnp_error;
use crate::config::invalid_config_error;
use crate::config::text;
use crate::loader::WorkerLoaderNamespace;
use crate::loader::dynamic_transfer_error;
use crate::remote::RemoteNamespace;
use crate::remote::RemoteServiceChannel;

/// What the link stage resolves for a worker: every designator its config names, and the loopback
/// channels `ctx.exports` was numbered with.
pub struct PendingLink {
    pub global_outbound: Designator,
    pub cache_api_outbound: Option<Designator>,
    pub bindings: CompiledBindings,
    pub loopback: LoopbackGlobals,
    pub tails: Vec<Designator>,
    pub streaming_tails: Vec<Designator>,
    /// `durableObjectStorage.localDisk`: the disk service whose directory holds the storage.
    pub storage: Option<String>,
    /// `accessBindingService`: the worker whose entrypoint receives the request's Access identity.
    pub access_binding: Option<Designator>,
}

/// The I/O channel table of a linked worker: what each channel number its bindings hold reaches.
/// One per worker, shared by every request. The runtime's `IoChannelFactory`.
///
/// A Durable Object namespace a binding reaches: this instance's, or another instance's through
/// its namespace there.
pub enum Namespace {
    Local(Rc<ActorNamespace>),
    Remote(Rc<RemoteNamespace>),
}

impl Namespace {
    pub fn unique_key(&self) -> Option<String> {
        match self {
            Self::Local(namespace) => namespace.unique_key().map(str::to_owned),
            Self::Remote(namespace) => namespace.unique_key(),
        }
    }

    pub fn channel(&self, id: KjOwn<ActorIdHandle>, persistent: Persistent) -> Rc<dyn Channel> {
        match self {
            Self::Local(namespace) => namespace.channel(id, persistent),
            Self::Remote(namespace) => Rc::clone(namespace).channel(id, persistent),
        }
    }

    pub fn channel_by_name(&self, name: &str, persistent: Persistent) -> Rc<dyn Channel> {
        match self {
            Self::Local(namespace) => namespace.channel_by_name(name, persistent),
            Self::Remote(namespace) => Rc::clone(namespace).channel_by_name(name, persistent),
        }
    }

    pub async fn evict_all_for_test(&self, hibernate: bool) -> Result<()> {
        match self {
            Self::Local(namespace) => namespace.evict_all_for_test(hibernate).await,
            Self::Remote(namespace) => namespace.evict_all_for_test(),
        }
    }
}

/// A remote-capable binding of a Worker, which `repointBinding` can point elsewhere.
pub enum BindingHandle {
    /// A service binding with a cluster address.
    Service(Rc<RemoteServiceChannel>),
    /// A Durable Object namespace binding with a cluster address.
    Namespace(Rc<RemoteNamespace>),
}

/// Where a Worker's bindings sit in its channel table, for `repointBinding`.
#[derive(Default)]
pub struct BindingSlots {
    /// Service binding names and their index in `CompiledBindings::subrequest`.
    pub service: HashMap<String, u32>,
    /// Durable Object namespace binding names and their index in `CompiledBindings::actors`.
    pub actor: HashMap<String, usize>,
}

pub struct LinkedChannels {
    pub first_subrequest: u32,
    /// Indexed by channel number less `first_subrequest`: the two global-outbound slots, the
    /// bindings' channels, then the loopback entrypoints (and the access binding's entrypoint,
    /// if any).
    pub subrequest: Vec<Rc<dyn Channel>>,
    /// Indexed by actor channel; `None` when the binding's config was invalid.
    pub actor: Vec<Option<Namespace>>,
    pub first_actor_class: u32,
    /// Indexed by actor class channel less `first_actor_class`.
    pub actor_class: Vec<Rc<dyn ActorClass>>,
    pub cache: Option<Rc<dyn Channel>>,
    /// Buffered tails, with the batching parameters of the ones opted in.
    pub tails: Vec<(Rc<dyn Channel>, Option<crate::bindings::TailBatch>)>,
    pub streaming_tails: Vec<Rc<dyn Channel>>,
    pub worker_loaders: Vec<Rc<WorkerLoaderNamespace>>,
    /// The subrequest channel whose props come from the request's Access blob.
    pub access_binding_channel: Option<u32>,
    pub has_debug_port: bool,
    pub server: Weak<Server>,
    /// How a dynamic worker unloads itself; a static worker aborting its isolate ends the
    /// process.
    pub abort_isolate: Option<Box<dyn Fn()>>,
}

/// A compiled worker and what the service graph hangs off it.
pub struct WorkerService {
    factory: Rc<Factory>,
    /// The service's name in the config; none for a dynamic worker, which no token can name.
    service_name: Option<String>,
    worker: KjOwn<ffi::CompiledWorker>,
    /// Under `workerd bench`, a config worker's index in the config's services and the spec it
    /// was compiled from, from which throwaway copies are compiled to time startup. None
    /// otherwise, since nothing else reads it and its bindings can be large, and for a dynamic
    /// worker.
    config_spec: Option<(u32, ffi::WorkerSpec)>,
    /// The default export's handlers, if the worker has a default export.
    default_handlers: Option<HashSet<String>>,
    /// Named exports with their handlers, in export order (loopback channels follow it).
    /// Workflow classes are among them.
    named_entrypoints: LinkedHashMap<String, HashSet<String>>,
    /// Exported Durable Object classes, in export order.
    actor_classes: Vec<String>,
    /// Exported `WorkflowEntrypoint` classes, which `named_entrypoints` also lists (a Workflow
    /// class is a stateless entrypoint at runtime).
    workflow_classes: Vec<String>,
    /// `durableObjectStorage.localDisk`'s disk service, which a Workflow's namespace takes its
    /// storage from.
    storage: Option<String>,
    /// The `allow_irrevocable_stub_storage` flag: whether tokens to this worker may be stored.
    persistent_self_tokens: bool,
    pending: RefCell<Option<PendingLink>>,
    channels: RefCell<Option<Rc<LinkedChannels>>>,
    /// The namespaces of the classes the config gives storage to, by class name, in config
    /// order. Cleared by `unlink`: each namespace's class refers back to this service.
    namespaces: RefCell<LinkedHashMap<String, Rc<ActorNamespace>>>,
    /// Where the bindings are in the channel table, to build handles for `repointBinding`.
    binding_slots: BindingSlots,
    /// The bindings that reach another cluster instance, by binding name.
    binding_handles: RefCell<HashMap<String, BindingHandle>>,
    /// The remote Durable Object namespace bindings, by actor channel number, whose target
    /// configuration is resolved on first use.
    remote_namespaces: RefCell<Vec<(u32, Rc<RemoteNamespace>)>>,
    /// Whether this worker rejects every request and actor construction because of config errors
    /// attributed to its deployment.
    broken: Cell<bool>,
    /// Whether the admin channel removed this worker: invocations are refused from then on, while
    /// the requests already running and the `waitUntil()` tasks drain.
    removed: Cell<bool>,
    /// The requests `start_request` handed out and have not finished: the removal waits for them
    /// before unlinking.
    active_requests: Cell<usize>,
    /// The removal drain, waiting for `active_requests` to reach zero.
    requests_empty: RefCell<Option<oneshot::Sender<()>>>,
}

/// Where a worker's config message comes from: the configured service at its index, or the
/// words of an `addWorker` request.
enum CompileSource<'a> {
    Configured(u32),
    Flat(&'a [u64]),
}

impl WorkerService {
    /// Compiles the worker `conf` (the config's service `service_index`, named `name`) and
    /// prepares its link. Config errors are reported, not returned: a worker with errors still
    /// exists so that the rest of the config's errors can be found.
    pub async fn new(
        factory: Rc<Factory>,
        name: &str,
        service_index: u32,
        conf: worker::Reader<'_>,
        actor_configs: &ActorConfigs,
        inbound_listeners: Vec<ffi::InboundListener>,
        report: &Reporter,
    ) -> Result<Rc<Self>> {
        let empty = ActorConfigMap::new();
        Self::from_config(
            factory,
            name,
            conf,
            CompileSource::Configured(service_index),
            actor_configs,
            actor_configs.get(name).unwrap_or(&empty),
            inbound_listeners,
            report,
        )
        .await
    }

    /// A worker the admin channel added (`addWorker`): its config message is `words`, the words
    /// of a `config::Worker`, which must outlive the compile. It has no configured index and no
    /// inbound listeners of its own; the errors it compiles with are `report`'s, so that the
    /// caller can hand them back instead of failing the server. `local_actor_configs` are the
    /// namespaces its own config declares (`collect_dynamic_actor_configs`).
    pub async fn new_from_flat(
        factory: Rc<Factory>,
        name: &str,
        conf: worker::Reader<'_>,
        words: &[u64],
        actor_configs: &ActorConfigs,
        local_actor_configs: &ActorConfigMap,
        report: &Reporter,
    ) -> Result<Rc<Self>> {
        Self::from_config(
            factory,
            name,
            conf,
            CompileSource::Flat(words),
            actor_configs,
            local_actor_configs,
            Vec::new(),
            report,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one parameter per part of the Worker it is built from"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "compiling a Worker and preparing its link"
    )]
    async fn from_config(
        factory: Rc<Factory>,
        name: &str,
        conf: worker::Reader<'_>,
        source: CompileSource<'_>,
        actor_configs: &ActorConfigs,
        local_actor_configs: &ActorConfigMap,
        inbound_listeners: Vec<ffi::InboundListener>,
        report: &Reporter,
    ) -> Result<Rc<Self>> {
        let experimental = factory.experimental();

        let mut bindings =
            compile_bindings(name, conf, actor_configs, local_actor_configs, experimental)
                .map_err(capnp_error)?;
        for error in std::mem::take(&mut bindings.errors) {
            report.service_error(name, error);
        }
        for (target, error) in std::mem::take(&mut bindings.reference_errors) {
            report.service_reference_error(name, &target, error);
        }

        let access_blob_header = if !conf.has_access_blob_header() {
            None
        } else if experimental {
            Some(text(conf.get_access_blob_header())?)
        } else {
            report.service_error(
                name,
                format!(
                    "Worker \"{name}\" has accessBlobHeader configured but this is an experimental \
                     feature. You must run workerd with `--experimental` to use this feature."
                ),
            );
            None
        };

        let spec = ffi::WorkerSpec {
            name: name.to_owned(),
            inbound_listeners,
            globals: std::mem::take(&mut bindings.globals),
            access_blob_header: access_blob_header.into(),
        };
        let (compiled, config_spec) = match source {
            CompileSource::Configured(service_index) => {
                let compiled = ffi::factory_new_worker(
                    factory.raw(),
                    &spec,
                    KjMaybe::Some(service_index),
                    KjMaybe::None,
                )
                .await?;
                let config_spec = ffi::is_bench_mode().then_some((service_index, spec));
                (compiled, config_spec)
            }
            CompileSource::Flat(words) => {
                let compiled =
                    ffi::factory_new_worker_from_flat(factory.raw(), &spec, words).await?;
                (compiled, None)
            }
        };

        let info = ffi::worker_info(&compiled);
        for error in info.errors {
            report.service_error(name, error);
        }
        for warning in info.warnings {
            report.service_warning(name, warning);
        }

        let (default_handlers, named_entrypoints) = split_entrypoints(info.entrypoints);
        let named_names: Vec<String> = named_entrypoints.keys().cloned().collect();
        let exports = Exports {
            has_default_entrypoint: default_handlers.is_some(),
            named_entrypoints: &named_names,
            workflow_classes: &info.workflow_classes,
            actor_classes: &info.actor_classes,
        };
        let loopback = loopback_globals(
            &exports,
            local_actor_configs,
            |class| bindings.workflow_binding_channels.get(class).copied(),
            len_u32(&bindings.subrequest),
            len_u32(&bindings.actors),
            len_u32(&bindings.actor_classes),
        )
        .map_err(capnp_error)?;
        ffi::worker_set_ctx_exports(&compiled, &loopback.globals)?;

        let binding_slots = BindingSlots {
            service: bindings.service_bindings.clone(),
            actor: bindings.actor_bindings.clone(),
        };
        let pending = pending_link(name, conf, bindings, loopback, report).map_err(capnp_error)?;

        let this = Rc::new(Self {
            factory,
            service_name: Some(name.to_owned()),
            worker: compiled,
            config_spec,
            default_handlers,
            named_entrypoints,
            actor_classes: info.actor_classes,
            workflow_classes: info.workflow_classes,
            storage: pending.storage.clone(),
            persistent_self_tokens: info.persistent_self_tokens,
            pending: RefCell::new(Some(pending)),
            channels: RefCell::new(None),
            namespaces: RefCell::new(LinkedHashMap::new()),
            binding_slots,
            binding_handles: RefCell::default(),
            remote_namespaces: RefCell::default(),
            broken: Cell::new(false),
            removed: Cell::new(false),
            active_requests: Cell::new(0),
            requests_empty: RefCell::new(None),
        });
        this.init_namespaces(local_actor_configs);
        Ok(this)
    }
}

/// The compiled worker's entrypoints, split into the default export's handlers and the named
/// exports' (in export order).
type SplitEntrypoints = (
    Option<HashSet<String>>,
    LinkedHashMap<String, HashSet<String>>,
);

fn split_entrypoints(entrypoints: Vec<ffi::EntrypointInfo>) -> SplitEntrypoints {
    let mut default_handlers = None;
    let mut named_entrypoints = LinkedHashMap::new();
    for entrypoint in entrypoints {
        let handlers: HashSet<String> = entrypoint.handlers.into_iter().collect();
        if entrypoint.is_default {
            default_handlers = Some(handlers);
        } else {
            named_entrypoints.insert(entrypoint.name, handlers);
        }
    }
    (default_handlers, named_entrypoints)
}

impl WorkerService {
    /// Compiles a dynamic worker from `source` and links it at once. The factory keeps the
    /// channels the source's `env`, global outbound and tails supply, and serves their numbers
    /// itself; the table here is the worker's own `ctx.exports`, numbered after them. A dynamic
    /// worker has no config, so no namespaces, no pending link and no name a token could carry;
    /// `name` is for error logs. Compilation errors fail the load rather than being reported.
    pub async fn new_dynamic(
        factory: Rc<Factory>,
        name: String,
        source: KjOwn<DynamicSource>,
        server: Weak<Server>,
        abort_isolate: Box<dyn Fn()>,
    ) -> Result<Rc<Self>> {
        let spec = ffi::WorkerSpec {
            name,
            inbound_listeners: Vec::new(),
            globals: Vec::new(),
            access_blob_header: KjMaybe::None,
        };
        let compiled =
            ffi::factory_new_worker(factory.raw(), &spec, KjMaybe::None, KjMaybe::Some(source))
                .await?;

        let info = ffi::worker_info(&compiled);
        if !info.errors.is_empty() {
            return Err(kj::failed!(
                "jsg.Error: Failed to start Worker:\n{}",
                info.errors.join("\n")
            ));
        }
        for warning in &info.warnings {
            tracing::warn!("{warning}");
        }

        let (default_handlers, named_entrypoints) = split_entrypoints(info.entrypoints);
        let named_names: Vec<String> = named_entrypoints.keys().cloned().collect();
        let exports = Exports {
            has_default_entrypoint: default_handlers.is_some(),
            named_entrypoints: &named_names,
            workflow_classes: &info.workflow_classes,
            actor_classes: &info.actor_classes,
        };
        // `ctx.exports` is numbered after the env's channels, which the factory serves.
        let loopback = loopback_globals(
            &exports,
            &ActorConfigMap::new(),
            |_| None,
            info.env_subrequest_channels,
            0,
            info.env_actor_classes,
        )
        .map_err(capnp_error)?;
        ffi::worker_set_ctx_exports(&compiled, &loopback.globals)?;

        let this = Rc::new(Self {
            factory,
            service_name: None,
            worker: compiled,
            config_spec: None,
            default_handlers,
            named_entrypoints,
            actor_classes: info.actor_classes,
            workflow_classes: info.workflow_classes,
            storage: None,
            persistent_self_tokens: info.persistent_self_tokens,
            pending: RefCell::new(None),
            channels: RefCell::new(None),
            namespaces: RefCell::new(LinkedHashMap::new()),
            binding_slots: BindingSlots::default(),
            binding_handles: RefCell::default(),
            remote_namespaces: RefCell::default(),
            broken: Cell::new(false),
            removed: Cell::new(false),
            active_requests: Cell::new(0),
            requests_empty: RefCell::new(None),
        });

        let subrequest = loopback
            .subrequest_entrypoints
            .iter()
            .map(|entrypoint| this.loopback_entrypoint(entrypoint.as_deref()))
            .collect::<Result<Vec<_>>>()?;
        let actor_class = loopback
            .actor_classes
            .iter()
            .map(|class_name| this.loopback_actor_class(class_name))
            .collect::<Result<Vec<_>>>()?;
        this.link(
            LinkedChannels {
                first_subrequest: info.env_subrequest_channels + SPECIAL_SUBREQUEST_CHANNEL_COUNT,
                subrequest,
                actor: Vec::new(),
                first_actor_class: info.env_actor_classes,
                actor_class,
                cache: None,
                tails: Vec::new(),
                streaming_tails: Vec::new(),
                worker_loaders: Vec::new(),
                access_binding_channel: None,
                has_debug_port: false,
                server,
                abort_isolate: Some(abort_isolate),
            },
            None,
        )?;
        Ok(this)
    }
}

fn designators(
    list: capnp::struct_list::Reader<'_, service_designator::Owned>,
    context: &str,
    errors: &mut Vec<String>,
) -> capnp::Result<Vec<Designator>> {
    list.iter()
        .map(|reader| Designator::from_reader(reader, context.to_owned(), errors))
        .collect()
}

/// Everything the link stage needs from `conf`, beyond the bindings.
fn pending_link(
    name: &str,
    conf: worker::Reader<'_>,
    bindings: CompiledBindings,
    loopback: LoopbackGlobals,
    report: &Reporter,
) -> capnp::Result<PendingLink> {
    let mut errors = Vec::new();
    let global_outbound = Designator::from_reader(
        conf.get_global_outbound()?,
        format!("Worker \"{name}\"'s globalOutbound"),
        &mut errors,
    )?;
    let cache_api_outbound = if conf.has_cache_api_outbound() {
        Some(Designator::from_reader(
            conf.get_cache_api_outbound()?,
            format!("Worker \"{name}\"'s cacheApiOutbound"),
            &mut errors,
        )?)
    } else {
        None
    };
    let tails = designators(
        conf.get_tails()?,
        &format!("Worker \"{name}\"'s tails"),
        &mut errors,
    )?;
    let streaming_tails = designators(
        conf.get_streaming_tails()?,
        &format!("Worker \"{name}\"'s streaming tails"),
        &mut errors,
    )?;
    // In-memory storage has no disk; an unknown kind was reported by the config's first pass.
    let storage = match conf.get_durable_object_storage().which() {
        Ok(worker::durable_object_storage::Which::LocalDisk(disk)) => Some(disk?.to_string()?),
        _ => None,
    };
    let access_binding = if conf.has_access_binding_service() {
        Some(Designator::from_reader(
            conf.get_access_binding_service()?,
            format!("Worker \"{name}\"'s accessBindingService"),
            &mut errors,
        )?)
    } else {
        None
    };
    for error in errors {
        report.service_error(name, error);
    }
    Ok(PendingLink {
        global_outbound,
        cache_api_outbound,
        bindings,
        loopback,
        tails,
        streaming_tails,
        storage,
        access_binding,
    })
}

impl WorkerService {
    /// One namespace per class the config gives storage to. A class without a matching export
    /// gets a namespace anyway: calls to it fail at runtime, not at startup. A Workflow's
    /// namespace is another worker's class over another worker's storage, created once every
    /// service exists (`init_workflow_namespace`).
    fn init_namespaces(self: &Rc<Self>, configs: &ActorConfigMap) {
        let mut namespaces = self.namespaces.borrow_mut();
        for (class_name, config) in configs {
            if let ActorConfig::Durable {
                workflow: Some(_), ..
            } = config
            {
                continue;
            }
            if !self.actor_classes.contains(class_name) {
                tracing::warn!(
                    "A DurableObjectNamespace in the config referenced the class \"{class_name}\", \
                     but no such Durable Object class is exported from the worker. Please make \
                     sure the class name matches, it is exported, and the class extends \
                     'DurableObject'. Attempts to call to this Durable Object class will fail at \
                     runtime, but historically this was not a startup-time error. Future versions \
                     of workerd may make this a startup-time error."
                );
            }
            let actor_class: Rc<dyn ActorClass> = Rc::new(ActorClassImpl {
                worker: Rc::clone(self),
                class_name: class_name.clone(),
                props: None,
                persistent: false,
            });
            let namespace = ActorNamespace::new(
                Rc::clone(&self.factory),
                self.service_name.clone().unwrap_or_default(),
                class_name.clone(),
                config.clone(),
                actor_class,
                self.persistent_self_tokens,
            );
            namespaces.insert(class_name.clone(), namespace);
        }
    }

    /// Creates the namespace backing one configured Workflow, keyed by `key`, its unique key.
    /// Its actors are `actor_class`, the engine's class with the Workflow's props bound, and its
    /// storage is in `storage_path`, the directory of the Workflow's `bindingService` worker.
    /// `persistent_self_tokens` is the engine worker's. In cluster mode the namespace joins
    /// `cluster` before its storage opens.
    pub fn init_workflow_namespace(
        &self,
        key: &str,
        config: ActorConfig,
        actor_class: Rc<dyn ActorClass>,
        storage_path: Option<&str>,
        persistent_self_tokens: Persistent,
        cluster: Option<&Rc<ClusterNode>>,
    ) -> Result<Rc<ActorNamespace>> {
        let namespace = ActorNamespace::new(
            Rc::clone(&self.factory),
            self.service_name.clone().unwrap_or_default(),
            key.to_owned(),
            config,
            actor_class,
            persistent_self_tokens,
        );
        if let Some(cluster) = cluster {
            namespace.set_cluster(Rc::clone(cluster));
        }
        namespace.link(storage_path)?;
        self.namespaces
            .borrow_mut()
            .insert(key.to_owned(), Rc::clone(&namespace));
        Ok(namespace)
    }

    /// The factory the worker was compiled by, for its namespaces' storage, containers and
    /// tokens.
    #[must_use]
    pub fn factory(&self) -> &Rc<Factory> {
        &self.factory
    }

    /// The service's config name, which restores a stub to the worker. A dynamic worker has
    /// none, so it cannot be reached from another worker as a stub: nothing could reload it from
    /// a token.
    pub fn transferable_name(&self) -> Result<&str> {
        self.service_name
            .as_deref()
            .ok_or_else(dynamic_transfer_error)
    }

    /// Whether channel tokens to this worker may be stored (`allow_irrevocable_stub_storage`).
    #[must_use]
    pub fn persistent_self_tokens(&self) -> Persistent {
        self.persistent_self_tokens
    }

    /// Whether the worker exports the Durable Object class `name`.
    #[must_use]
    pub fn has_actor_class(&self, name: &str) -> bool {
        self.actor_classes.iter().any(|class| class == name)
    }

    /// Whether the worker exports the `WorkflowEntrypoint` class `name`.
    #[must_use]
    pub fn has_workflow_class(&self, name: &str) -> bool {
        self.workflow_classes.iter().any(|class| class == name)
    }

    /// Whether the worker exports a plain stateless entrypoint: the `WorkerEntrypoint` named
    /// `name`, or the default export when `name` is none. A Workflow class is not one: a
    /// `WorkflowEntrypoint` cannot be, for one, another Workflow's `bindingService`.
    #[must_use]
    pub fn has_stateless_entrypoint(&self, name: Option<&str>) -> bool {
        match name {
            Some(name) => {
                self.named_entrypoints.contains_key(name) && !self.has_workflow_class(name)
            }
            None => self.has_default_entrypoint(),
        }
    }

    /// The disk service of the worker's `localDisk` Durable Object storage, which a Workflow's
    /// `bindingService` worker must have to provide the Workflow's storage.
    #[must_use]
    pub fn storage(&self) -> Option<&str> {
        self.storage.as_deref()
    }

    #[must_use]
    pub fn has_default_entrypoint(&self) -> bool {
        self.default_handlers.is_some()
    }

    /// Whether `entrypoint` (the default when `None`) exports `handler`, e.g. `fetch` or `test`.
    #[must_use]
    pub fn has_handler(&self, entrypoint: Option<&str>, handler: &str) -> bool {
        let handlers = match entrypoint {
            Some(name) => self.named_entrypoints.get(name),
            None => self.default_handlers.as_ref(),
        };
        handlers.is_some_and(|handlers| handlers.contains(handler))
    }

    /// The named entrypoints, in export order.
    pub fn entrypoint_names(&self) -> impl Iterator<Item = &str> {
        self.named_entrypoints.keys().map(String::as_str)
    }

    /// Times starting this worker in new isolates, for `workerd bench`: starts throwaway copies
    /// of it as `params` (an encoded `BenchParams` message) ask, and returns the encoded startup
    /// `BenchReport.Group`, without its name; see `bench_core::startup::time_startup`. Only
    /// for a config worker under `workerd bench`, which keeps the spec to start copies from.
    pub async fn bench_startup(&self, params: &[u64]) -> Result<Vec<u64>> {
        let Some((service_index, spec)) = &self.config_spec else {
            return Err(kj::failed!(
                "startup is timed only for config workers under `workerd bench`"
            ));
        };
        let (factory, service_index) = (self.factory.raw(), *service_index);
        bench_core::startup::time_startup(params, || async move {
            ffi::factory_start_throwaway_worker(factory, spec, service_index)
                .await
                .map(startup_timing)
                .map_err(|error| error.what().to_owned())
        })
        .await
        .map_err(|error| kj::failed!("{error}"))
    }

    /// The namespace of `class_name`, if the config gives the class storage.
    #[must_use]
    pub fn namespace(&self, class_name: &str) -> Option<Rc<ActorNamespace>> {
        self.namespaces.borrow().get(class_name).cloned()
    }

    /// Every namespace, in config order.
    #[must_use]
    pub fn namespaces(&self) -> Vec<(String, Rc<ActorNamespace>)> {
        self.namespaces
            .borrow()
            .iter()
            .map(|(name, namespace)| (name.clone(), Rc::clone(namespace)))
            .collect()
    }

    /// The channel of an entrypoint (the default when `name` is `None`), with `props` bound.
    /// `None` when there is no such named entrypoint. A worker without a default export still
    /// yields a channel for the default entrypoint, whose requests fail: it is not a config
    /// error, and configs depend on it.
    #[must_use]
    pub fn entrypoint(
        self: &Rc<Self>,
        name: Option<&str>,
        props: Option<KjOwn<Frankenvalue>>,
        persistent: Persistent,
    ) -> Option<Rc<dyn Channel>> {
        let entrypoint = if let Some(name) = name {
            // A Durable Object class named as an entrypoint is accepted, with no handlers:
            // calls to it fail at runtime.
            if !self.named_entrypoints.contains_key(name)
                && !self.actor_classes.iter().any(|class| class == name)
            {
                return None;
            }
            Some(name.to_owned())
        } else {
            None
        };
        Some(Rc::new(EntrypointChannel {
            worker: Rc::clone(self),
            entrypoint,
            props,
            persistent,
        }))
    }

    /// The default entrypoint's channel, with no props: the worker as a service.
    #[must_use]
    pub fn default_entrypoint(self: &Rc<Self>) -> Rc<dyn Channel> {
        Rc::new(EntrypointChannel {
            worker: Rc::clone(self),
            entrypoint: None,
            props: None,
            persistent: false,
        })
    }

    /// The `ctx.exports` channel of an entrypoint: the template its props specialize.
    /// Whether the worker exports `name`, or a default handler for `None`.
    #[must_use]
    pub fn has_loopback_entrypoint(&self, name: Option<&str>) -> bool {
        match name {
            Some(name) => self.named_entrypoints.contains_key(name),
            None => self.default_handlers.is_some(),
        }
    }

    pub fn loopback_entrypoint(self: &Rc<Self>, name: Option<&str>) -> Result<Rc<dyn Channel>> {
        if !self.has_loopback_entrypoint(name) {
            return Err(kj::failed!(
                "getLoopbackEntrypoint() called for entrypoint that doesn't exist"
            ));
        }
        Ok(Rc::new(EntrypointChannel {
            worker: Rc::clone(self),
            entrypoint: name.map(str::to_owned),
            props: None,
            persistent: false,
        }))
    }

    /// The Durable Object class `name` with `props` bound; `None` when the worker exports no
    /// such class (or `name` is `None`: a default export is never a class).
    #[must_use]
    pub fn actor_class(
        self: &Rc<Self>,
        name: Option<&str>,
        props: Option<KjOwn<Frankenvalue>>,
        persistent: Persistent,
    ) -> Option<Rc<dyn ActorClass>> {
        let class_name = self
            .actor_classes
            .iter()
            .find(|class| Some(class.as_str()) == name)?;
        Some(Rc::new(ActorClassImpl {
            worker: Rc::clone(self),
            class_name: class_name.clone(),
            props,
            persistent,
        }))
    }

    /// The `ctx.exports` class of `name`: the template its props specialize.
    pub fn loopback_actor_class(self: &Rc<Self>, name: &str) -> Result<Rc<dyn ActorClass>> {
        self.actor_class(Some(name), None, false).ok_or_else(|| {
            kj::failed!("getLoopbackActorClass() called for actor class that doesn't exist")
        })
    }
}

impl WorkerService {
    /// The designators awaiting the link stage. Taken once, by the server's third pass.
    pub fn take_pending_link(&self) -> Option<PendingLink> {
        self.pending.borrow_mut().take()
    }

    /// Installs the channel table and opens the namespaces' storage. `storage_path` is the
    /// directory of the worker's `localDisk` storage service, if any. A Workflow's namespace
    /// opened its own when it was created (`init_workflow_namespace`).
    pub fn link(
        self: &Rc<Self>,
        channels: LinkedChannels,
        storage_path: Option<&str>,
    ) -> Result<()> {
        if self.channels.borrow().is_some() {
            return Err(kj::failed!("already called link()"));
        }
        let server = channels.server.upgrade();
        let exporter = server
            .as_ref()
            .and_then(|server| server.otlp_exporter(self.service_name.as_deref()));
        ffi::worker_set_otlp_exporter(&self.worker, exporter.into());
        *self.remote_namespaces.borrow_mut() = channels
            .actor
            .iter()
            .enumerate()
            .filter_map(|(channel, namespace)| match namespace {
                Some(Namespace::Remote(namespace)) => Some((channel as u32, Rc::clone(namespace))),
                _ => None,
            })
            .collect();
        *self.channels.borrow_mut() = Some(Rc::new(channels));
        for namespace in self.namespaces.borrow().values() {
            if !namespace.is_linked() {
                namespace.link(storage_path)?;
            }
        }
        // The run's drain waits for every worker's `waitUntil()` tasks, the loader's isolates
        // and the dynamically added ones included.
        if let Some(server) = server {
            server.register_worker(self);
        }
        Ok(())
    }

    /// Where the worker's bindings are in its channel table, as compiled.
    #[must_use]
    pub fn binding_slots(&self) -> &BindingSlots {
        &self.binding_slots
    }

    /// Records the remote bindings' handles, by binding name, for `repointBinding`.
    pub fn set_binding_handles(&self, handles: HashMap<String, BindingHandle>) {
        *self.binding_handles.borrow_mut() = handles;
    }

    /// Points a remote binding of this worker at `target_service` on the instance advertising
    /// `address`. `None` when this worker has no binding of that name; `Some(false)` when the
    /// binding is not remote.
    #[must_use]
    pub fn repoint_binding(
        &self,
        binding_name: &str,
        target_service: &str,
        address: &str,
    ) -> Option<std::result::Result<(), ()>> {
        let handles = self.binding_handles.borrow();
        let Some(handle) = handles.get(binding_name) else {
            let exists = self.binding_slots.service.contains_key(binding_name)
                || self.binding_slots.actor.contains_key(binding_name);
            return exists.then_some(Err(()));
        };
        match handle {
            BindingHandle::Service(channel) => {
                channel.repoint(address.to_owned(), target_service.to_owned());
            }
            BindingHandle::Namespace(namespace) => {
                namespace.repoint(address.to_owned(), target_service.to_owned());
            }
        }
        Some(Ok(()))
    }

    /// Marks the worker removed by the admin channel: invocations are refused from here on,
    /// while the requests running keep their channels until the removal drain unlinks them.
    pub fn begin_removal(&self) {
        self.removed.set(true);
    }

    /// Whether the admin channel removed the worker.
    #[must_use]
    pub fn is_removed(&self) -> bool {
        self.removed.get()
    }

    /// Whether a request `start_request` handed out is still running.
    #[must_use]
    pub fn has_active_requests(&self) -> bool {
        self.active_requests.get() > 0
    }

    /// Resolves once every request `start_request` handed out has finished. Only the removal
    /// drain waits here.
    pub async fn requests_empty(&self) {
        if self.active_requests.get() == 0 {
            return;
        }
        let (sender, receiver) = oneshot::channel();
        *self.requests_empty.borrow_mut() = Some(sender);
        // The sender drops if the last request ends before the receiver is polled: either way the
        // wait is over.
        let _ = receiver.await;
    }

    /// Whether the worker has `waitUntil()` tasks left to run.
    #[must_use]
    pub fn has_wait_until_tasks(&self) -> bool {
        ffi::worker_has_wait_until_tasks(&self.worker)
    }

    /// Resolves once the worker's `waitUntil()` tasks are done.
    pub async fn wait_until_tasks_empty(&self) -> Result<()> {
        Ok(ffi::worker_wait_until_tasks_empty(&self.worker).await?)
    }

    /// Cancels the worker's background work, then drops the namespaces and the channel table
    /// (the factory's part of it included), so that the graph's reference cycles are gone before
    /// the services are. The background work goes first: it holds the channels and the actors.
    /// Each is taken out of its cell before it is dropped, so that nothing a destructor reaches
    /// finds the cell borrowed.
    pub fn unlink(&self) {
        ffi::worker_unlink(&self.worker);
        let namespaces = std::mem::take(&mut *self.namespaces.borrow_mut());
        let channels = self.channels.borrow_mut().take();
        drop((namespaces, channels));
    }

    /// Makes every request and actor construction fail because the config is invalid.
    pub fn set_broken(&self) {
        self.broken.set(true);
        for namespace in self.namespaces.borrow().values() {
            namespace.set_broken();
        }
    }

    fn channels(&self) -> Result<Rc<LinkedChannels>> {
        self.channels
            .borrow()
            .clone()
            .ok_or_else(|| kj::failed!("link() has not been called"))
    }

    /// Starts a request on `entrypoint` (the default when `None`), on `actor` if the entrypoint
    /// is a Durable Object class. `is_tracer` marks a request that is itself a tail worker's,
    /// which gets no tail workers of its own.
    pub fn start_request(
        self: &Rc<Self>,
        entrypoint: Option<&str>,
        props: Option<KjOwn<Frankenvalue>>,
        actor: Option<Rc<KjOwn<ffi::ActorHandle>>>,
        metadata: KjOwn<RequestMetadata>,
        is_tracer: bool,
    ) -> Result<KjOwn<WorkerInterface>> {
        if self
            .remote_namespaces
            .borrow()
            .iter()
            .any(|(_, namespace)| !namespace.is_resolved())
        {
            let this = Rc::clone(self);
            let entrypoint = entrypoint.map(str::to_owned);
            return Ok(::worker::PromisedInterface::new(async move {
                this.resolve_remote_namespaces().await?;
                this.start_request_resolved(
                    entrypoint.as_deref(),
                    props,
                    actor.as_ref(),
                    metadata,
                    is_tracer,
                )
            })
            .into_kj());
        }
        self.start_request_resolved(entrypoint, props, actor.as_ref(), metadata, is_tracer)
    }

    /// Resolves the targets of the Worker's remote Durable Object namespace bindings, which are
    /// needed before its JS runs: their unique keys derive actor IDs synchronously and decide
    /// whether the binding is durable or ephemeral.
    async fn resolve_remote_namespaces(self: &Rc<Self>) -> Result<()> {
        let namespaces: Vec<(u32, Rc<RemoteNamespace>)> = self
            .remote_namespaces
            .borrow()
            .iter()
            .map(|(channel, namespace)| (*channel, Rc::clone(namespace)))
            .collect();
        for (channel, namespace) in namespaces {
            if namespace.is_resolved() {
                continue;
            }
            match namespace.resolve().await {
                Ok(()) => match namespace.config() {
                    Some(RemoteNamespaceConfig::Durable { unique_key }) => {
                        ffi::worker_set_remote_namespace_config(
                            &self.worker,
                            channel,
                            &unique_key,
                            true,
                        );
                    }
                    Some(RemoteNamespaceConfig::Ephemeral) => {
                        ffi::worker_set_remote_namespace_config(&self.worker, channel, "", false);
                    }
                    None => {
                        ffi::worker_set_remote_namespace_error(
                            &self.worker,
                            channel,
                            "remote Durable Object namespace was not resolved",
                        );
                    }
                },
                Err(error) => {
                    // Let the Worker run anyway: the binding's own use fails with this error,
                    // and a later request tries the target again.
                    let message = error.description();
                    let message = message.strip_prefix("jsg.Error: ").unwrap_or(message);
                    ffi::worker_set_remote_namespace_error(&self.worker, channel, message);
                }
            }
        }
        Ok(())
    }

    fn start_request_resolved(
        self: &Rc<Self>,
        entrypoint: Option<&str>,
        props: Option<KjOwn<Frankenvalue>>,
        actor: Option<&Rc<KjOwn<ffi::ActorHandle>>>,
        metadata: KjOwn<RequestMetadata>,
        is_tracer: bool,
    ) -> Result<KjOwn<WorkerInterface>> {
        if self.broken.get() {
            return Err(invalid_config_error());
        }
        // The object's own handoff (closing its WebSockets with 1001) still runs on a removed
        // Worker, in the actor it dispatches to; everything else that was kept across the removal
        // fails with an error the caller can catch, as the drain may have dropped the channels.
        // Nothing ran: it is a disconnect marked not delivered, which the caller may send again
        // and an HTTP listener answers with 503.
        if self.removed.get() && !ffi::request_metadata_from_handoff(&metadata) {
            return Err(crate::cluster::not_delivered(kj::disconnected!(
                "jsg.Error: Cannot dispatch to a Worker that has been removed."
            )));
        }
        let channels = self.channels()?;

        // The test event is not traced; a test of span tracing can still tail a request the
        // test makes.
        let tails = if entrypoint == Some("test") {
            Vec::new()
        } else {
            self.start_tails(&channels, is_tracer)?
        };

        let interface = ffi::worker_start_request(
            &self.worker,
            entrypoint.into(),
            props.into(),
            actor.map(|actor| &***actor).into(),
            Box::new(ChannelFactory(channels)),
            metadata,
            WorkerInterfaceList::new(tails),
        )?;
        // The removal drain waits for the requests handed out, not just the ones starting.
        Ok(attach(interface, RequestGuard::new(self)))
    }

    /// Starts the worker's tails, buffered and streaming, for one of its events.
    fn start_tails(
        self: &Rc<Self>,
        channels: &LinkedChannels,
        is_tracer: bool,
    ) -> Result<Vec<Tail>> {
        let mut tails = Vec::new();
        for (index, (tail, batch)) in channels.tails.iter().enumerate() {
            // A batched tail is started when a batch is sent, not per event. A tail of the
            // worker itself is started per event instead: as a tracer's request it must know
            // not to be tailed in turn (`start_tail`).
            let self_tail = tail
                .worker_entrypoint()
                .is_some_and(|target| ptr::eq(target.worker, self.as_ref()));
            let target = if batch.is_some() && !self_tail {
                if !self.tail_allowed(tail, is_tracer) {
                    continue;
                }
                TailTarget::Channel(Rc::clone(tail))
            } else {
                let Some(worker) = self.start_tail(tail, is_tracer)? else {
                    continue;
                };
                TailTarget::Worker(Some(worker))
            };
            tails.push(Tail {
                streaming: false,
                target,
                batch: *batch,
                batch_key: u32::try_from(index).unwrap_or(u32::MAX),
            });
        }
        for tail in &channels.streaming_tails {
            if let Some(worker) = self.start_tail(tail, is_tracer)? {
                tails.push(Tail {
                    streaming: true,
                    target: TailTarget::Worker(Some(worker)),
                    batch: None,
                    batch_key: u32::MAX,
                });
            }
        }
        Ok(tails)
    }

    /// Whether the tail `tail` may be started for an event that is (`is_tracer`) or is not a
    /// tail worker's.
    fn tail_allowed(self: &Rc<Self>, tail: &Rc<dyn Channel>, is_tracer: bool) -> bool {
        match tail.worker_entrypoint() {
            Some(target) if target.worker.broken.get() || target.worker.is_removed() => false,
            Some(target) if ptr::eq(target.worker, self.as_ref()) => !is_tracer,
            _ => true,
        }
    }

    /// Starts a tail worker for one of this worker's events: a request or an onHibernate handler.
    /// A tail that is an entrypoint of this same worker is started as a tracer, and not at all
    /// when the event being tailed is already a tracer's: a worker tailing itself must not
    /// recurse. Only the direct self-reference is caught; a cycle through another worker is not.
    fn start_tail(
        self: &Rc<Self>,
        tail: &Rc<dyn Channel>,
        is_tracer: bool,
    ) -> Result<Option<KjOwn<WorkerInterface>>> {
        let metadata = ffi::new_request_metadata(KjMaybe::None, KjMaybe::None);
        match tail.worker_entrypoint() {
            // A tail worker that cannot handle requests is skipped rather than failing the
            // request it tails, and so is one the admin channel removed: its channel would
            // refuse every invocation from here on.
            Some(target) if target.worker.broken.get() || target.worker.is_removed() => Ok(None),
            Some(target) if ptr::eq(target.worker, self.as_ref()) => {
                if is_tracer {
                    return Ok(None);
                }
                let props = target.props.map(ffi::frankenvalue_clone);
                self.start_request(target.entrypoint, props, None, metadata, true)
                    .map(Some)
            }
            _ => tail.start_request(metadata).map(Some),
        }
    }

    /// This instance's cluster address, if in a cluster.
    pub fn cluster_address(&self) -> Option<String> {
        let channels = self.channels.borrow();
        let server = channels.as_ref()?.server.upgrade()?;
        server.cluster().map(|node| node.own_address().to_owned())
    }

    /// The token of `entrypoint` with `props` bound, as the runtime encodes it.
    fn token(
        &self,
        entrypoint: Option<&str>,
        props: Option<&Frankenvalue>,
        persistent: Persistent,
        usage: TokenUsage,
    ) -> Result<KjOwn<PendingToken>> {
        let cluster_address = self.cluster_address();
        Ok(ffi::factory_encode_subrequest_token(
            self.factory.raw(),
            self.transferable_name()?,
            entrypoint.into(),
            props.into(),
            persistent,
            usage,
            cluster_address.as_deref().into(),
        )?)
    }
}

/// Counts one request against its worker while the `WorkerInterface` it handed out lives, and
/// wakes the removal drain when the last one is dropped.
struct RequestGuard {
    worker: Rc<WorkerService>,
}

impl RequestGuard {
    fn new(worker: &Rc<WorkerService>) -> Self {
        worker.active_requests.set(worker.active_requests.get() + 1);
        Self {
            worker: Rc::clone(worker),
        }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        let worker = &self.worker;
        worker.active_requests.set(worker.active_requests.get() - 1);
        if worker.active_requests.get() == 0
            && let Some(waiter) = worker.requests_empty.borrow_mut().take()
        {
            let _ = waiter.send(());
        }
    }
}

/// One entrypoint of a worker, with props bound or, for a `ctx.exports` template, not yet.
///
/// `persistent` is set only for a channel that came from `ctx.exports` in a worker with
/// `allow_irrevocable_stub_storage`, or was restored from a token that recorded that.
struct EntrypointChannel {
    worker: Rc<WorkerService>,
    /// `None` is the default entrypoint.
    entrypoint: Option<String>,
    props: Option<KjOwn<Frankenvalue>>,
    persistent: Persistent,
}

impl Channel for EntrypointChannel {
    fn start_request(
        &self,
        mut metadata: KjOwn<RequestMetadata>,
    ) -> Result<KjOwn<WorkerInterface>> {
        // A restored persistent stub tells the target so that it re-verifies that it still allows
        // persistent stubs; a bit already set by an outer hop is kept.
        ffi::request_metadata_set_from_persistent_stub(metadata.as_mut(), self.persistent);
        // A template called without props runs with empty props.
        let props = self.props.as_deref().map(ffi::frankenvalue_clone);
        self.worker
            .start_request(self.entrypoint.as_deref(), props, None, metadata, false)
    }

    fn require_allows_transfer(&self) -> Result<()> {
        self.worker.transferable_name().map(drop)
    }

    fn token(&self, usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        self.worker.token(
            self.entrypoint.as_deref(),
            self.props.as_deref(),
            self.persistent,
            usage,
        )
    }

    /// Specializes a `ctx.exports` template; a channel that already has props cannot be.
    fn for_props(
        &self,
        props: KjOwn<Frankenvalue>,
        persistent: Persistent,
    ) -> Result<Rc<dyn Channel>> {
        if self.props.is_some() {
            return Err(kj::failed!("can't override props for this service"));
        }
        Ok(Rc::new(Self {
            worker: Rc::clone(&self.worker),
            entrypoint: self.entrypoint.clone(),
            props: Some(props),
            persistent,
        }))
    }

    fn worker_entrypoint(&self) -> Option<WorkerEntrypoint<'_>> {
        Some(WorkerEntrypoint {
            worker: &self.worker,
            entrypoint: self.entrypoint.as_deref(),
            props: self.props.as_deref(),
        })
    }
}

/// One Durable Object class of a worker, with props bound or, for a `ctx.exports` template, not
/// yet.
struct ActorClassImpl {
    worker: Rc<WorkerService>,
    class_name: String,
    props: Option<KjOwn<Frankenvalue>>,
    persistent: Persistent,
}

impl ActorClass for ActorClassImpl {
    fn new_actor(&self, request: NewActor<'_>) -> Result<KjOwn<ffi::ActorHandle>> {
        if self.worker.broken.get() {
            return Err(invalid_config_error());
        }
        // A template used without props constructs the actor with empty props.
        let props = self.props.as_deref().map(ffi::frankenvalue_clone);
        ffi::worker_new_actor(
            &self.worker.worker,
            &self.class_name,
            props.into(),
            request.id,
            request.storage,
            &request.spec,
            request.hooks,
            request.hibernation_manager.into(),
            request.container.into(),
        )
        .map_err(Into::into)
    }

    /// Props are not passed per request: the actor was constructed with them.
    fn start_request(
        &self,
        metadata: KjOwn<RequestMetadata>,
        actor: Rc<KjOwn<ffi::ActorHandle>>,
    ) -> Result<KjOwn<WorkerInterface>> {
        self.worker
            .start_request(Some(&self.class_name), None, Some(actor), metadata, false)
    }

    fn run_on_hibernate<'a>(
        &'a self,
        metadata: KjOwn<RequestMetadata>,
        actor: &'a ffi::ActorHandle,
    ) -> LocalBoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.worker.resolve_remote_namespaces().await?;
            let channels = self.worker.channels()?;
            let tails = self.worker.start_tails(&channels, false)?;
            Ok(ffi::worker_run_actor_on_hibernate(
                &self.worker.worker,
                actor,
                &self.class_name,
                Box::new(ChannelFactory(channels)),
                WorkerInterfaceList::new(tails),
                metadata,
            )
            .await?)
        })
    }

    fn require_allows_transfer(&self) -> Result<()> {
        self.worker.transferable_name().map(drop)
    }

    /// A template (no props) is not serializable: `ctx.exports` classes must be specialized
    /// before they can be sent anywhere.
    fn token(&self, usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        let service_name = self.worker.transferable_name()?;
        let props = self
            .props
            .as_deref()
            .ok_or_else(|| kj::failed!("an unspecialized loopback actor class has no token"))?;
        Ok(ffi::factory_encode_actor_class_token(
            self.worker.factory.raw(),
            service_name,
            &self.class_name,
            Some(props).into(),
            self.persistent,
            usage,
        )?)
    }

    fn for_props(
        &self,
        props: KjOwn<Frankenvalue>,
        persistent: Persistent,
    ) -> Result<Rc<dyn ActorClass>> {
        if self.props.is_some() {
            return Err(kj::failed!("can't override props for this actor class"));
        }
        Ok(Rc::new(Self {
            worker: Rc::clone(&self.worker),
            class_name: self.class_name.clone(),
            props: Some(props),
            persistent,
        }))
    }
}

impl LinkedChannels {
    fn subrequest(&self, channel: u32) -> Result<&Rc<dyn Channel>> {
        channel
            .checked_sub(self.first_subrequest)
            .and_then(|index| self.subrequest.get(index as usize))
            .ok_or_else(|| kj::failed!("invalid subrequest channel number"))
    }

    fn namespace(&self, channel: u32) -> Result<&Namespace> {
        self.actor
            .get(channel as usize)
            .ok_or_else(|| kj::failed!("invalid actor channel number"))?
            .as_ref()
            .ok_or_else(|| kj::failed!("jsg.Error: Actor namespace configuration was invalid."))
    }
}

impl ChannelFactory {
    /// With props, the channel must be a `ctx.exports` template to specialize.
    pub(crate) fn subrequest_channel(
        &self,
        channel: u32,
        props: KjMaybe<KjOwn<Frankenvalue>>,
        persistent: bool,
    ) -> Result<Box<SubrequestChannel>> {
        let target = self.0.subrequest(channel)?;
        Ok(SubrequestChannel::new(match Option::from(props) {
            Some(props) => target.for_props(props, persistent)?,
            None => Rc::clone(target),
        }))
    }

    pub(crate) fn global_actor(
        &self,
        channel: u32,
        id: KjOwn<ActorIdHandle>,
        persistent: bool,
    ) -> Result<Box<SubrequestChannel>> {
        let namespace = self.0.namespace(channel)?;
        // The bindings compiler only makes durable bindings to durable namespaces.
        if namespace.unique_key().is_none() {
            return Err(kj::failed!(
                "expected a durable namespace on this actor channel"
            ));
        }
        Ok(SubrequestChannel::new(namespace.channel(id, persistent)))
    }

    pub(crate) fn colo_local_actor(
        &self,
        channel: u32,
        id: &str,
    ) -> Result<Box<SubrequestChannel>> {
        let namespace = self.0.namespace(channel)?;
        if namespace.unique_key().is_some() {
            return Err(kj::failed!(
                "expected an ephemeral namespace on this actor channel"
            ));
        }
        Ok(SubrequestChannel::new(namespace.channel_by_name(id, false)))
    }

    pub(crate) fn actor_class(
        &self,
        channel: u32,
        props: KjMaybe<KjOwn<Frankenvalue>>,
        persistent: bool,
    ) -> Result<Box<ActorClassChannel>> {
        let class = channel
            .checked_sub(self.0.first_actor_class)
            .and_then(|index| self.0.actor_class.get(index as usize))
            .ok_or_else(|| kj::failed!("invalid actor class channel number"))?;
        Ok(ActorClassChannel::new(match Option::from(props) {
            Some(props) => class.for_props(props, persistent)?,
            None => Rc::clone(class),
        }))
    }

    pub(crate) fn cache_channel(&self) -> Result<Box<SubrequestChannel>> {
        let cache = self.0.cache.clone();
        Ok(SubrequestChannel::new(cache.ok_or_else(|| {
            kj::failed!("jsg.Error: No Cache was configured")
        })?))
    }

    pub(crate) fn access_binding_channel(&self) -> KjMaybe<u32> {
        self.0.access_binding_channel.into()
    }

    pub(crate) fn abort_all_actors(&self, reason: KjMaybe<&ffi::Exception>) {
        let reason = Option::<&ffi::Exception>::from(reason).map(crate::Error::from);
        if let Some(server) = self.0.server.upgrade() {
            server.abort_all_actors(reason.as_ref());
        }
    }

    pub(crate) fn delete_all_actors(&self, reason: KjMaybe<&ffi::Exception>) -> Result<()> {
        let reason = Option::<&ffi::Exception>::from(reason).map(crate::Error::from);
        match self.0.server.upgrade() {
            Some(server) => server.delete_all_actors(reason.as_ref()),
            None => Ok(()),
        }
    }

    pub(crate) async fn evict_all_actors_for_test(&self, hibernate: bool) -> Result<()> {
        let namespaces = self.0.actor.iter().flatten();
        let evictions = namespaces.map(|namespace| namespace.evict_all_for_test(hibernate));
        futures::future::try_join_all(evictions).await?;
        Ok(())
    }

    /// A dynamic worker unloads. A static worker cannot be replaced, so the call fails; the
    /// runtime treats that failure as fatal and the process ends.
    pub(crate) fn abort_isolate(&self, reason: &str) -> Result<()> {
        match &self.0.abort_isolate {
            Some(abort) => {
                abort();
                Ok(())
            }
            None => Err(kj::failed!(
                "abortIsolate() called, terminating process; reason = {reason}"
            )),
        }
    }

    pub(crate) fn load_isolate(
        &self,
        loader_channel: u32,
        name: KjMaybe<&str>,
        source: KjOwn<DynamicSource>,
    ) -> Result<Box<WorkerStub>> {
        let loader = self
            .0
            .worker_loaders
            .get(loader_channel as usize)
            .ok_or_else(|| kj::failed!("invalid worker loader channel number"))?;
        Ok(Box::new(WorkerStub(loader.load(name.into(), source)?)))
    }

    pub(crate) fn has_debug_port(&self) -> bool {
        self.0.has_debug_port
    }
}

/// See `bench_clock_now` in bridge.rs.
pub fn bench_clock_now() -> ffi::StartupPhaseTiming {
    let now = bench_core::clock::now();
    ffi::StartupPhaseTiming {
        wall_ns: now.wall_ns,
        cpu_ns: now.cpu_ns,
    }
}

/// The timing of a start, as the factory measured it.
fn startup_timing(timing: ffi::WorkerStartupTiming) -> bench_core::startup::StartupTiming {
    let phase = |phase: ffi::StartupPhaseTiming| bench_core::Timing {
        wall_ns: phase.wall_ns,
        cpu_ns: phase.cpu_ns,
    };
    bench_core::startup::StartupTiming {
        isolate: phase(timing.isolate),
        script: phase(timing.script),
        worker: phase(timing.worker),
        total: phase(timing.total),
    }
}
