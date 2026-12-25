// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The admin channel's changes to the service graph (`addWorker`): compiling a Worker the config
//! does not have, linking it, and serving it.
//!
//! The channel's policy checks (the size of the message, Durable Object topology, the binding
//! limits) are the factory's: they read the `config::Worker` as the RPC received it, before it is
//! copied here. What depends on the graph is here: the digest that makes an add idempotent, the
//! name that must not be a configured service's, and the queue that serializes the changes.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::rc::Weak;
use std::time::Duration;

use futures::FutureExt;
use futures::channel::oneshot;
use hashlink::LinkedHashMap;
use kj_rs::KjMaybe;
use workerd_capnp::worker;

use crate::Result;
use crate::actor;
use crate::bindings::ActorConfig;
use crate::bridge::ffi;
use crate::bridge::ffi::AddWorkerOutcome;
use crate::bridge::ffi::MoveActorsOutcome;
use crate::bridge::ffi::RemoveWorkerOutcome;
use crate::bridge::ffi::RepointBindingOutcome;
use crate::channels::ServerHandle;
use crate::config::RemovalDrain;
use crate::config::Reporter;
use crate::config::Server;
use crate::config::Service;
use crate::config::collect_dynamic_actor_configs;
use crate::config::read_words;
use crate::worker::WorkerService;

/// The most changes that may be queued or running at once.
const MAX_PENDING_CHANGES: usize = 4;
/// The most errors a failed change reports: a worker with thousands of bad bindings is checked
/// no further.
const MAX_ERRORS: usize = 64;

/// What the admin channel changed, and the queue that serializes the changes.
#[derive(Default)]
pub struct AdminState {
    /// The digest each dynamically added service was added with, by name.
    loaded: RefCell<LinkedHashMap<String, Vec<u8>>>,
    /// The changes queued or running.
    pending: Cell<usize>,
    /// The change that runs, and the ones queued behind it.
    queue: RefCell<Queue>,
}

/// The changes queued for the graph, in the order their requests arrived: a change can be a
/// durably stored decision's replay, so the order is part of what the admin channel means.
/// `futures::lock::Mutex` promises no order.
#[derive(Default)]
struct Queue {
    /// Whether a change holds the turn.
    running: bool,
    /// The changes waiting for the turn, oldest first: it is handed over in this order.
    waiters: VecDeque<Queued>,
}

/// One change waiting for the turn.
struct Queued {
    /// Set by the hand-over: the change the turn was handed to may have gone away before its
    /// next poll.
    granted: Rc<Cell<bool>>,
    sender: oneshot::Sender<()>,
}

impl Queue {
    /// Hands the turn to the oldest change still waiting; `false` if none is.
    fn hand_over(&mut self) -> bool {
        while let Some(queued) = self.waiters.pop_front() {
            if queued.sender.send(()).is_ok() {
                queued.granted.set(true);
                return true;
            }
            // The request that queued it went away: its turn goes to the next one.
        }
        false
    }
}

impl AdminState {
    /// Places one change in the queue, or `None` when the queue is full. The turn is held until
    /// the guard drops, whether the change ran or was cancelled.
    fn reserve(&self) -> Option<Turn<'_>> {
        if self.pending.get() >= MAX_PENDING_CHANGES {
            return None;
        }
        self.pending.set(self.pending.get() + 1);
        let mut queue = self.queue.borrow_mut();
        let granted = Rc::new(Cell::new(false));
        let waiting = if queue.running {
            let (sender, receiver) = oneshot::channel();
            queue.waiters.push_back(Queued {
                granted: Rc::clone(&granted),
                sender,
            });
            Some(receiver)
        } else {
            queue.running = true;
            granted.set(true);
            None
        };
        Some(Turn {
            state: self,
            granted,
            waiting,
        })
    }

    /// The digest `name` was added with, if it was.
    fn loaded_digest(&self, name: &str) -> Option<Vec<u8>> {
        self.loaded.borrow().get(name).cloned()
    }

    /// Whether a worker named `name` was added dynamically.
    #[must_use]
    pub fn is_dynamic(&self, name: &str) -> bool {
        self.loaded.borrow().contains_key(name)
    }

    /// Forgets that `name` was added dynamically: its digest and the name go with the worker.
    fn forget(&self, name: &str) {
        self.loaded.borrow_mut().remove(name);
    }

    /// Records that `name` is served by the worker `digest` was added for.
    fn record_added(&self, name: String, digest: Vec<u8>) {
        self.loaded.borrow_mut().insert(name, digest);
    }
}

/// One change's place in the queue, given back when it drops.
struct Turn<'a> {
    state: &'a AdminState,
    /// Whether the turn is this change's: taken at once, or handed over to it.
    granted: Rc<Cell<bool>>,
    /// Waits for the change ahead, for one that waits rather than runs at once.
    waiting: Option<oneshot::Receiver<()>>,
}

impl Turn<'_> {
    /// Waits for the change ahead, in the order the requests arrived.
    async fn wait(mut self) -> Self {
        if let Some(receiver) = self.waiting.take() {
            let _ = receiver.await;
        }
        self
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut queue = self.state.queue.borrow_mut();
        if self.granted.get() {
            // The turn ends here, or goes to the next change.
            if !queue.hand_over() {
                queue.running = false;
            }
        }
        // Otherwise its request went away before its turn came: its entry is skipped when the
        // turn reaches it.
        self.state.pending.set(self.state.pending.get() - 1);
    }
}

/// The errors a change reports, collected rather than reported: an `addWorker` that fails hands
/// them to its caller, and the server serves on.
#[derive(Default)]
struct CollectedErrors {
    errors: RefCell<Vec<String>>,
    truncated: Cell<bool>,
}

impl CollectedErrors {
    /// A reporter for the change: its errors are collected (the first [`MAX_ERRORS`]), its
    /// warnings go to the server's.
    fn reporter(self: &Rc<Self>, server: &Rc<Server>) -> Reporter {
        let errors = Rc::clone(self);
        let warnings = Rc::clone(server);
        Reporter::new(
            Box::new(move |message| {
                let mut collected = errors.errors.borrow_mut();
                if collected.len() < MAX_ERRORS {
                    collected.push(message);
                } else {
                    errors.truncated.set(true);
                }
            }),
            Box::new(move |message| warnings.report().warning(message)),
            false,
        )
    }

    /// The errors collected, one per line, or `None` if there were none.
    fn message(&self) -> Option<String> {
        let errors = self.errors.borrow();
        if errors.is_empty() {
            return None;
        }
        let mut message = errors.join("\n");
        if self.truncated.get() {
            message.push_str(&format!("\nValidation stopped after {MAX_ERRORS} errors."));
        }
        Some(message)
    }
}

impl AddWorkerOutcome {
    fn added() -> Self {
        Self {
            status: 0,
            message: String::new(),
        }
    }

    fn already_loaded() -> Self {
        Self {
            status: 1,
            message: String::new(),
        }
    }

    fn error(message: impl Into<String>) -> Self {
        Self {
            status: 2,
            message: message.into(),
        }
    }

    fn restart_required(message: impl Into<String>) -> Self {
        Self {
            status: 3,
            message: message.into(),
        }
    }
}

impl Server {
    /// The admin channel's `addWorker`: compiles `words` (an encoded `config::Worker`) into a
    /// worker named `service_name`, links it into the graph and starts serving it.
    ///
    /// `digest` identifies the configuration: adding the same digest again answers that it was
    /// already loaded, and a different one that a restart is required, since a serving name
    /// cannot be remade.
    #[expect(clippy::too_many_lines, reason = "the add: validate, compile, link")]
    pub(crate) async fn add_worker(
        self: &Rc<Self>,
        service_name: String,
        digest: Vec<u8>,
        words: Vec<u64>,
    ) -> Result<AddWorkerOutcome> {
        let Some(turn) = self.admin().reserve() else {
            return Ok(AddWorkerOutcome::error("addWorker queue is full."));
        };
        let _turn = turn.wait().await;

        if let Some(loaded) = self.admin().loaded_digest(&service_name) {
            return Ok(if loaded == digest {
                AddWorkerOutcome::already_loaded()
            } else {
                AddWorkerOutcome::restart_required(
                    "A Worker with this serviceName is already loaded.",
                )
            });
        }
        if self.graph().is_configured(&service_name) {
            return Ok(AddWorkerOutcome::restart_required(
                "A static service with this serviceName already exists.",
            ));
        }

        let message = match read_words(&words) {
            Ok(message) => message,
            Err(error) => return Ok(AddWorkerOutcome::error(error.to_string())),
        };
        let conf = match message.get_root::<worker::Reader<'_>>() {
            Ok(conf) => conf,
            Err(error) => return Ok(AddWorkerOutcome::error(error.to_string())),
        };

        let errors = Rc::new(CollectedErrors::default());
        let report = errors.reporter(self);

        // What the Worker configures for its Durable Objects is the Worker's own: its storage
        // must be a disk this instance can write to, or the classes would hold their objects in
        // memory, and under a unique key no other namespace of this instance may have.
        let configs = match collect_dynamic_actor_configs(
            &service_name,
            conf,
            self.factory().experimental(),
            &report,
        ) {
            Ok(configs) => configs,
            Err(error) => return Ok(AddWorkerOutcome::error(error.to_string())),
        };
        for config in configs.values() {
            let ActorConfig::Durable { unique_key, .. } = config else {
                continue;
            };
            // A key a removed Worker's namespace still holds waits for its handoff to complete,
            // bounded by the removal's stop timeout.
            if let Err(message) = self.claim_unique_key(unique_key).await {
                return Ok(AddWorkerOutcome::error(message));
            }
        }
        if let Some(disk) = durable_object_disk(conf)
            && !self.disk_is_writable(&disk)
        {
            return Ok(AddWorkerOutcome::error(format!(
                "The Worker's durableObjectStorage names the disk service \"{disk}\", but that \
                 service is not a writable disk of this instance."
            )));
        }

        let worker = match WorkerService::new_from_flat(
            Rc::clone(self.factory()),
            &service_name,
            conf,
            &words,
            self.actor_configs(),
            &configs,
            &report,
        )
        .await
        {
            Ok(worker) => worker,
            Err(error) => return Ok(AddWorkerOutcome::error(error.description())),
        };
        if let Some(message) = errors.message() {
            return Ok(AddWorkerOutcome::error(message));
        }

        // The worker serves itself too (a binding to its own service name), so it enters the
        // graph before it is linked; a failed link takes it back out.
        self.graph()
            .insert_dynamic(service_name.clone(), Service::Worker(Rc::clone(&worker)));
        let unlink = |message: &str| {
            self.graph().remove_dynamic(&service_name);
            if let Some(node) = self.cluster() {
                for (_, namespace) in worker.namespaces() {
                    if let Some(unique_key) = namespace.unique_key() {
                        node.forget_namespace_publishing(unique_key);
                    }
                }
            }
            worker.unlink();
            Ok(AddWorkerOutcome::error(message))
        };
        // A clustered Worker's namespaces join the cluster before their storage opens: outside
        // it they would run a copy of every object here, beside its peers' copies.
        if let Some(node) = self.cluster() {
            for (_, namespace) in worker.namespaces() {
                namespace.set_cluster(Rc::clone(node));
            }
        }
        if let Err(error) = self.link_worker(&service_name, &worker, &report) {
            return unlink(error.description());
        }
        if let Some(message) = errors.message() {
            return unlink(&message);
        }

        self.register_namespaces(&worker);
        if let Some(node) = self.cluster() {
            node.publish_namespaces().await;
        }
        self.adopt_worker_alarms(&worker).await;
        self.admin().record_added(service_name, digest);
        Ok(AddWorkerOutcome::added())
    }

    /// The admin channel's `repointBinding`: points a remote binding of `service_name` at
    /// `target_service` on the instance advertising `address`, without reloading the Worker.
    pub(crate) fn repoint_binding(
        &self,
        service_name: &str,
        binding_name: &str,
        target_service: &str,
        address: &str,
    ) -> RepointBindingOutcome {
        if service_name.is_empty()
            || binding_name.is_empty()
            || target_service.is_empty()
            || address.is_empty()
        {
            return RepointBindingOutcome {
                status: 3,
                message: "serviceName, bindingName, targetService and address must not be empty."
                    .to_owned(),
            };
        }
        let Some(service) = self.graph().get(service_name) else {
            return RepointBindingOutcome {
                status: 1,
                message: String::new(),
            };
        };
        let Some(worker) = service.as_worker() else {
            return RepointBindingOutcome {
                status: 3,
                message: format!("Service \"{service_name}\" is not a Worker."),
            };
        };
        match worker.repoint_binding(binding_name, target_service, address) {
            None => RepointBindingOutcome {
                status: 1,
                message: String::new(),
            },
            Some(Err(())) => RepointBindingOutcome {
                status: 2,
                message: String::new(),
            },
            Some(Ok(())) => RepointBindingOutcome {
                status: 0,
                message: String::new(),
            },
        }
    }

    /// The admin channel's `moveActors`: hands about `share` of the Durable Objects this
    /// instance leads for `service_name`'s clustered namespaces to the live holder of those
    /// namespaces advertising `address`, hottest first by recent request heat, and answers how
    /// many moved. Each object is handed off like a removal's: WebSockets close with 1001, work
    /// in flight finishes within the stop timeout, and the leader record then names the target
    /// at the next epoch, which opens the object from the bucket on its next request. The admin
    /// queue's turn is held only until the objects are marked as handing off, not while their
    /// handoffs run.
    #[expect(
        clippy::too_many_lines,
        reason = "selecting, handing off and recording the moved objects"
    )]
    pub(crate) async fn move_actors(
        self: &Rc<Self>,
        service_name: String,
        share: f32,
        address: String,
        by_heat: bool,
    ) -> MoveActorsOutcome {
        let Some(turn) = self.admin().reserve() else {
            return MoveActorsOutcome::error("moveActors queue is full.");
        };
        let turn = turn.wait().await;
        if service_name.is_empty() || address.is_empty() {
            return MoveActorsOutcome::error("serviceName and address must not be empty.");
        }
        if !share.is_finite() || !(0.0..=1.0).contains(&share) {
            return MoveActorsOutcome::error("share must be a number between 0 and 1.");
        }
        let Some(service) = self.graph().get(&service_name) else {
            return MoveActorsOutcome::not_found();
        };
        let Some(worker) = service.as_worker() else {
            return MoveActorsOutcome::error(format!(
                "Service \"{service_name}\" is not a Worker."
            ));
        };
        let Some(node) = self.cluster() else {
            return MoveActorsOutcome::unavailable();
        };
        let cluster = &node.cluster;
        let now = ::cluster::now_ms();
        if cluster.peers(now).await.is_err() {
            return MoveActorsOutcome::unavailable();
        }
        let namespaces: Vec<(Rc<actor::ActorNamespace>, String)> = worker
            .namespaces()
            .into_iter()
            .filter_map(|(_, namespace)| {
                let unique_key = namespace.unique_key()?.to_owned();
                namespace
                    .cluster()
                    .is_some()
                    .then_some((namespace, unique_key))
            })
            .collect();
        if namespaces.is_empty() {
            return MoveActorsOutcome::moved(0);
        }
        let Some(target) = node.node_for_address(&address).await else {
            return MoveActorsOutcome::unavailable();
        };
        if target == cluster.node() {
            return MoveActorsOutcome::error("address is this instance's own.");
        }
        for (_, unique_key) in &namespaces {
            let hash = ::cluster::namespace_hash(unique_key);
            if !cluster.is_holder(&target, &hash, now) {
                return MoveActorsOutcome::unavailable();
            }
        }
        let mut candidates: Vec<(Rc<actor::ActorNamespace>, String, String, f64)> = Vec::new();
        for (namespace, unique_key) in &namespaces {
            for (key, heat) in namespace.led_roots() {
                // An object moved recently is not selected again until the cooldown passes, so
                // successive rebalances do not bounce it between members.
                if self.actor_moved_recently(unique_key, &key, now) {
                    continue;
                }
                candidates.push((Rc::clone(namespace), unique_key.clone(), key, heat.at(now)));
            }
        }
        let total = candidates.len();
        if total == 0 || share == 0.0 {
            return MoveActorsOutcome::moved(0);
        }
        candidates.sort_by(|a, b| {
            b.3.total_cmp(&a.3)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
        let count = if by_heat {
            heat_count(&candidates, share)
        } else {
            share_count(total, share)
        };
        let mut groups: Vec<(Rc<actor::ActorNamespace>, Vec<String>)> = Vec::new();
        let chosen: Vec<_> = candidates.into_iter().take(count).collect();
        for (namespace, _, key, _) in &chosen {
            if let Some((_, keys)) = groups.iter_mut().find(|(ns, _)| Rc::ptr_eq(ns, namespace)) {
                keys.push(key.clone());
            } else {
                groups.push((Rc::clone(namespace), vec![key.clone()]));
            }
        }
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(actor::HANDOFFS_AT_ONCE));
        let moved = Rc::new(Cell::new(0u32));
        let moved_objects: Rc<RefCell<Vec<MovedActor>>> = Rc::default();
        let mut handoffs: Vec<futures::future::LocalBoxFuture<'static, ()>> = Vec::new();
        for (namespace, keys) in groups {
            let unique_key = namespace.unique_key().unwrap_or_default().to_owned();
            let service = namespace.service();
            let class_name = namespace.class_name();
            for (key, handoff) in namespace.hand_off_to(&keys, &target, &slots) {
                let moved = Rc::clone(&moved);
                let moved_objects = Rc::clone(&moved_objects);
                let actor = MovedActor {
                    unique_key: unique_key.clone(),
                    service: service.clone(),
                    class_name: class_name.clone(),
                    key,
                };
                handoffs.push(
                    async move {
                        if handoff.await {
                            moved.set(moved.get() + 1);
                            moved_objects.borrow_mut().push(actor);
                        }
                    }
                    .boxed_local(),
                );
            }
        }
        // Every selected object is marked as handing off and its handoff is under way. The one
        // thing the queue is there to serialize is done: waiting for the handoffs, which wait
        // for the requests in flight (seconds under load), must not hold up an `addWorker`,
        // `removeWorker` or other admin change queued behind this move. A removal of the same
        // service now waits for these handoffs (`ActorNamespace::handoffs`) rather than
        // starting another handoff of the same object.
        drop(turn);
        futures::future::join_all(handoffs).await;
        let moved_objects: Vec<MovedActor> = moved_objects.borrow_mut().drain(..).collect();
        let now = ::cluster::now_ms();
        for actor in &moved_objects {
            self.note_actor_moved(&actor.unique_key, &actor.key, now);
        }
        // The member that received the objects keeps the same cooldown, so it does not hand
        // them straight back.
        self.note_moved_on_target(&target, &address, &moved_objects)
            .await;
        MoveActorsOutcome::moved(moved.get())
    }

    /// Tells the member `target` that `moveActors` moved `moved` to it, so its own `moveActors`
    /// leaves them alone for the cooldown. A failure is logged: the local guard still holds.
    async fn note_moved_on_target(&self, target: &str, address: &str, moved: &[MovedActor]) {
        if moved.is_empty() {
            return;
        }
        let Some(cluster) = self.cluster() else {
            return;
        };
        let Some(actual) = cluster.cluster.address(target, ::cluster::now_ms()) else {
            tracing::warn!("cluster: telling {target} of moved objects: it is not live");
            return;
        };
        let connection = match cluster.connection(target, &actual).await {
            Ok(connection) => connection,
            Err(e) => {
                tracing::warn!("cluster: telling {target} of moved objects at {address}: {e}");
                return;
            }
        };
        let mut by_class: std::collections::HashMap<(&str, &str), Vec<String>> =
            std::collections::HashMap::new();
        for actor in moved {
            by_class
                .entry((&actor.service, &actor.class_name))
                .or_default()
                .push(actor.key.clone());
        }
        for ((service, class_name), actors) in by_class {
            if let Err(e) =
                ffi::rpc_client_note_actors_moved(&connection.client, service, class_name, actors)
                    .await
            {
                tracing::warn!(
                    "cluster: telling {target} of moved objects: {}",
                    crate::Error::from(e).description()
                );
                return;
            }
        }
    }

    /// Whoever serves a namespace now schedules its alarms: entries in the index left by an
    /// earlier holder (a removed Worker, on this instance or another) move here and arm the
    /// namespace's storage.
    async fn adopt_worker_alarms(&self, worker: &WorkerService) {
        let Some(node) = self.cluster().cloned() else {
            return;
        };
        for (_, namespace) in worker.namespaces() {
            if let Some(unique_key) = namespace.unique_key()
                && namespace.cluster().is_some()
            {
                node.adopt_alarms(unique_key, &namespace).await;
            }
        }
    }
}

impl MoveActorsOutcome {
    fn moved(count: u32) -> Self {
        Self {
            status: 0,
            moved: count,
            message: String::new(),
        }
    }

    fn not_found() -> Self {
        Self {
            status: 1,
            moved: 0,
            message: String::new(),
        }
    }

    fn unavailable() -> Self {
        Self {
            status: 2,
            moved: 0,
            message: String::new(),
        }
    }

    fn error(message: impl Into<String>) -> Self {
        Self {
            status: 3,
            moved: 0,
            message: message.into(),
        }
    }
}

impl RemoveWorkerOutcome {
    fn removed() -> Self {
        Self {
            status: 0,
            message: String::new(),
        }
    }

    fn not_found() -> Self {
        Self {
            status: 1,
            message: String::new(),
        }
    }

    fn error(message: impl Into<String>) -> Self {
        Self {
            status: 2,
            message: message.into(),
        }
    }

    fn restart_required(message: impl Into<String>) -> Self {
        Self {
            status: 3,
            message: message.into(),
        }
    }
}

impl Server {
    /// The admin channel's `removeWorker`: takes the dynamically added worker `service_name` out
    /// of the graph — the name is free for another add — and drains what is still running in the
    /// background before unlinking it. It answers at once. A worker with clustered Durable
    /// Objects serves on until they are handed off: a request for one of them waits for its
    /// handoff and follows it to its next leader. Its invocations fail from then on, or at once
    /// for a worker with none.
    pub(crate) async fn remove_worker(
        self: &Rc<Self>,
        service_name: String,
    ) -> Result<RemoveWorkerOutcome> {
        let Some(turn) = self.admin().reserve() else {
            return Ok(RemoveWorkerOutcome::error("removeWorker queue is full."));
        };
        let _turn = turn.wait().await;

        if !self.admin().is_dynamic(&service_name) {
            return Ok(if self.graph().is_configured(&service_name) {
                RemoveWorkerOutcome::restart_required(
                    "Only dynamically-added Workers can be removed.",
                )
            } else {
                RemoveWorkerOutcome::not_found()
            });
        }
        // Everything below is synchronous, so a cancelled request cannot leave the removal
        // half-done: once the graph and the digest are clean, the name is free.
        let Some(service) = self.graph().remove_dynamic(&service_name) else {
            return Ok(RemoveWorkerOutcome::not_found());
        };
        let Service::Worker(worker) = &service else {
            self.graph().insert_dynamic(service_name, service);
            return Ok(RemoveWorkerOutcome::error(
                "Internal error: a dynamic service is not a Worker.",
            ));
        };
        self.admin().forget(&service_name);
        let namespaces: Vec<_> = worker
            .namespaces()
            .into_iter()
            .map(|(_, namespace)| namespace)
            .collect();
        let deadlines = self.cluster().map(|node| node.handoff_deadlines());
        let clustered: Vec<_> = namespaces
            .iter()
            .filter(|namespace| namespace.cluster().is_some())
            .cloned()
            .collect();
        for namespace in &namespaces {
            namespace.begin_removal();
        }
        // The whole handoff, bound by the stop timeout: an add waiting for the keys gives up past
        // it rather than hold the admin queue.
        self.begin_releasing(worker, deadlines.map(|deadlines| deadlines.stop));
        let handoff = match deadlines {
            Some(deadlines) if !clustered.is_empty() => {
                // Every object is marked as being handed off before anything else runs, so a
                // request for one waits for the handoff rather than start at the old epoch, and
                // the worker serves on until the handoff ends (`drain_removed_worker`).
                let handoff = actor::hand_off_all(clustered.clone(), deadlines);
                self.depart(service_name.clone(), Rc::clone(worker));
                Some(Handoff {
                    namespaces: clustered,
                    handoff: handoff.boxed_local(),
                })
            }
            _ => {
                worker.begin_removal();
                None
            }
        };
        self.drain_removed_worker(Rc::clone(worker), handoff);
        Ok(RemoveWorkerOutcome::removed())
    }

    /// Hands off the clustered objects the removed `worker` leads and waits, in the background,
    /// for what it still runs to finish, then unlinks it: its channels (and the references to
    /// the graph) go, the worker is destroyed, and its `uniqueKey`s are free. The handoff starts
    /// at once, bounded by the stop's deadlines: it lets the objects' requests in flight finish
    /// (and commit at their epoch) until the in-flight deadline, closes their WebSockets (1001)
    /// and aborts what they still run then, so a request that never ends (an open WebSocket)
    /// does not hold the handoff or a peer's takeover back. Once it ends the worker is removed:
    /// it starts no request from then on, and its namespaces leave this instance. Cancelled by
    /// the server's teardown, the wait still unlinks.
    fn drain_removed_worker(self: &Rc<Self>, worker: Rc<WorkerService>, handoff: Option<Handoff>) {
        // The guard is made before the task is spawned: a cancelled task may never be polled,
        // and the worker still unlinks.
        let unlink = UnlinkOnDrop {
            worker: Rc::clone(&worker),
            server: Rc::downgrade(self),
        };
        // Weak: a task of the factory's task set must not be what keeps the server, and so the
        // factory, alive.
        let factory = Rc::downgrade(self.factory());
        let done = Rc::new(Cell::new(false));
        let finished = DoneOnDrop(Rc::clone(&done));
        let drain = self.factory().spawn(async move {
            let _unlink = unlink;
            let _finished = finished;
            if let Some(Handoff {
                namespaces,
                handoff,
            }) = handoff
            {
                handoff.await;
                // New invocations fail from now on; a peer's request for one of its objects
                // is still sent on until the worker is unlinked (`Server::finish_removing`).
                worker.begin_removal();
                for namespace in &namespaces {
                    namespace.end_handoff();
                }
            }
            // Requests can start `waitUntil()` tasks, and those can start requests (loopback
            // bindings, tails), so both must be seen empty at once.
            let requests = async {
                loop {
                    while worker.has_active_requests() {
                        worker.requests_empty().await;
                    }
                    if let Err(error) = worker.wait_until_tasks_empty().await {
                        // The drain must not take the server down: report and unlink.
                        tracing::error!("removed worker drain failed: {}", error.description());
                        break;
                    }
                    if !worker.has_active_requests() && !worker.has_wait_until_tasks() {
                        break;
                    }
                }
            };
            requests.await;
            // A turn of its own, so the teardown cannot run inside the turn that finished the
            // worker's last request.
            if let Some(factory) = factory.upgrade() {
                factory.eval_later().await;
            }
        });
        // The shutdown awaits it too, so that a removed worker's work finishes before the
        // process stops. The drains that ended in the meantime go.
        let mut drains = self.removal_drains.borrow_mut();
        drains.retain(|drain| !drain.done.get());
        drains.push(RemovalDrain {
            handle: drain,
            done,
        });
    }
}

/// The handoff of a removed worker's clustered Durable Objects, under way: the worker serves on
/// until it ends.
struct Handoff {
    namespaces: Vec<Rc<actor::ActorNamespace>>,
    handoff: futures::future::LocalBoxFuture<'static, bool>,
}

/// How many of `total` objects a move of `share` (0..1) hands off:
/// rounded, and below 1 leaving at least one object here.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    reason = "share is a float fraction validated to 0..1 and total is a count of objects"
)]
fn share_count(total: usize, share: f32) -> usize {
    if total == 0 || share <= 0.0 {
        return 0;
    }
    let wanted = ((total as f64) * f64::from(share)).round() as usize;
    if share < 1.0 && total > 1 {
        wanted.min(total - 1)
    } else {
        wanted.min(total)
    }
}

/// One object `moveActors` moved, for the cooldown bookkeeping.
struct MovedActor {
    unique_key: String,
    service: String,
    class_name: String,
    key: String,
}

/// How many of the hottest objects, sorted by descending heat, `moveActors` hands off by heat:
/// the fewest whose summed heat reaches `share` of the total, at least one when `share` is above
/// 0 and any heat exists, and below 1 leaving at least one object here.
fn heat_count(
    candidates: &[(Rc<actor::ActorNamespace>, String, String, f64)],
    share: f32,
) -> usize {
    if candidates.is_empty() || share <= 0.0 {
        return 0;
    }
    let total: f64 = candidates.iter().map(|c| c.3.max(0.0)).sum();
    if total <= 0.0 {
        return 0;
    }
    let target = f64::from(share) * total;
    let mut sum = 0.0f64;
    let mut count = 0usize;
    for candidate in candidates {
        if sum >= target {
            break;
        }
        sum += candidate.3.max(0.0);
        count += 1;
    }
    // A fraction below 1 leaves at least one object here, as the count share does.
    if share < 1.0 && candidates.len() > 1 {
        count.min(candidates.len() - 1)
    } else {
        count.max(1).min(candidates.len())
    }
}

/// The disk service the Worker config names for its Durable Objects' storage, if any.
fn durable_object_disk(conf: worker::Reader<'_>) -> Option<String> {
    match conf.get_durable_object_storage().which() {
        Ok(worker::durable_object_storage::Which::LocalDisk(disk)) => disk.ok()?.to_string().ok(),
        _ => None,
    }
}

/// Marks the removal drain's entry as over when it ends, however it ends.
struct DoneOnDrop(Rc<Cell<bool>>);

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// Unlinks the worker when it drops, however the removal drain ends, and frees its `uniqueKey`s
/// (after forgetting this node's alarms for its namespaces).
struct UnlinkOnDrop {
    worker: Rc<WorkerService>,
    server: Weak<Server>,
}

impl Drop for UnlinkOnDrop {
    fn drop(&mut self) {
        if let Some(server) = self.server.upgrade() {
            server.finish_removing(&self.worker);
        }
        self.worker.unlink();
    }
}

/// One `addWorker` request, taken by the C++ handler (`WorkerdAdminImpl`) and run by
/// [`add_worker_task_run`]. It owns the worker's message: the C++ handler copies the request's
/// before starting the task.
pub struct AddWorkerTask {
    server: Weak<Server>,
    service_name: String,
    digest: Vec<u8>,
    words: Vec<u64>,
}

/// The admin channel's `addWorker` (`WorkerdAdmin.addWorker`): takes `words` (an encoded
/// `config::Worker`) for the worker `service_name`, to be added by [`add_worker_task_run`].
pub fn add_worker_task_new(
    handle: &ServerHandle,
    service_name: String,
    digest: Vec<u8>,
    words: Vec<u64>,
) -> Result<Box<AddWorkerTask>> {
    Ok(Box::new(AddWorkerTask {
        server: Rc::downgrade(&handle.server()?),
        service_name,
        digest,
        words,
    }))
}

/// The `addWorker` request `add_worker_task_new` took, run: see [`Server::add_worker`].
pub async fn add_worker_task_run(task: Box<AddWorkerTask>) -> Result<AddWorkerOutcome> {
    let AddWorkerTask {
        server,
        service_name,
        digest,
        words,
    } = *task;
    let server = server
        .upgrade()
        .ok_or_else(|| kj::disconnected!("the server is shutting down"))?;
    server.add_worker(service_name, digest, words).await
}

/// One `removeWorker` request, taken by the C++ handler and run by
/// [`remove_worker_task_run`].
pub struct RemoveWorkerTask {
    server: Weak<Server>,
    service_name: String,
}

/// The admin channel's `removeWorker` (`WorkerdAdmin.removeWorker`): takes the request for the
/// worker `service_name`, to be removed by [`remove_worker_task_run`].
pub fn remove_worker_task_new(
    handle: &ServerHandle,
    service_name: String,
) -> Result<Box<RemoveWorkerTask>> {
    Ok(Box::new(RemoveWorkerTask {
        server: Rc::downgrade(&handle.server()?),
        service_name,
    }))
}

/// The `removeWorker` request `remove_worker_task_new` took, run: see
/// [`Server::remove_worker`].
pub async fn remove_worker_task_run(task: Box<RemoveWorkerTask>) -> Result<RemoveWorkerOutcome> {
    let RemoveWorkerTask {
        server,
        service_name,
    } = *task;
    let server = server
        .upgrade()
        .ok_or_else(|| kj::disconnected!("the server is shutting down"))?;
    server.remove_worker(service_name).await
}

/// One `moveActors` request, taken by the C++ handler and run by [`move_actors_task_run`].
pub struct MoveActorsTask {
    server: Weak<Server>,
    service_name: String,
    share: f32,
    address: String,
    by_heat: bool,
}

/// The admin channel's `moveActors` (`WorkerdAdmin.moveActors`): takes the request, to be run
/// by [`move_actors_task_run`].
pub fn move_actors_task_new(
    handle: &ServerHandle,
    service_name: String,
    share: f32,
    address: String,
    by_heat: bool,
) -> Result<Box<MoveActorsTask>> {
    Ok(Box::new(MoveActorsTask {
        server: Rc::downgrade(&handle.server()?),
        service_name,
        share,
        address,
        by_heat,
    }))
}

/// The `moveActors` request `move_actors_task_new` took, run: see [`Server::move_actors`].
pub async fn move_actors_task_run(task: Box<MoveActorsTask>) -> Result<MoveActorsOutcome> {
    let MoveActorsTask {
        server,
        service_name,
        share,
        address,
        by_heat,
    } = *task;
    let server = server
        .upgrade()
        .ok_or_else(|| kj::disconnected!("the server is shutting down"))?;
    Ok(server
        .move_actors(service_name, share, address, by_heat)
        .await)
}

/// One `dispatchScheduled` request's execution, shared by the event's runner and by whoever waits
/// on its completion. An `Err` is the event failing to run at all, which `wait()` reports as an
/// error rather than as an outcome.
type SettledFuture = futures::future::Shared<
    futures::future::LocalBoxFuture<'static, Result<ffi::ScheduledSettlement>>,
>;

/// One `dispatchScheduled` request, taken by the C++ handler (`WorkerdAdminImpl`) and run by
/// [`scheduled_dispatch_task_run`].
pub struct ScheduledDispatchTask {
    server: Rc<Server>,
    service_name: String,
    scheduled_time_ms: i64,
    cron: String,
    deadline_ms: u32,
}

/// One `dispatchScheduled` answer.
///
/// It says what became of the request, and holds the completion of the event it accepted.
pub struct ScheduledDispatch {
    status: u8,
    message: String,
    completion: RefCell<Option<ScheduledCompletion>>,
}

/// The capability `ScheduledCompletion.wait()` serves: the event's settlement.
///
/// The event runs towards it whether or not anyone waits; cloning it gives another wait, and the
/// event runs once however many do.
#[derive(Clone)]
pub struct ScheduledCompletion {
    settled: SettledFuture,
}

impl ScheduledDispatch {
    fn not_found() -> Self {
        Self {
            status: 1,
            message: String::new(),
            completion: RefCell::new(None),
        }
    }

    fn no_handler() -> Self {
        Self {
            status: 2,
            message: String::new(),
            completion: RefCell::new(None),
        }
    }

    pub(crate) fn scheduled_dispatch_status(&self) -> u8 {
        self.status
    }

    pub(crate) fn scheduled_dispatch_message(&self) -> String {
        self.message.clone()
    }

    pub(crate) fn scheduled_dispatch_completion(&self) -> Result<Box<ScheduledCompletion>> {
        let completion = self.completion.borrow();
        let completion = completion
            .as_ref()
            .ok_or_else(|| kj::failed!("the dispatch accepted no event"))?;
        Ok(Box::new(completion.clone()))
    }
}

/// The admin channel's `dispatchScheduled` (`WorkerdAdmin.dispatchScheduled`): takes the request,
/// to be run by [`scheduled_dispatch_task_run`].
pub fn scheduled_dispatch_task_new(
    handle: &ServerHandle,
    service_name: String,
    scheduled_time_ms: i64,
    cron: String,
    deadline_ms: u32,
) -> Result<Box<ScheduledDispatchTask>> {
    Ok(Box::new(ScheduledDispatchTask {
        server: handle.server()?,
        service_name,
        scheduled_time_ms,
        cron,
        deadline_ms,
    }))
}

/// The `dispatchScheduled` request `scheduled_dispatch_task_new` took, run: see
/// [`Server::dispatch_scheduled`].
pub async fn scheduled_dispatch_task_run(
    task: Box<ScheduledDispatchTask>,
) -> Result<Box<ScheduledDispatch>> {
    let ScheduledDispatchTask {
        server,
        service_name,
        scheduled_time_ms,
        cron,
        deadline_ms,
    } = *task;
    server.dispatch_scheduled(&service_name, scheduled_time_ms, cron, deadline_ms)
}

/// Another handle on the completion `scheduled_completion_wait` waits on: the event runs once,
/// and every `wait()` sees it.
pub fn scheduled_completion_clone(completion: &ScheduledCompletion) -> Box<ScheduledCompletion> {
    Box::new(completion.clone())
}

/// The event the `ScheduledCompletion` of `scheduled_dispatch_task_run` accepted, awaited.
pub async fn scheduled_completion_wait(
    completion: Box<ScheduledCompletion>,
) -> Result<ffi::ScheduledSettlement> {
    completion.settled.await
}

impl Server {
    /// The admin channel's `dispatchScheduled`: delivers a scheduled event to `service_name`'s
    /// default entrypoint, and answers once it runs. The event is counted as a request of its
    /// worker (so a removal waits for it) and as a dispatch (so the exit drain does), and it runs
    /// whether or not the RPC — or its completion — is kept.
    fn dispatch_scheduled(
        self: &Rc<Self>,
        service_name: &str,
        scheduled_time_ms: i64,
        cron: String,
        deadline_ms: u32,
    ) -> Result<Box<ScheduledDispatch>> {
        // The parameters are the channel's own: `WorkerdAdminImpl::dispatchScheduled` checked
        // them, as it checks an `addWorker`'s.
        let Some(Service::Worker(worker)) = self.graph().get(service_name) else {
            return Ok(Box::new(ScheduledDispatch::not_found()));
        };
        if !worker.has_handler(None, "scheduled") {
            return Ok(Box::new(ScheduledDispatch::no_handler()));
        }

        let metadata = ffi::new_request_metadata(KjMaybe::None, KjMaybe::None);
        let interface = worker.start_request(None, None, None, metadata, false)?;

        // Both hold the server weakly: a task of the factory's task set must not be what keeps
        // the factory, and so the server, alive, or its own completion would tear the set down.
        let factory = Rc::downgrade(self.factory());
        let execution = async move {
            let run = async move {
                let result = ffi::worker_run_scheduled(interface, scheduled_time_ms, cron)
                    .await
                    .map_err(|error| kj::failed!("the scheduled event could not run: {error}"))?;
                Ok(ffi::ScheduledSettlement {
                    outcome: result.outcome,
                    retry: result.retry,
                    deadline_exceeded: false,
                })
            };
            let Some(factory) = factory.upgrade().filter(|_| deadline_ms > 0) else {
                return run.await;
            };
            // The deadline loses the join, which cancels the event: its context goes, so a
            // noRetry() the handler made is not observable.
            let deadline = factory.sleep(Duration::from_millis(deadline_ms.into()));
            match futures::future::select(Box::pin(run), Box::pin(deadline)).await {
                futures::future::Either::Left((settled, _)) => settled,
                futures::future::Either::Right(((), _)) => Ok(ffi::ScheduledSettlement {
                    outcome: "exceededWallTime".to_owned(),
                    retry: true,
                    deadline_exceeded: true,
                }),
            }
        };
        let settled = execution.boxed_local().shared();

        // The event runs detached: whoever waits on the completion may have gone away. The
        // runner also sees to the exit drain's count.
        self.dispatches_in_flight
            .set(self.dispatches_in_flight.get() + 1);
        let runner = settled.clone();
        let server = Rc::downgrade(self);
        // Detached: nothing waits on the handle, and dropping one would cancel the event.
        self.factory().spawn_detached(async move {
            let _ = runner.await;
            if let Some(server) = server.upgrade() {
                server.dispatch_settled();
            }
        });

        Ok(Box::new(ScheduledDispatch {
            status: 0,
            message: String::new(),
            completion: RefCell::new(Some(ScheduledCompletion { settled })),
        }))
    }

    /// One dispatched event is over.
    fn dispatch_settled(&self) {
        let in_flight = self.dispatches_in_flight.get();
        debug_assert!(in_flight > 0, "a dispatch settled that never started");
        self.dispatches_in_flight.set(in_flight - 1);
        if in_flight == 1
            && let Some(waiter) = self.dispatches_settled.borrow_mut().take()
        {
            let _ = waiter.send(());
        }
    }

    /// Waits until no dispatched scheduled event is running: the exit drain lets them finish.
    pub(crate) async fn drain_dispatched(&self) {
        while self.dispatches_in_flight.get() > 0 {
            let (sender, receiver) = oneshot::channel();
            *self.dispatches_settled.borrow_mut() = Some(sender);
            // The sender drops if the last dispatch settles before the receiver is polled.
            let _ = receiver.await;
        }
    }
}
