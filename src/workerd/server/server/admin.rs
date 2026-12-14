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

use futures::channel::oneshot;
use hashlink::LinkedHashMap;
use workerd_capnp::worker;

use crate::Result;
use crate::bridge::ffi::AddWorkerOutcome;
use crate::bridge::ffi::RemoveWorkerOutcome;
use crate::channels::ServerHandle;
use crate::config::Reporter;
use crate::config::Server;
use crate::config::Service;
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
        let worker = match WorkerService::new_from_flat(
            Rc::clone(self.factory()),
            &service_name,
            conf,
            &words,
            self.actor_configs(),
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
            worker.unlink();
            Ok(AddWorkerOutcome::error(message))
        };
        if let Err(error) = self.link_worker(&service_name, &worker, &report) {
            return unlink(error.description());
        }
        if let Some(message) = errors.message() {
            return unlink(&message);
        }

        self.admin().record_added(service_name, digest);
        Ok(AddWorkerOutcome::added())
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
    /// of the graph — its invocations fail from now on and the name is free for another add —
    /// and drains what is still running in the background before unlinking it.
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
        worker.begin_removal();
        self.drain_removed_worker(Rc::clone(worker));
        Ok(RemoveWorkerOutcome::removed())
    }

    /// Waits, in the background, for the removed `worker`'s requests and `waitUntil()` tasks to
    /// finish, then unlinks it: its channels (and the references to the graph) go, and the worker
    /// is destroyed. Cancelled by the server's teardown, the wait still unlinks.
    fn drain_removed_worker(self: &Rc<Self>, worker: Rc<WorkerService>) {
        let factory = Rc::clone(self.factory());
        let drain = self.factory().spawn(async move {
            let _unlink = UnlinkOnDrop(Rc::clone(&worker));
            // Requests can start `waitUntil()` tasks, and those can start requests (loopback
            // bindings, tails), so both must be seen empty at once.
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
            // A turn of its own, so the teardown cannot run inside the turn that finished the
            // worker's last request.
            factory.eval_later().await;
        });
        // The shutdown awaits it too, so that a removed worker's work finishes before the
        // process stops.
        self.removal_drains.borrow_mut().push(drain);
    }
}

/// Unlinks the worker when it drops, however the removal drain ends.
struct UnlinkOnDrop(Rc<WorkerService>);

impl Drop for UnlinkOnDrop {
    fn drop(&mut self) {
        self.0.unlink();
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

