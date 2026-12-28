// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "worker-factory-impl.h"

#include <workerd/api/sockets.h>
#include <workerd/api/trace.h>
#include <workerd/api/worker-rpc.h>
#include <workerd/io/trace-stream.h>
#include <workerd/jsg/exception.h>
#include <workerd/rust/worker/bridge.h>
#include <workerd/server/actor-id-impl.h>
#include <workerd/util/mimetype.h>

#include <capnp/rpc.capnp.h>
#include <capnp/serialize-async.h>
#include <kj/compat/http.h>
#include <kj/encoding.h>

namespace workerd::server {

// =======================================================================================
// WorkerdBootstrap

// Dispatches one event to the bootstrap's service.
class WorkerdBootstrapImpl::EventDispatcherImpl final: public rpc::EventDispatcher::Server {
 public:
  EventDispatcherImpl(capnp::HttpOverCapnpFactory& httpOverCapnpFactory,
      kj::Rc<IoChannelFactory::SubrequestChannel> service,
      kj::Maybe<kj::String> cfBlobJson,
      Persistent fromPersistentStub,
      FromHandoff fromHandoff,
      kj::Maybe<kj::String> forwardedBy,
      kj::Array<kj::String> causedBy)
      : httpOverCapnpFactory(httpOverCapnpFactory),
        service(kj::mv(service)),
        cfBlobJson(kj::mv(cfBlobJson)),
        fromPersistentStub(fromPersistentStub),
        fromHandoff(fromHandoff),
        forwardedBy(kj::mv(forwardedBy)),
        causedBy(kj::mv(causedBy)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    IoChannelFactory::SubrequestMetadata metadata;
    metadata.cfBlobJson = cfBlobJson.clone();
    metadata.fromPersistentStub = fromPersistentStub;
    metadata.fromHandoff = fromHandoff;
    metadata.forwardedBy = kj::mv(forwardedBy);
    metadata.causedBy = kj::mv(causedBy);
    context.initResults(capnp::MessageSize{4, 1})
        .setHttp(httpOverCapnpFactory.kjToCapnp(getService()->startRequest(kj::mv(metadata))));
    return kj::READY_NOW;
  }

  kj::Promise<void> sendTraces(SendTracesContext context) override {
    auto event = api::TraceCustomEvent::fromRpc(api::TraceCustomEvent::TYPE, context.getParams());
    auto worker = getWorker();
    auto result = co_await worker->customEvent(kj::mv(event));
    context.initResults(capnp::MessageSize{4, 0}).initResult().setOutcome(result.outcome);
  }

  kj::Promise<void> prewarm(PrewarmContext context) override {
    throwUnsupported();
  }
  kj::Promise<void> runScheduled(RunScheduledContext context) override {
    throwUnsupported();
  }
  kj::Promise<void> runAlarm(RunAlarmContext context) override {
    throwUnsupported();
  }
  kj::Promise<void> abandonAlarm(AbandonAlarmContext context) override {
    throwUnsupported();
  }
  kj::Promise<void> queue(QueueContext context) override {
    throwUnsupported();
  }

  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    return api::JsRpcSessionCustomEvent::receiveRpc(context, getWorker());
  }

  kj::Promise<void> udpConnect(UdpConnectContext context) override {
    auto worker = getWorker();
    auto& workerRef = *worker;
    return api::UdpConnectCustomEvent::receiveRpc(context, workerRef).attach(kj::mv(worker));
  }

  kj::Promise<void> tailStreamSession(TailStreamSessionContext context) override {
    auto customEvent = tracing::TailStreamCustomEvent::fromRpc(context.getParams());
    auto cap = customEvent->getCap();
    capnp::PipelineBuilder<TailStreamSessionResults> pipelineBuilder;
    pipelineBuilder.setTopLevel(cap);
    context.setPipeline(pipelineBuilder.build());
    // The results message lives as long as the session, so size it to fit rather than taking
    // the default 8 KiB first segment.
    context.initResults(capnp::MessageSize{4, 1}).setTopLevel(kj::mv(cap));

    auto worker = getWorker();
    auto result = co_await worker->customEvent(kj::mv(customEvent)).attach(kj::mv(worker));
    context.getResults().setResult(result.outcome);
  }

 private:
  capnp::HttpOverCapnpFactory& httpOverCapnpFactory;
  kj::Maybe<kj::Rc<IoChannelFactory::SubrequestChannel>> service;
  kj::Maybe<kj::String> cfBlobJson;
  Persistent fromPersistentStub;
  FromHandoff fromHandoff;
  kj::Maybe<kj::String> forwardedBy;
  kj::Array<kj::String> causedBy;

  kj::Rc<IoChannelFactory::SubrequestChannel> getService() {
    auto result =
        kj::mv(KJ_ASSERT_NONNULL(service, "EventDispatcher can only be used for one request"));
    service = kj::none;
    return result;
  }

  // Events other than HTTP carry no cf blob.
  kj::Own<WorkerInterface> getWorker() {
    IoChannelFactory::SubrequestMetadata metadata;
    metadata.fromHandoff = fromHandoff;
    metadata.forwardedBy = kj::mv(forwardedBy);
    metadata.causedBy = kj::mv(causedBy);
    return getService()->startRequest(kj::mv(metadata));
  }

  [[noreturn]] void throwUnsupported() {
    JSG_FAIL_REQUIRE(Error, "RPC connections don't yet support this event type.");
  }
};

WorkerdBootstrapImpl::WorkerdBootstrapImpl(kj::Rc<IoChannelFactory::SubrequestChannel> service,
    capnp::HttpOverCapnpFactory& httpOverCapnpFactory)
    : service(kj::mv(service)),
      httpOverCapnpFactory(httpOverCapnpFactory) {}

kj::Promise<void> WorkerdBootstrapImpl::startEvent(StartEventContext context) {
  auto params = context.getParams();
  kj::Maybe<kj::String> cfBlobJson;
  if (params.hasCfBlobJson()) cfBlobJson = kj::str(params.getCfBlobJson());
  kj::Maybe<kj::String> forwardedBy;
  if (params.hasForwardedBy()) forwardedBy = kj::str(params.getForwardedBy());
  context.initResults(capnp::MessageSize{4, 1})
      .setDispatcher(
          kj::heap<EventDispatcherImpl>(httpOverCapnpFactory, service->addRef(), kj::mv(cfBlobJson),
              Persistent(params.getFromPersistentStub()), FromHandoff(params.getFromHandoff()),
              kj::mv(forwardedBy),
              KJ_MAP(object, params.getCausedBy()) { return kj::str(object); }));
  return kj::READY_NOW;
}

kj::Promise<void> factory_accept_bootstrap(const WorkerFactory& factory,
    kj::Own<kj::AsyncIoStream> stream,
    ::rust::Box<SubrequestChannel> target) {
  capnp::TwoPartyServer server(kj::heap<WorkerdBootstrapImpl>(
      subrequest_channel_into_kj(kj::mv(target)), factory.getImpl().httpOverCapnpFactory));
  co_await server.accept(*stream);
}

// =======================================================================================
// Debug port

WorkerdDebugPortImpl::WorkerdDebugPortImpl(
    ::rust::Box<ServerHandle> server, capnp::HttpOverCapnpFactory& httpOverCapnpFactory)
    : server(kj::mv(server)),
      httpOverCapnpFactory(httpOverCapnpFactory) {}

kj::Promise<void> WorkerdDebugPortImpl::getEntrypoint(GetEntrypointContext context) {
  auto params = context.getParams();
  kj::Maybe<kj::Own<Frankenvalue>> props;
  if (params.hasProps()) props = toOwn(Frankenvalue::fromCapnp(params.getProps()));
  kj::Maybe<kj::StringPtr> entrypoint;
  if (params.hasEntrypoint()) entrypoint = params.getEntrypoint();
  auto target = subrequest_channel_into_kj(server->resolve_debug_entrypoint(
      toRust(params.getService()), toRust(entrypoint), kj::mv(props)));
  context.initResults(capnp::MessageSize{4, 1})
      .setEntrypoint(kj::heap<WorkerdBootstrapImpl>(kj::mv(target), httpOverCapnpFactory));
  return kj::READY_NOW;
}

kj::Promise<void> WorkerdDebugPortImpl::getActor(GetActorContext context) {
  auto params = context.getParams();
  auto target = subrequest_channel_into_kj(server->resolve_debug_actor(
      toRust(params.getService()), toRust(params.getEntrypoint()), toRust(params.getActorId())));
  context.initResults(capnp::MessageSize{4, 1})
      .setActor(kj::heap<WorkerdBootstrapImpl>(kj::mv(target), httpOverCapnpFactory));
  return kj::READY_NOW;
}

kj::Promise<void> WorkerdDebugPortImpl::describeActorNamespace(
    DescribeActorNamespaceContext context) {
  auto params = context.getParams();
  auto desc = server->describe_debug_actor_namespace(
      toRust(params.getService()), toRust(params.getClassName()));
  auto results = context.initResults(capnp::MessageSize{2, 1});
  results.setDurable(desc.durable);
  results.setUniqueKey(kj::heapString(desc.unique_key.data(), desc.unique_key.size()));
  return kj::READY_NOW;
}

kj::Promise<void> WorkerdDebugPortImpl::registerActorAlarm(RegisterActorAlarmContext context) {
  auto params = context.getParams();
  return result_task_run(
      server->register_debug_actor_alarm(toRust(params.getService()), toRust(params.getClassName()),
          toRust(params.getActorId()), toRust(params.getName()), params.getAtMs()));
}

kj::Promise<void> factory_accept_debug_port(
    const WorkerFactory& factory, kj::Own<kj::AsyncIoStream> stream) {
  auto& impl = factory.getImpl();
  capnp::TwoPartyServer rpcServer(rpc::WorkerdDebugPort::Client(
      kj::heap<WorkerdDebugPortImpl>(impl.getServer().server_clone(), impl.httpOverCapnpFactory)));
  co_await rpcServer.accept(*stream);
}

// =======================================================================================
// Admin channel

namespace {

// `addWorker`'s limits on the message it receives: the config compiler checks the node's config,
// the admin channel's caller is someone else's process.
constexpr size_t MAX_SERVICE_NAME_BYTES = 1024;
constexpr size_t MAX_DIGEST_BYTES = 64;
constexpr size_t MAX_CRON_BYTES = 1024;
// Bounds scheduledTimeMs so that converting it to a nanosecond-granularity kj::Duration cannot
// overflow.
constexpr int64_t MAX_SCHEDULED_TIME_MS = 9'000'000'000'000;
constexpr uint64_t MAX_WORKER_WORDS = 24 * 1024 * 1024 / sizeof(capnp::word);
constexpr uint MAX_DYNAMIC_MODULES = 4096;
constexpr uint MAX_DYNAMIC_BINDING_NODES = 4096;
constexpr uint MAX_DYNAMIC_NESTED_ITEMS = 4096;
constexpr uint MAX_DYNAMIC_WRAPPED_DEPTH = 16;

// `AddWorkerOutcome.status` and `RemoveWorkerOutcome.status`'s values, as the server sets them
// (server/admin.rs).
constexpr uint8_t ADDED = 0;
constexpr uint8_t ALREADY_LOADED = 1;
constexpr uint8_t ERROR = 2;
constexpr uint8_t RESTART_REQUIRED = 3;
constexpr uint8_t REMOVED = 0;
constexpr uint8_t NOT_FOUND = 1;
constexpr uint8_t DISPATCH_ACCEPTED = 0;
constexpr uint8_t DISPATCH_NOT_FOUND = 1;
constexpr uint8_t DISPATCH_NO_HANDLER = 2;
constexpr uint8_t DISPATCH_ERROR = 3;
constexpr uint8_t REPOINT_OK = 0;
constexpr uint8_t REPOINT_NOT_FOUND = 1;
constexpr uint8_t REPOINT_NOT_REMOTE = 2;
constexpr uint8_t REPOINT_ERROR = 3;

// `moveActors`' statuses.
constexpr uint8_t MOVE_MOVED = 0;
constexpr uint8_t MOVE_NOT_FOUND = 1;
constexpr uint8_t MOVE_UNAVAILABLE = 2;
constexpr uint8_t MOVE_ERROR = 3;

// What a dynamically added Worker may not configure: everything whose setup the process made
// before the admin channel could reach it.
class DynamicWorkerPolicy final {
 public:
  explicit DynamicWorkerPolicy(bool inspectorEnabled): inspectorEnabled(inspectorEnabled) {}

  // The reason `worker` requires a restart, if it does.
  kj::Maybe<kj::StringPtr> getRestartReason(config::Worker::Reader worker) {
    // Durable Object topology is the Worker's own: its namespaces are built when it is added,
    // and in cluster mode joined to the cluster before their storage opens (server/admin.rs).
    // What needs the process's setup is refused still: containers, by the engine below and by
    // the namespace's own options here, and a Workflows engine, whose namespaces the start-up
    // pass over the config's services creates.
    for (auto ns: worker.getDurableObjectNamespaces()) {
      if (ns.hasContainer()) {
        return "Workers with Durable Object containers require a restart."_kj;
      }
    }
    if (worker.hasWorkflowsEngine()) {
      return "Workers with a Workflows engine require a restart."_kj;
    }
    if (worker.hasDurableObjectUniqueKeyModifier()) {
      return "Workers with a durableObjectUniqueKeyModifier require a restart."_kj;
    }
    if (!worker.getContainerEngine().isNone()) {
      return "Workers with a container engine require a restart."_kj;
    }
    if (worker.isModules() && worker.getModules().size() > MAX_DYNAMIC_MODULES) {
      return "Worker configuration exceeds the dynamic module count limit."_kj;
    }

    uint nestedItemCount = 0;
    if (!tryCountNestedItems(worker.getCompatibilityFlags().size(), nestedItemCount) ||
        !tryCountNestedItems(worker.getTails().size(), nestedItemCount) ||
        !tryCountNestedItems(worker.getStreamingTails().size(), nestedItemCount)) {
      return "Worker configuration exceeds the dynamic nested item count limit."_kj;
    }
    if (worker.isModules()) {
      for (auto module: worker.getModules()) {
        if (!tryCountNestedItems(module.getNamedExports().size(), nestedItemCount)) {
          return "Worker configuration exceeds the dynamic nested item count limit."_kj;
        }
      }
    }

    uint bindingCount = 0;
    KJ_IF_SOME(reason,
        getBindingRestartReason(worker.getBindings(), 0, bindingCount, nestedItemCount)) {
      return reason;
    }
    if (worker.hasAccessBindingService()) {
      return "Workers with accessBindingService require a restart."_kj;
    }
    if (inspectorEnabled) {
      return "Dynamic add is unavailable while the inspector is enabled."_kj;
    }
    return kj::none;
  }

 private:
  bool tryCountNestedItems(uint count, uint& total) {
    if (count > MAX_DYNAMIC_NESTED_ITEMS - total) return false;
    total += count;
    return true;
  }

  kj::Maybe<kj::StringPtr> getBindingRestartReason(
      capnp::List<config::Worker::Binding>::Reader bindings,
      uint depth,
      uint& bindingCount,
      uint& nestedItemCount) {
    for (auto binding: bindings) {
      if (++bindingCount > MAX_DYNAMIC_BINDING_NODES) {
        return "Worker configuration exceeds the dynamic binding count limit."_kj;
      }
      if (binding.isCryptoKey() &&
          !tryCountNestedItems(binding.getCryptoKey().getUsages().size(), nestedItemCount)) {
        return "Worker configuration exceeds the dynamic nested item count limit."_kj;
      }
      if (binding.isParameter() && binding.getParameter().getType().isCryptoKey() &&
          !tryCountNestedItems(
              binding.getParameter().getType().getCryptoKey().size(), nestedItemCount)) {
        return "Worker configuration exceeds the dynamic nested item count limit."_kj;
      }
      if (binding.isWorkerLoader()) {
        return "Workers with workerLoader bindings require a restart."_kj;
      }
      if (binding.isWrapped()) {
        if (depth >= MAX_DYNAMIC_WRAPPED_DEPTH) {
          return "Worker configuration exceeds the dynamic wrapped binding depth limit."_kj;
        }
        KJ_IF_SOME(reason,
            getBindingRestartReason(binding.getWrapped().getInnerBindings(), depth + 1,
                bindingCount, nestedItemCount)) {
          return reason;
        }
      }
    }
    return kj::none;
  }

  bool inspectorEnabled;
};

}  // namespace

WorkerdAdminImpl::WorkerdAdminImpl(const WorkerFactory& factory, ::rust::Box<ServerHandle> server)
    : factory(factory),
      server(kj::mv(server)) {}

kj::Promise<void> WorkerdAdminImpl::stats(StatsContext context) {
  auto stats = server->worker_cpu_stats();
  auto results = context.getResults();
  results.setWorkerServiceCount(stats.size());
  auto workers = results.initWorkers(stats.size());
  for (size_t i = 0; i < stats.size(); ++i) {
    auto name = std::string(stats[i].service_name);
    workers[i].setServiceName(kj::StringPtr(name.c_str(), name.size()));
    workers[i].setCpuMicros(stats[i].cpu_micros);
    auto& dropped = stats[i].dropped_traces;
    auto droppedTraces = workers[i].initDroppedTraces(dropped.size());
    for (size_t tail = 0; tail < dropped.size(); ++tail) {
      droppedTraces.set(tail, dropped[tail]);
    }
  }
  return kj::READY_NOW;
}

kj::Promise<void> WorkerdAdminImpl::addWorker(AddWorkerContext context) {
  auto params = context.getParams();
  auto worker = params.getWorker();
  auto serviceNameParam = params.getServiceName();
  auto digestParam = params.getDigest();

  auto setError = [&](kj::StringPtr message) {
    context.getResults().initResult().setError(message);
  };
  auto setRestartRequired = [&](kj::StringPtr message) {
    context.getResults().initResult().setRestartRequired(message);
  };

  if (serviceNameParam.size() == 0 || serviceNameParam.size() > MAX_SERVICE_NAME_BYTES) {
    setError("serviceName must contain between 1 and 1024 bytes.");
    co_return;
  }
  if (digestParam.size() == 0 || digestParam.size() > MAX_DIGEST_BYTES) {
    setError("digest must contain between 1 and 64 bytes.");
    co_return;
  }

  capnp::MessageSize workerSize;
  KJ_IF_SOME(exception, kj::runCatchingExceptions([&]() { workerSize = worker.totalSize(); })) {
    setError(exception.getDescription());
    co_return;
  }
  if (workerSize.wordCount > MAX_WORKER_WORDS) {
    setRestartRequired("Worker configuration exceeds the dynamic add size limit.");
    co_return;
  }
  if (worker.isInherit()) {
    setError("Dynamically-added Workers cannot use inherit.");
    co_return;
  }
  DynamicWorkerPolicy policy(factory.getImpl().inspectorRegistrar != kj::none);
  KJ_IF_SOME(reason, policy.getRestartReason(worker)) {
    setRestartRequired(reason);
    co_return;
  }

  // The server compiles the worker from a message of its own: the RPC's message ends with the
  // request.
  capnp::MallocMessageBuilder message;
  message.setRoot(worker);
  auto flat = capnp::messageToFlatArray(message);
  auto flatWords = kj::arrayPtr(reinterpret_cast<const uint64_t*>(flat.begin()), flat.size());
  ::rust::Vec<uint64_t> words;
  words.reserve(flatWords.size());
  for (auto word: flatWords) words.push_back(word);
  ::rust::Vec<uint8_t> digest;
  digest.reserve(digestParam.size());
  for (auto byte: digestParam.asBytes()) digest.push_back(byte);

  auto outcome = co_await add_worker_task_run(add_worker_task_new(*server,
      kj::StringPtr(serviceNameParam).as<kj_rs::RustCopyUncheckedUtf8>(), kj::mv(digest),
      kj::mv(words)));
  auto result = context.getResults().initResult();
  switch (outcome.status) {
    case ADDED:
      result.setAdded();
      break;
    case ALREADY_LOADED:
      result.setAlreadyLoaded();
      break;
    case ERROR:
      result.setError(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    case RESTART_REQUIRED:
      result.setRestartRequired(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    default:
      KJ_FAIL_REQUIRE("the server answered an unknown addWorker status", outcome.status);
  }
}

kj::Promise<void> WorkerdAdminImpl::removeWorker(RemoveWorkerContext context) {
  auto serviceNameParam = context.getParams().getServiceName();
  if (serviceNameParam.size() == 0 || serviceNameParam.size() > MAX_SERVICE_NAME_BYTES) {
    context.getResults().initResult().setError(
        "serviceName must contain between 1 and 1024 bytes.");
    co_return;
  }

  auto outcome = co_await remove_worker_task_run(remove_worker_task_new(
      *server, kj::StringPtr(serviceNameParam).as<kj_rs::RustCopyUncheckedUtf8>()));
  auto result = context.getResults().initResult();
  switch (outcome.status) {
    case REMOVED:
      result.setRemoved();
      break;
    case NOT_FOUND:
      result.setNotFound();
      break;
    case ERROR:
      result.setError(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    case RESTART_REQUIRED:
      result.setRestartRequired(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    default:
      KJ_FAIL_REQUIRE("the server answered an unknown removeWorker status", outcome.status);
  }
}

kj::Promise<void> WorkerdAdminImpl::dispatchScheduled(DispatchScheduledContext context) {
  auto params = context.getParams();
  auto setError = [&](kj::StringPtr message) {
    context.getResults().initResult().setError(kj::str(message));
  };
  if (params.getServiceName().size() == 0 ||
      params.getServiceName().size() > MAX_SERVICE_NAME_BYTES) {
    setError("serviceName must contain between 1 and 1024 bytes.");
    co_return;
  }
  if (params.getCron().size() > MAX_CRON_BYTES) {
    setError("cron must contain at most 1024 bytes.");
    co_return;
  }
  if (params.getScheduledTimeMs() < 0 || params.getScheduledTimeMs() > MAX_SCHEDULED_TIME_MS) {
    setError("scheduledTimeMs is out of range.");
    co_return;
  }

  auto task = scheduled_dispatch_task_new(*server,
      kj::StringPtr(params.getServiceName()).as<kj_rs::RustCopyUncheckedUtf8>(),
      params.getScheduledTimeMs(),
      kj::StringPtr(params.getCron()).as<kj_rs::RustCopyUncheckedUtf8>(), params.getDeadlineMs());
  auto dispatch = co_await scheduled_dispatch_task_run(kj::mv(task));
  auto result = context.getResults().initResult();
  switch (dispatch->scheduled_dispatch_status()) {
    case DISPATCH_ACCEPTED:
      result.setAccepted(
          kj::heap<ScheduledCompletionImpl>(dispatch->scheduled_dispatch_completion()));
      break;
    case DISPATCH_NOT_FOUND:
      result.setNotFound();
      break;
    case DISPATCH_NO_HANDLER:
      result.setNoHandler();
      break;
    case DISPATCH_ERROR: {
      auto message = dispatch->scheduled_dispatch_message();
      result.setError(kj::heapString(message.data(), message.size()));
      break;
    }
    default:
      KJ_FAIL_REQUIRE("the server answered an unknown dispatchScheduled status",
          dispatch->scheduled_dispatch_status());
  }
}

kj::Promise<void> WorkerdAdminImpl::repointBinding(RepointBindingContext context) {
  auto params = context.getParams();
  auto outcome = server->repoint_binding(
      kj::StringPtr(params.getServiceName()).as<kj_rs::RustCopyUncheckedUtf8>(),
      kj::StringPtr(params.getBindingName()).as<kj_rs::RustCopyUncheckedUtf8>(),
      kj::StringPtr(params.getTargetService()).as<kj_rs::RustCopyUncheckedUtf8>(),
      kj::StringPtr(params.getAddress()).as<kj_rs::RustCopyUncheckedUtf8>());
  auto result = context.getResults().initResult();
  switch (outcome.status) {
    case REPOINT_OK:
      result.setOk();
      break;
    case REPOINT_NOT_FOUND:
      result.setNotFound();
      break;
    case REPOINT_NOT_REMOTE:
      result.setNotRemote();
      break;
    case REPOINT_ERROR:
      result.setError(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    default:
      KJ_FAIL_REQUIRE("the server answered an unknown repointBinding status", outcome.status);
  }
  return kj::READY_NOW;
}

kj::Promise<void> WorkerdAdminImpl::moveActors(MoveActorsContext context) {
  auto params = context.getParams();
  auto outcome = co_await move_actors_task_run(move_actors_task_new(*server,
      kj::StringPtr(params.getServiceName()).as<kj_rs::RustCopyUncheckedUtf8>(), params.getShare(),
      kj::StringPtr(params.getAddress()).as<kj_rs::RustCopyUncheckedUtf8>(), params.getByHeat()));
  auto result = context.getResults().initResult();
  switch (outcome.status) {
    case MOVE_MOVED:
      result.setMoved(outcome.moved);
      break;
    case MOVE_NOT_FOUND:
      result.setNotFound();
      break;
    case MOVE_UNAVAILABLE:
      result.setUnavailable();
      break;
    case MOVE_ERROR:
      result.setError(kj::heapString(outcome.message.data(), outcome.message.size()));
      break;
    default:
      KJ_FAIL_REQUIRE("the server answered an unknown moveActors status", outcome.status);
  }
}

ScheduledCompletionImpl::ScheduledCompletionImpl(::rust::Box<ScheduledCompletion> completion)
    : completion(kj::mv(completion)) {}

kj::Promise<void> ScheduledCompletionImpl::wait(WaitContext context) {
  auto settlement = co_await scheduled_completion_wait(scheduled_completion_clone(*completion));
  auto results = context.getResults();
  results.setOutcome(kj::heapString(settlement.outcome.data(), settlement.outcome.size()));
  results.setRetry(settlement.retry);
  results.setDeadlineExceeded(settlement.deadline_exceeded);
}

kj::Promise<void> factory_accept_admin(
    const WorkerFactory& factory, kj::Own<kj::AsyncIoStream> stream) {
  auto& impl = factory.getImpl();
  capnp::TwoPartyServer rpcServer(admin::WorkerdAdmin::Client(
      kj::heap<WorkerdAdminImpl>(factory, impl.getServer().server_clone())));
  co_await rpcServer.accept(*stream);
}

// =======================================================================================
// Cluster peers

namespace {
// What a cluster peer's session serves: the debug port's interface, its `getActor` for the actors
// of clustered namespaces and its `getEntrypoint` for the cluster's `cache` services. Every
// request is counted on the session, so that a stopping instance knows which it started
// (`ClusterNode::stop_peer_sessions`).
class ClusterPeerPortImpl final: public rpc::WorkerdDebugPort::Server {
 public:
  ClusterPeerPortImpl(::rust::Box<ServerHandle> server,
      ::rust::Box<PeerSession> session,
      capnp::HttpOverCapnpFactory& httpOverCapnpFactory)
      : server(kj::mv(server)),
        session(kj::mv(session)),
        httpOverCapnpFactory(httpOverCapnpFactory) {}

  kj::Promise<void> getActor(GetActorContext context) override {
    auto params = context.getParams();
    auto target =
        subrequest_channel_into_kj(server->resolve_peer_actor(*session, toRust(params.getService()),
            toRust(params.getEntrypoint()), toRust(params.getActorId()), params.getRouted(),
            params.getDirect()));
    context.initResults(capnp::MessageSize{4, 1})
        .setActor(kj::heap<WorkerdBootstrapImpl>(kj::mv(target), httpOverCapnpFactory));
    return kj::READY_NOW;
  }

  kj::Promise<void> getEntrypoint(GetEntrypointContext context) override {
    auto params = context.getParams();
    kj::Maybe<kj::Own<Frankenvalue>> props;
    if (params.hasProps()) props = toOwn(Frankenvalue::fromCapnp(params.getProps()));
    kj::Maybe<kj::StringPtr> entrypoint;
    if (params.hasEntrypoint()) entrypoint = params.getEntrypoint();
    auto target = subrequest_channel_into_kj(
        server->resolve_peer_service(*session, toRust(params.getService()), toRust(entrypoint),
            kj::mv(props), params.getFromPersistentStub()));
    context.initResults(capnp::MessageSize{4, 1})
        .setEntrypoint(kj::heap<WorkerdBootstrapImpl>(kj::mv(target), httpOverCapnpFactory));
    return kj::READY_NOW;
  }

  kj::Promise<void> describeActorNamespace(DescribeActorNamespaceContext context) override {
    auto params = context.getParams();
    auto desc = server->describe_peer_actor_namespace(
        toRust(params.getService()), toRust(params.getClassName()));
    auto results = context.initResults(capnp::MessageSize{2, 1});
    results.setDurable(desc.durable);
    results.setUniqueKey(kj::heapString(desc.unique_key.data(), desc.unique_key.size()));
    return kj::READY_NOW;
  }

  kj::Promise<void> registerActorAlarm(RegisterActorAlarmContext context) override {
    auto params = context.getParams();
    return result_task_run(server->register_peer_actor_alarm(toRust(params.getService()),
        toRust(params.getClassName()), toRust(params.getActorId()), toRust(params.getName()),
        params.getAtMs()));
  }

  kj::Promise<void> noteActorsMoved(NoteActorsMovedContext context) override {
    auto params = context.getParams();
    ::rust::Vec<::rust::String> actors;
    for (auto id: params.getActorIds()) {
      actors.push_back(toRustString(kj::str(id)));
    }
    server->note_peer_actors_moved(toRust(params.getService()), toRust(params.getClassName()),
        kj::mv(actors));
    return kj::READY_NOW;
  }

 private:
  ::rust::Box<ServerHandle> server;
  ::rust::Box<PeerSession> session;
  capnp::HttpOverCapnpFactory& httpOverCapnpFactory;
};

// The stream a peer's session runs over. Once `closing` fails, every read does, with its
// exception: the session then disconnects with it as its reason, which the RPC system sends the
// peer unless the session is idle (see below). Its write side then stays open, for the caller to
// end (`getReason()`).
class ClosingStream final: public kj::AsyncIoStream {
 public:
  ClosingStream(kj::AsyncIoStream& inner, kj::Promise<void> closing)
      : inner(inner),
        closing(closing.fork()) {}

  // Why the session was closed, if it was closed this way.
  kj::Maybe<const kj::Exception&> getReason() const {
    return reason;
  }

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    auto failed = closing.addBranch().then(
        []() -> size_t { KJ_FAIL_REQUIRE("a session's closing future resolved without a reason"); },
        // A stream outlives the reads it returns (kj::AsyncInputStream's contract).
        // NOLINTNEXTLINE(workerd-unsafe-continuation-capture)
        [this](kj::Exception&& e) -> size_t {
      if (reason == kj::none) reason = e.clone();
      kj::throwFatalException(kj::mv(e));
    });
    return inner.tryRead(buffer, minBytes, maxBytes).exclusiveJoin(kj::mv(failed));
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> buffer) override {
    return inner.write(buffer);
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    return inner.write(pieces);
  }
  kj::Promise<void> whenWriteDisconnected() override {
    return inner.whenWriteDisconnected();
  }
  void shutdownWrite() override {
    if (reason == kj::none) inner.shutdownWrite();
  }
  void abortRead() override {
    inner.abortRead();
  }

 private:
  kj::AsyncIoStream& inner;
  kj::ForkedPromise<void> closing;
  kj::Maybe<kj::Exception> reason;
};

// How long a session this instance closed waits for the peer to close its side, once the reason
// is sent, so a peer that does not close it holds up the stop little. About this long: the KJ
// timer advances only when the loop runs out of work, and on a loop that stays busy this runs
// past it. The connections deadline bounds the stop in any case.
constexpr kj::Duration PEER_CLOSE_TIMEOUT = 1 * kj::SECONDS;

// Reads `stream` until the peer closes it.
kj::Promise<void> readUntilClosed(kj::AsyncInputStream& stream) {
  auto scratch = kj::heapArray<kj::byte>(4096);
  while (co_await stream.tryRead(scratch.begin(), 1, scratch.size()) > 0) {}
}
}  // namespace

kj::Promise<void> factory_accept_cluster_peer(const WorkerFactory& factory,
    kj::Own<kj::AsyncIoStream> stream,
    ::rust::Box<PeerSession> peer,
    ::rust::Box<ResultTask> closing) {
  auto& impl = factory.getImpl();
  ClosingStream session(*stream, result_task_run(kj::mv(closing)));
  {
    capnp::TwoPartyServer rpcServer(rpc::WorkerdDebugPort::Client(kj::heap<ClusterPeerPortImpl>(
        impl.getServer().server_clone(), kj::mv(peer), impl.httpOverCapnpFactory)));
    co_await rpcServer.accept(session);
  }
  KJ_IF_SOME(reason, session.getReason()) {
    // Closed by this instance. The RPC system sends no reason when the session is idle, with no
    // call or capability outstanding either way. Idle on this side does not mean idle on the
    // peer's, which may have sent calls this side has not read, and fails those with a plain
    // disconnect if it reads no reason. So the reason goes again here; a peer that read it once
    // ignores what follows. The peer fails every call it still has out on the session with it,
    // and shuts its side too. Read on until then, so that the stream closes with nothing of the
    // peer's unread, which would reset the connection and might discard the reason before the
    // peer read it; but for about PEER_CLOSE_TIMEOUT at most.
    KJ_TRY {
      capnp::MallocMessageBuilder message;
      auto abort = message.initRoot<capnp::rpc::Message>().initAbort();
      abort.setReason(reason.getDescription());
      abort.setType(static_cast<capnp::rpc::Exception::Type>(reason.getType()));
      auto details = reason.getDetails();
      auto out = abort.initDetails(details.size());
      for (auto i: kj::indices(details)) {
        out[i].setDetailId(details[i].id);
        out[i].setData(details[i].value);
      }
      co_await capnp::writeMessage(*stream, message);
      stream->shutdownWrite();
      co_await readUntilClosed(*stream).exclusiveJoin(impl.timer.afterDelay(PEER_CLOSE_TIMEOUT));
    }
    KJ_CATCH(e) {
      // The peer is gone.
      (void)e;
    }
  }
}

// =======================================================================================
// RPC client

RpcClient::RpcClient(kj::Own<Impl> impl): impl(kj::mv(impl)) {}
RpcClient::~RpcClient() noexcept(false) = default;
RpcClient::Impl& RpcClient::getImpl() const {
  return *impl;
}

kj::Own<RpcClient> new_rpc_client(const WorkerFactory& factory, kj::Own<kj::AsyncIoStream> stream) {
  auto session = kj::refcounted<RpcClient::Impl::Session>(kj::mv(stream));
  auto target = session->bootstrap.castAs<rpc::WorkerdBootstrap>();
  return kj::heap<RpcClient>(kj::heap<RpcClient::Impl>(factory, kj::mv(session), kj::mv(target)));
}

kj::Own<RpcClient> rpc_client_debug_actor(const RpcClient& session,
    ::rust::Str service,
    ::rust::Str className,
    ::rust::Str actorId,
    bool routed,
    bool direct) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.getActorRequest();
  request.setService(kj::str(service));
  request.setEntrypoint(kj::str(className));
  request.setActorId(kj::str(actorId));
  request.setRouted(routed);
  request.setDirect(direct);
  return kj::heap<RpcClient>(kj::heap<RpcClient::Impl>(
      impl.factory, kj::addRef(*impl.session), request.send().getActor()));
}

kj::Own<RpcClient> rpc_client_debug_entrypoint(const RpcClient& session, ::rust::Str service) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.getEntrypointRequest();
  request.setService(kj::str(service));
  return kj::heap<RpcClient>(kj::heap<RpcClient::Impl>(
      impl.factory, kj::addRef(*impl.session), request.send().getEntrypoint()));
}

kj::Own<RpcClient> rpc_client_peer_entrypoint(const RpcClient& session,
    ::rust::Str service,
    kj::Maybe<::rust::Str> entrypoint,
    kj::Maybe<const Frankenvalue&> props,
    bool persistent) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.getEntrypointRequest();
  request.setService(kj::str(service));
  KJ_IF_SOME(ep, entrypoint) {
    request.setEntrypoint(kj::str(ep));
  }
  KJ_IF_SOME(p, props) {
    const_cast<Frankenvalue&>(p).toCapnp(request.initProps());
  }
  request.setFromPersistentStub(persistent);
  return kj::heap<RpcClient>(kj::heap<RpcClient::Impl>(
      impl.factory, kj::addRef(*impl.session), request.send().getEntrypoint()));
}

kj::Promise<ActorNamespaceDescription> rpc_client_describe_actor_namespace(
    const RpcClient& session, ::rust::Str service, ::rust::Str className) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.describeActorNamespaceRequest();
  request.setService(kj::str(service));
  request.setClassName(kj::str(className));
  auto response = co_await request.send();
  co_return ActorNamespaceDescription{
    .durable = response.getDurable(),
    .unique_key = toRustString(response.getUniqueKey()),
  };
}

kj::Promise<void> rpc_client_register_actor_alarm(const RpcClient& session,
    ::rust::Str service,
    ::rust::Str className,
    ::rust::Str actorId,
    ::rust::Str name,
    uint64_t atMs) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.registerActorAlarmRequest();
  request.setService(kj::str(service));
  request.setClassName(kj::str(className));
  request.setActorId(kj::str(actorId));
  request.setName(kj::str(name));
  request.setAtMs(atMs);
  co_await request.send();
}

kj::Promise<void> rpc_client_note_actors_moved(const RpcClient& session,
    ::rust::Str service,
    ::rust::Str className,
    ::rust::Vec<::rust::String> actorIds) {
  auto& impl = session.getImpl();
  auto peer = impl.session->bootstrap.castAs<rpc::WorkerdDebugPort>();
  auto request = peer.noteActorsMovedRequest();
  request.setService(kj::str(service));
  request.setClassName(kj::str(className));
  auto list = request.initActorIds(actorIds.size());
  for (auto i: kj::indices(actorIds)) {
    list.set(i, kj::str(actorIds[i]));
  }
  co_await request.send();
}

kj::Promise<rust::worker::CustomEventResult> rpc_client_custom_event(const RpcClient& client,
    kj::Own<WorkerInterface::CustomEvent> event,
    kj::Maybe<::rust::Str> cfBlobJson) {
  auto& impl = client.getImpl();
  auto request = impl.target.startEventRequest(capnp::MessageSize{4, 0});
  KJ_IF_SOME(cf, cfBlobJson) request.setCfBlobJson(kj::str(cf));
  auto dispatcher = request.send().getDispatcher();
  // Workerd-to-workerd RPC does not support `restore()`, so Frankenvalues need no handler.
  auto& factory = impl.factory.getImpl();
  auto result = co_await event->sendRpc(factory.httpOverCapnpFactory, factory.byteStreamFactory,
      getUnsupportedFrankenvalueHandler(), kj::mv(dispatcher));
  co_return rust::worker::CustomEventResult{.outcome = rust::worker::toRustOutcome(result.outcome)};
}

kj::Own<WorkerInterface> rpc_client_start_request(
    const RpcClient& client, kj::Own<RequestMetadata> metadata) {
  auto& impl = client.getImpl();
  auto request = impl.target.startEventRequest(capnp::MessageSize{4, 0});
  KJ_IF_SOME(cf, metadata->cfBlobJson) request.setCfBlobJson(cf);
  request.setFromPersistentStub(metadata->fromPersistentStub == Persistent::YES);
  request.setFromHandoff(metadata->fromHandoff.toBool());
  KJ_IF_SOME(node, metadata->forwardedBy) request.setForwardedBy(node);
  auto causedBy = request.initCausedBy(metadata->causedBy.size());
  for (auto i: kj::indices(metadata->causedBy)) causedBy.set(i, metadata->causedBy[i]);
  auto dispatcher = request.send().getDispatcher();
  auto& factory = impl.factory.getImpl();
  return kj::heap<RpcWorkerInterface>(factory.httpOverCapnpFactory, factory.byteStreamFactory,
      getUnsupportedFrankenvalueHandler(), kj::mv(dispatcher));
}

kj::Own<HttpCall> http_call(kj::Own<WorkerInterface> interface,
    kj::HttpMethod::Known method,
    ::rust::Str url,
    const kj::HttpHeaders& headers,
    uint64_t length) {
  auto client = kj::newHttpClient(*interface).attach(kj::mv(interface));
  auto request = client->request(kj::HttpMethod(method), kj::str(url), headers, length);
  return kj::heap<HttpCall>(kj::mv(client), kj::mv(request));
}

kj::Promise<HttpAnswer> http_call_response(kj::Own<HttpCall> call, ::rust::Str header) {
  auto name = kj::str(header);
  call->request.body = nullptr;
  auto response = co_await kj::mv(call->request.response);
  ::rust::String value;
  response.headers->forEach([&](kj::StringPtr n, kj::StringPtr v) {
    if (n == name) value = toRustString(v);
  });
  co_return HttpAnswer{
    .status = response.statusCode,
    .header = kj::mv(value),
    .body = response.body.attach(kj::mv(call)),
  };
}

namespace {
// Where the interface a `MovedWatcher` forwards to runs.
enum class Reach { LOCAL, PEER };

// Forwards every event to `inner`, and tells `hook` of each that fails with a `moved` answer.
//
// On a peer, any other failure that neither side marked as before or after delivery is marked as
// after it: the request may have run there, so it is not replayed. It stays retryable for the
// application to decide. Such a failure that is a disconnect is the peer or the connection to it
// failing, not the object, so `hook` is told of that too.
class MovedWatcher final: public WorkerInterface {
 public:
  MovedWatcher(kj::Own<WorkerInterface> inner, ::rust::Box<MovedHook> hook, Reach reach)
      : inner(kj::mv(inner)),
        hook(kj::mv(hook)),
        reach(reach) {}

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response) override {
    return watch(inner->request(method, url, headers, requestBody, response));
  }
  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    return watch(inner->connect(host, headers, connection, response, kj::mv(settings)));
  }
  kj::Promise<void> prewarm(kj::StringPtr url) override {
    return watch(inner->prewarm(url));
  }
  kj::Promise<ScheduledResult> runScheduled(kj::Date scheduledTime, kj::StringPtr cron) override {
    return watch(inner->runScheduled(scheduledTime, cron));
  }
  kj::Promise<AlarmResult> runAlarm(kj::Date scheduledTime, uint32_t retryCount) override {
    return watch(inner->runAlarm(scheduledTime, retryCount));
  }
  kj::Promise<kj::Maybe<kj::Date>> abandonAlarm(kj::Date scheduledTime) override {
    return watch(inner->abandonAlarm(scheduledTime));
  }
  kj::Promise<bool> test() override {
    return watch(inner->test());
  }
  kj::Promise<void> bench(
      bench::BenchParams::Reader params, bench::BenchReport::Group::Builder report) override {
    return watch(inner->bench(params, report));
  }
  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    return watch(inner->customEvent(kj::mv(event)));
  }

 private:
  kj::Own<WorkerInterface> inner;
  ::rust::Box<MovedHook> hook;
  Reach reach;

  // An interface outlives the promises of its events.
  template <typename T>
  kj::Promise<T> watch(kj::Promise<T> promise) {
    KJ_TRY {
      co_return co_await promise;
    }
    KJ_CATCH(exception) {
      if (jsg::isActorPredecessorRejection(exception)) {
        hook->moved();
      } else if (reach == Reach::PEER &&
          exception.getDetail(jsg::REQUEST_NOT_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none &&
          exception.getDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID) == kj::none) {
        if (exception.getType() == kj::Exception::Type::DISCONNECTED) hook->lost();
        exception.setDetail(jsg::REQUEST_DELIVERED_TO_ACTOR_DETAIL_ID, kj::heapArray<kj::byte>(0));
      }
      kj::throwException(kj::mv(exception));
    }
  }
};
}  // namespace

kj::Own<WorkerInterface> worker_interface_watch_moved(
    kj::Own<WorkerInterface> inner, ::rust::Box<MovedHook> hook) {
  return kj::heap<MovedWatcher>(kj::mv(inner), kj::mv(hook), Reach::LOCAL);
}

kj::Own<WorkerInterface> worker_interface_watch_peer(
    kj::Own<WorkerInterface> inner, ::rust::Box<MovedHook> hook) {
  return kj::heap<MovedWatcher>(kj::mv(inner), kj::mv(hook), Reach::PEER);
}

kj::Promise<void> rpc_client_on_disconnect(const RpcClient& client) {
  return client.getImpl().session->rpcSystem.onDisconnect();
}

// =======================================================================================
// Inspector
//
// The devtools inspector protocol starts with HTTP GETs to /json/version and /json (or
// /json/list), which list the isolates available for inspection, each with a URL and an id the
// client then opens a WebSocket to. The Cloudflare devtools show only the first service in the
// config; Chrome's devtools can inspect every one.

class InspectorService final: public kj::HttpService, public kj::HttpServerErrorHandler {
 public:
  InspectorService(kj::Own<const kj::Executor> isolateThreadExecutor,
      kj::Timer& timer,
      kj::HttpHeaderTable::Builder& headerTableBuilder,
      InspectorServiceIsolateRegistrar& registrar)
      : isolateThreadExecutor(kj::mv(isolateThreadExecutor)),
        timer(timer),
        headerTable(headerTableBuilder.getFutureTable()),
        server(timer, headerTable, *this, kj::HttpServerSettings{.errorHandler = *this}),
        registrar(registrar) {
    registrar.attach(*this);
  }

  ~InspectorService() noexcept(false) {
    KJ_IF_SOME(r, registrar) r.detach();
  }

  void invalidateRegistrar() {
    registrar = kj::none;
  }

  kj::Promise<void> handleApplicationError(
      kj::Exception exception, kj::Maybe<kj::HttpService::Response&> response) override {
    if (exception.getType() == kj::Exception::Type::DISCONNECTED) {
      // Just close the connection.
      co_return;
    }
    KJ_LOG(ERROR, kj::str("Uncaught exception: ", exception));
    KJ_IF_SOME(r, response) {
      co_return co_await r.sendError(500, "Internal Server Error", headerTable);
    }
  }

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response) override {
    kj::HttpHeaders responseHeaders(headerTable);
    if (headers.isWebSocket()) {
      KJ_IF_SOME(pos, url.findLast('/')) {
        // Worker names can contain '/' (e.g. Worker Loader names), so the whole path is tried
        // first. The last path segment is the fallback for clients that add a prefix.
        kj::ArrayPtr<const char> path = url.slice(1);
        KJ_IF_SOME(queryPos, path.findFirst('?')) {
          path = path.first(queryPos);
        }
        auto decoded = kj::decodeUriComponent(path);
        kj::StringPtr id = decoded;
        kj::Maybe<kj::Own<const Worker::Isolate::WeakIsolateRef>&> found;
        if (!decoded.hadErrors) {
          found = isolates.find(id);
        }
        if (found == kj::none) {
          id = url.slice(pos + 1);
          found = isolates.find(id);
        }
        KJ_IF_SOME(isolate, found) {
          // The isolate is held weakly so that it need not know about the inspector; a weak ref
          // that no longer upgrades means the isolate is gone and the entry is dropped.
          KJ_IF_SOME(ref, isolate->tryAddStrongRef()) {
            KJ_LOG(INFO, kj::str("Inspector client attaching [", id, "]"));
            auto webSocket = response.acceptWebSocket(responseHeaders);
            kj::Duration timerOffset = 0 * kj::MILLISECONDS;
            try {
              co_return co_await ref->attachInspector(
                  isolateThreadExecutor->addRef(), timer, timerOffset, *webSocket);
            } catch (...) {
              auto exception = kj::getCaughtExceptionAsKj();
              if (exception.getType() == kj::Exception::Type::DISCONNECTED) {
                KJ_LOG(INFO, "Inspector client detached"_kj);
                co_return;
              }
              kj::throwException(kj::mv(exception));
            }
          } else {
            isolates.erase(id);
          }
        }
        KJ_LOG(INFO, kj::str("Unknown worker session [", id, "]"));
        co_return co_await response.sendError(404, "Unknown worker session", responseHeaders);
      }
      co_return co_await response.sendError(400, "Invalid request", responseHeaders);
    }

    if (method != kj::HttpMethod::GET) {
      co_return co_await response.sendError(501, "Unsupported Operation", responseHeaders);
    }

    if (url.endsWith("/json/version")) {
      responseHeaders.set(kj::HttpHeaderId::CONTENT_TYPE, MimeType::JSON.toString());
      auto content = kj::str("{\"Browser\": \"workerd\", \"Protocol-Version\": \"1.3\" }");
      auto out = response.send(200, "OK", responseHeaders, content.size());
      co_return co_await out->write(content.asBytes());
    } else if (url.endsWith("/json") || url.endsWith("/json/list") ||
        url.endsWith("/json/list?for_tab")) {
      responseHeaders.set(kj::HttpHeaderId::CONTENT_TYPE, MimeType::JSON.toString());
      auto baseWsUrl = KJ_UNWRAP_OR(headers.get(kj::HttpHeaderId::HOST),
          { co_return co_await response.sendError(400, "Bad Request", responseHeaders); });

      kj::Vector<kj::String> entries(isolates.size());
      kj::Vector<kj::String> toRemove;
      for (auto& entry: isolates) {
        // Upgrading the weak ref tells whether the isolate still exists.
        KJ_IF_SOME(ref, entry.value->tryAddStrongRef()) {
          (void)ref;
          kj::Vector<kj::String> fields(9);
          fields.add(kj::str("\"id\":\"", entry.key, "\""));
          fields.add(kj::str("\"title\":\"workerd: worker ", entry.key, "\""));
          fields.add(kj::str("\"type\":\"node\""));
          fields.add(kj::str("\"description\":\"workerd worker\""));
          fields.add(kj::str("\"webSocketDebuggerUrl\":\"ws://", baseWsUrl, "/", entry.key, "\""));
          fields.add(kj::str(
              "\"devtoolsFrontendUrl\":\"devtools://devtools/bundled/js_app.html?experiments=true&v8only=true&ws=",
              baseWsUrl, "/\""));
          fields.add(kj::str(
              "\"devtoolsFrontendUrlCompat\":\"devtools://devtools/bundled/inspector.html?experiments=true&v8only=true&ws=",
              baseWsUrl, "/\""));
          fields.add(kj::str("\"faviconUrl\":\"https://workers.cloudflare.com/favicon.ico\""));
          fields.add(kj::str("\"url\":\"https://workers.dev\""));
          entries.add(kj::str('{', kj::strArray(fields, ","), '}'));
        } else {
          toRemove.add(kj::str(entry.key));
        }
      }
      for (auto& key: toRemove) {
        isolates.erase(key);
      }

      auto content = kj::str('[', kj::strArray(entries, ","), ']');
      auto out = response.send(200, "OK", responseHeaders, content.size());
      co_return co_await out->write(content.asBytes()).attach(kj::mv(content), kj::mv(out));
    }

    co_return co_await response.sendError(500, "Not yet implemented", responseHeaders);
  }

  // Inspector connections are long-lived WebSockets that must not hold the server open, so they
  // live on this HttpServer's own TaskSet and take no part in draining.
  kj::Promise<void> listen(kj::Own<kj::ConnectionReceiver> listener) {
    co_return co_await server.listenHttp(*listener);
  }

  void registerIsolate(kj::StringPtr name, Worker::Isolate& isolate) {
    isolates.insert(kj::str(name), isolate.getWeakRef());
  }

 private:
  kj::Own<const kj::Executor> isolateThreadExecutor;
  kj::Timer& timer;
  kj::HttpHeaderTable& headerTable;
  kj::HashMap<kj::String, kj::Own<const Worker::Isolate::WeakIsolateRef>> isolates;
  kj::HttpServer server;
  kj::Maybe<InspectorServiceIsolateRegistrar&> registrar;
};

InspectorServiceIsolateRegistrar::~InspectorServiceIsolateRegistrar() noexcept(true) {
  KJ_IF_SOME(service, *inspectorService.lockExclusive()) {
    service.invalidateRegistrar();
  }
}

void InspectorServiceIsolateRegistrar::registerIsolate(
    kj::StringPtr name, Worker::Isolate& isolate) {
  KJ_IF_SOME(service, *inspectorService.lockExclusive()) {
    service.registerIsolate(name, isolate);
  }
}

void InspectorServiceIsolateRegistrar::attach(InspectorService& service) {
  *inspectorService.lockExclusive() = service;
}

void InspectorServiceIsolateRegistrar::detach() {
  *inspectorService.lockExclusive() = kj::none;
}

uint startInspector(kj::String inspectorAddress, InspectorServiceIsolateRegistrar& registrar) {
  static constexpr uint UNASSIGNED_PORT = 0;
  static constexpr uint DEFAULT_PORT = 9229;
  kj::MutexGuarded<uint> inspectorPort(UNASSIGNED_PORT);

  // V8 requires CPU profiling to start and stop on the thread that runs JavaScript, so inspector
  // messages are dispatched on this (the isolate) thread: its executor goes to the inspector
  // service, which `Isolate::attachInspector()` uses to run its dispatch loop here.
  auto isolateThreadExecutor = kj::getCurrentThreadExecutor().addRef();

  kj::Thread thread([inspectorAddress = kj::mv(inspectorAddress), &inspectorPort, &registrar,
                        isolateThreadExecutor = kj::mv(isolateThreadExecutor)]() mutable {
    kj::AsyncIoContext io = kj::setupAsyncIo();
    kj::HttpHeaderTable::Builder headerTableBuilder;
    auto inspectorService = kj::heap<InspectorService>(
        kj::mv(isolateThreadExecutor), io.provider->getTimer(), headerTableBuilder, registrar);
    auto ownHeaderTable = headerTableBuilder.build();
    auto& network = io.provider->getNetwork();

    // A failure to listen is not reported: the port is never assigned, and the starting thread
    // keeps waiting for it.
    auto listen = (kj::coCapture(
        [&network, &inspectorAddress, &inspectorPort, &inspectorService]() -> kj::Promise<void> {
      auto parsed = co_await network.parseAddress(inspectorAddress, DEFAULT_PORT);
      auto listener = parsed->listen();
      // Signals the starting thread that the inspector is ready.
      *inspectorPort.lockExclusive() = listener->getPort();
      KJ_LOG(INFO, "Inspector is listening");
      co_await inspectorService->listen(kj::mv(listener));
    }))();

    kj::NEVER_DONE.wait(io.waitScope);
  });
  thread.detach();

  return inspectorPort.when([](const uint& port) { return port != UNASSIGNED_PORT; },
      [](const uint& port) { return port; });
}

uint16_t factory_start_inspector(const WorkerFactory& factory, ::rust::Str address) {
  auto& impl = factory.getImpl();
  KJ_REQUIRE(impl.inspectorRegistrar == kj::none, "the inspector is already running");
  auto& registrar = *impl.inspectorRegistrar.emplace(kj::heap<InspectorServiceIsolateRegistrar>());
  return startInspector(kj::str(address), registrar);
}

}  // namespace workerd::server
