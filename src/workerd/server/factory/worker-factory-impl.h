// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

// The private state behind worker-factory.h, shared by the factory's source files.

#include "single-tenant-policy.h"
#include "tail-batcher.h"
#include "worker-factory.h"

#include <workerd/api/actor.h>
#include <workerd/api/memory-cache.h>
#include <workerd/io/io-thread-context.h>
#include <workerd/server/alarm-scheduler.h>
#include <workerd/server/container-client.h>
#include <workerd/server/facet-tree-index.h>
#include <workerd/server/server/bridge.rs.h>
#include <workerd/server/workerd-admin.capnp.h>
#include <workerd/server/workerd.capnp.h>

#include <capnp/rpc-twoparty.h>
#include <capnp/serialize.h>

#include <atomic>

namespace workerd::server {

using kj_rs::Rust;

// A kj string as Rust text. A kj string need not be UTF-8 (a JS string with a lone surrogate, a
// peer's bytes): `toRust` throws for one that is not, as suits a name or a key; `toRustString`
// replaces what is not with U+FFFD, as suits free text (an exception's description), and does
// not throw.
inline ::rust::Str toRust(kj::StringPtr str) {
  return ::rust::Str(str.begin(), str.size());
}
inline ::rust::String toRustString(kj::StringPtr str) {
  return ::rust::String::lossy(str.begin(), str.size());
}
inline kj::Maybe<::rust::Str> toRust(kj::Maybe<kj::StringPtr> str) {
  return str.map([](kj::StringPtr s) { return toRust(s); });
}
inline kj::Maybe<kj::String> toKj(const kj::Maybe<::rust::Str>& str) {
  return str.map([](const ::rust::Str& s) { return kj::str(s); });
}
inline kj::Maybe<kj::String> toKj(const kj::Maybe<::rust::String>& str) {
  return str.map([](const ::rust::String& s) { return kj::str(s); });
}
inline kj::Own<Frankenvalue> toOwn(Frankenvalue value) {
  return kj::heap<Frankenvalue>(kj::mv(value));
}
inline kj::Maybe<kj::Own<Frankenvalue>> toOwn(kj::Maybe<Frankenvalue> value) {
  return value.map([](Frankenvalue& v) { return toOwn(kj::mv(v)); });
}

// =======================================================================================

class InspectorService;

// The registration point for isolates with the inspector service, which lives on its own thread.
// The inspector service attaches itself when it starts and detaches when it stops.
class InspectorServiceIsolateRegistrar final {
 public:
  InspectorServiceIsolateRegistrar() = default;
  ~InspectorServiceIsolateRegistrar() noexcept(true);
  KJ_DISALLOW_COPY_AND_MOVE(InspectorServiceIsolateRegistrar);

  void registerIsolate(kj::StringPtr name, Worker::Isolate& isolate);

 private:
  void attach(InspectorService& service);
  void detach();

  kj::MutexGuarded<kj::Maybe<InspectorService&>> inspectorService;
  friend class InspectorService;
};

// Starts the inspector on `address` on its own thread and returns the port it listens on.
uint startInspector(kj::String address, InspectorServiceIsolateRegistrar& registrar);

// =======================================================================================

// CPU time one Worker service's workers spent running their JavaScript, in nanoseconds while
// their isolate was locked. Atomic: a worker's lock is taken on whichever thread serves it.
class CpuCounter final {
 public:
  void add(uint64_t nanos) const {
    nanosTotal.fetch_add(nanos, std::memory_order_relaxed);
  }
  uint64_t nanos() const {
    return nanosTotal.load(std::memory_order_relaxed);
  }

 private:
  mutable std::atomic<uint64_t> nanosTotal{0};
};

class WorkerFactory::Impl final: private kj::TaskSet::ErrorHandler {
 public:
  Impl(WorkerFactory& factory,
      jsg::V8System& v8System,
      kj::Timer& timer,
      const kj::MonotonicClock& monotonicClock,
      kj::Network& network,
      kj::EntropySource& entropySource,
      kj::Filesystem& fs,
      kj::Own<Options> options,
      ::rust::Vec<uint64_t> config);

  jsg::V8System& v8System;
  kj::Timer& timer;
  const kj::MonotonicClock& monotonicClock;
  kj::Network& network;
  // Expires with this factory, which owns every container cleanup that uses `network`.
  WeakOwner<kj::Network&> weakNetwork;
  kj::EntropySource& entropySource;
  kj::Filesystem& fs;
  kj::Own<Options> options;

  // The reader borrows the message, so the message is declared first.
  ::rust::Vec<uint64_t> configMessage;
  capnp::FlatArrayMessageReader configReader;
  config::Config::Reader config;

  capnp::ByteStreamFactory byteStreamFactory;
  kj::HttpHeaderTable::Builder headerTableBuilder;
  capnp::HttpOverCapnpFactory httpOverCapnpFactory;
  ThreadContext threadContext;
  kj::Own<kj::HttpHeaderTable> headerTable;

  kj::Own<api::MemoryCacheProvider> memoryCacheProvider;
  ChannelTokenHandler channelTokenHandler;
  kj::Maybe<::rust::Box<ServerHandle>> server;
  kj::Maybe<kj::Own<InspectorServiceIsolateRegistrar>> inspectorRegistrar;

  // Each Worker service's CPU time, by service name. Kept for the life of the factory, so a
  // service removed and added again under the same name continues where it left off.
  kj::HashMap<kj::String, kj::Rc<CpuCounter>> workerCpu;
  kj::Rc<CpuCounter> workerCpuCounter(kj::StringPtr name);

  // The traces each Worker service's batched tail targets dropped, by service name and then by
  // the target's `batch_key`. Kept for the life of the factory, like `workerCpu`; a target's
  // batcher counts into its entry.
  kj::HashMap<kj::String, kj::Vector<kj::Rc<uint64_t>>> tailDrops;

  // The Docker client of an actor's container. Actors and `setInactivityTimeout()` timers own the
  // client; while one lives, the actor's next incarnation takes the same one.
  struct Container {
    kj::Maybe<ContainerClient&> client;
    // Cancels `cleanup` when the next client takes the container over.
    kj::Canceler canceler;
    // Docker removing the container, once the last client to hold it has shut down.
    kj::ForkedPromise<void> cleanup = kj::Promise<void>(kj::READY_NOW).fork();
  };
  // By container id. A callback of each client points at its entry.
  kj::HashMap<kj::String, kj::Own<Container>> containers;
  // Set by factory_shutdown_containers: no actor may acquire a container client any more.
  bool containerShutdownStarted = false;

  // Background work no request owns: container cleanup, trace delivery, and the Rust server's
  // tasks (factory_spawn). Declared last, so that it is destroyed first: a task may hold anything
  // else here.
  kj::TaskSet tasks;
  // How many tasks factory_spawn has added; factory_settle_tasks waits for it to stop growing.
  uint64_t spawnCount = 0;

  const ServerHandle& getServer() const;

 private:
  void taskFailed(kj::Exception&& exception) override;
};

// Everything requests on a compiled worker share. Refcounted so that the I/O channel factory of a
// request in flight keeps it alive after the server drops the worker.
class CompiledWorker::Impl final: public kj::Refcounted, private kj::TaskSet::ErrorHandler {
 public:
  Impl(const WorkerFactory& factory, kj::String name);

  const WorkerFactory& factory;
  kj::String name;
  WorkerTimerChannel timerChannel;
  kj::Maybe<kj::Rc<OtlpSpanExporter>> otlpExporter;
  bool otlpExportsLogs = false;
  double otlpSampleRatio = 1;
  kj::String otlpInstanceId;
  kj::TaskSet waitUntilTasks;
  // Each buffered tail target that batches its traces (`tailBatch`), by the target's
  // `batch_key`.
  kj::HashMap<uint32_t, kj::Rc<TraceBatcher>> tailBatchers;
  // Runs the batchers' send loops.
  kj::TaskSet tailBatchTasks;

  // The compiled compatibility flags of a config worker; a dynamic worker's live in its source.
  kj::Own<capnp::MallocMessageBuilder> flagsArena;
  // A dynamic worker's source: its `env`, its tails and the content its script points into.
  kj::Maybe<DynamicWorkerSource> dynamicSource;
  // The config message a dynamically added worker was compiled from (`addWorker`): its script
  // points into it, so it lives as long as the worker.
  kj::Own<kj::Array<uint64_t>> configWords;
  // A dynamic worker's I/O channel tables, numbered as the runtime numbers channels: the
  // subrequest table starts with `IoContext::SPECIAL_SUBREQUEST_CHANNEL_COUNT` slots for the
  // global outbound (or a null outbound when the source gave none), then the capabilities the
  // `env` held in cap-table order; actor classes and RPC channels start from zero. The Rust
  // channel factory serves the numbers past these tables (the worker's own `ctx.exports`). Empty
  // for a config worker, whose whole table is the Rust side's.
  kj::Vector<kj::Rc<IoChannelFactory::SubrequestChannel>> subrequestChannels;
  kj::Vector<kj::Rc<IoChannelFactory::ActorClassChannel>> actorClassChannels;
  kj::Vector<kj::Rc<IoChannelFactory::RpcChannel>> rpcChannels;
  kj::Maybe<kj::String> accessBlobHeader;
  bool isDynamic = false;

  // The resolved configuration of the Worker's remote Durable Object namespace bindings, by
  // actor channel, shared with the JS binding objects the Worker's `env` holds.
  kj::Rc<api::RemoteActorNamespaceStates> remoteNamespaces;

  kj::Maybe<kj::Own<const Worker>> worker;
  // Held from compilation until `worker_set_ctx_exports()` fills the object in; none for a worker
  // whose script failed to compile.
  kj::Maybe<jsg::V8Ref<v8::Object>> ctxExportsHandle;

  WorkerInfo info;
  // How long the phases of compiling the worker took, which `workerd bench` reports for the
  // throwaway copies `factory_start_throwaway_worker()` compiles.
  WorkerStartupTiming startupTiming{};

  const Worker& getWorker() const {
    return *KJ_ASSERT_NONNULL(worker);
  }

 private:
  void taskFailed(kj::Exception&& exception) override;
};

// The storage of a namespace: its directory (none in memory), the VFS, and the alarm scheduler.
class ActorStorage::Impl final: public kj::Refcounted {
 public:
  Impl(const WorkerFactory& factory,
      kj::Maybe<kj::Own<const kj::Directory>> directory,
      kj::String uniqueKey,
      ::rust::Box<ActorNamespaceHandle> actors);

  // Declared first: the VFS's hooks and the alarm scheduler call into it.
  ::rust::Box<ActorNamespaceHandle> actors;
  kj::Maybe<kj::Own<const kj::Directory>> directory;
  kj::Own<const kj::Directory> vfsDirectory;  // the in-memory directory when there is none
  // What SQLite opens files through: `vfsDirectory`, or in a cluster a wrapper that fences opens
  // on the lease and reports WAL writes, which the cluster ignores for the scheduler's database.
  kj::Own<const kj::Directory> sqliteDirectory;
  SqliteDatabase::Vfs vfs;
  kj::String uniqueKey;
  kj::Own<AlarmScheduler> alarmScheduler;

  // The facet index of the root actor `rootKey`, read from disk for one operation; none when it
  // does not exist (so no facet can have storage).
  kj::Maybe<kj::Own<FacetTreeIndex>> getFacetTreeIndexIfNotEmpty(
      const kj::Directory& dir, kj::StringPtr rootKey);

  kj::Path getSqlitePath(kj::StringPtr rootKey, uint facetId, kj::StringPtr suffix = ""_kj);
  void deleteFacet(
      const kj::Directory& dir, kj::StringPtr rootKey, FacetTreeIndex& index, uint facetId);
  void deleteDescendantStorage(const kj::Directory& dir, kj::StringPtr rootKey, uint parentId);
  void cloneFacet(const kj::Directory& dir,
      kj::StringPtr rootKey,
      FacetTreeIndex& index,
      uint srcId,
      uint dstId);
};

class RpcClient::Impl final {
 public:
  // A connection and its RPC system, shared by the capabilities obtained over it.
  struct Session: public kj::Refcounted {
    explicit Session(kj::Own<kj::AsyncIoStream> connection)
        : connection(kj::mv(connection)),
          rpcSystem(*this->connection),
          bootstrap(rpcSystem.bootstrap()) {}
    kj::Own<kj::AsyncIoStream> connection;
    capnp::TwoPartyClient rpcSystem;
    // The peer's bootstrap, obtained once. A bootstrap after the connection failed with calls out
    // starts a new RPC connection over the same TwoPartyVatNetwork, which still counts the failed
    // one as busy: capnp's check of that throws from the bootstrap call itself, instead of
    // failing its calls as disconnected.
    capnp::Capability::Client bootstrap;
  };

  Impl(const WorkerFactory& factory, kj::Own<Session> session, rpc::WorkerdBootstrap::Client target)
      : factory(factory),
        session(kj::mv(session)),
        target(kj::mv(target)) {}

  const WorkerFactory& factory;
  kj::Own<Session> session;
  // Where events go: the session's bootstrap, or an actor obtained over it.
  rpc::WorkerdBootstrap::Client target;
};

// The `WorkerdBootstrap` a peer sees over capnp: every event it starts goes to `service`.
class WorkerdBootstrapImpl final: public rpc::WorkerdBootstrap::Server {
 public:
  WorkerdBootstrapImpl(kj::Rc<IoChannelFactory::SubrequestChannel> service,
      capnp::HttpOverCapnpFactory& httpOverCapnpFactory);
  kj::Promise<void> startEvent(StartEventContext context) override;

 private:
  kj::Rc<IoChannelFactory::SubrequestChannel> service;
  capnp::HttpOverCapnpFactory& httpOverCapnpFactory;
  class EventDispatcherImpl;
};

// The debug port: every service's entrypoints and actors, looked up through the server.
class WorkerdDebugPortImpl final: public rpc::WorkerdDebugPort::Server {
 public:
  WorkerdDebugPortImpl(
      ::rust::Box<ServerHandle> server, capnp::HttpOverCapnpFactory& httpOverCapnpFactory);
  kj::Promise<void> getEntrypoint(GetEntrypointContext context) override;
  kj::Promise<void> getActor(GetActorContext context) override;
  kj::Promise<void> describeActorNamespace(DescribeActorNamespaceContext context) override;
  kj::Promise<void> registerActorAlarm(RegisterActorAlarmContext context) override;

 private:
  ::rust::Box<ServerHandle> server;
  capnp::HttpOverCapnpFactory& httpOverCapnpFactory;
};

// The admin channel: process control for the program that started this one (--admin-fd). Every
// answer comes from the server, looked up through the handle.
class WorkerdAdminImpl final: public admin::WorkerdAdmin::Server {
 public:
  WorkerdAdminImpl(const WorkerFactory& factory, ::rust::Box<ServerHandle> server);

  kj::Promise<void> stats(StatsContext context) override;
  kj::Promise<void> addWorker(AddWorkerContext context) override;
  kj::Promise<void> removeWorker(RemoveWorkerContext context) override;
  kj::Promise<void> dispatchScheduled(DispatchScheduledContext context) override;
  kj::Promise<void> repointBinding(RepointBindingContext context) override;
  kj::Promise<void> moveActors(MoveActorsContext context) override;

 private:
  // For the checks on what a dynamically added Worker may configure.
  const WorkerFactory& factory;
  ::rust::Box<ServerHandle> server;
};

// One dispatched scheduled event's completion (`ScheduledCompletion`): waits on the event the
// server runs, detached from this capability. Each call waits once more; the event runs once.
class ScheduledCompletionImpl final: public admin::ScheduledCompletion::Server {
 public:
  explicit ScheduledCompletionImpl(::rust::Box<ScheduledCompletion> completion);

  kj::Promise<void> wait(WaitContext context) override;

 private:
  ::rust::Box<ScheduledCompletion> completion;
};

// Trims the name off a durable id longer than production keeps (1024 bytes).
Worker::Actor::Id normalizeActorId(Worker::Actor::Id id);

}  // namespace workerd::server
