# Copyright (c) 2026 Cloudflare, Inc.
# Licensed under the Apache 2.0 license found in the LICENSE file or at:
#     https://opensource.org/licenses/Apache-2.0

@0xe82187e02a763e0d;

using Cxx = import "/capnp/c++.capnp";
using Workerd = import "/workerd/server/workerd.capnp";
$Cxx.namespace("workerd::server::admin");
$Cxx.allowCancellation;

struct AddWorkerResult {
  union {
    added @0 :Void;
    alreadyLoaded @1 :Void;
    restartRequired @2 :Text;
    error @3 :Text;
  }
}

struct RemoveWorkerResult {
  union {
    removed @0 :Void;
    notFound @1 :Void;
    restartRequired @2 :Text;
    error @3 :Text;
  }
}

struct DispatchScheduledResult {
  union {
    accepted @0 :ScheduledCompletion;
    notFound @1 :Void;
    noHandler @2 :Void;
    error @3 :Text;
  }
}

struct RepointBindingResult {
  union {
    ok @0 :Void;
    notFound @1 :Void;
    notRemote @2 :Void;
    error @3 :Text;
  }
}

struct MoveActorsResult {
  union {
    # The number of objects handed off to the target member.
    moved @0 :UInt32;
    # `serviceName` names no Worker service of this instance.
    notFound @1 :Void;
    # The target address names no live, non-draining holder of the Worker's namespaces.
    unavailable @2 :Void;
    error @3 :Text;
  }
}

struct WorkerCpu {
  # One Worker service's counters since this process compiled the service. Each is monotonic for
  # the life of the service (and of the process, if a removed service is added again under the
  # same name).
  serviceName @0 :Text;
  cpuMicros @1 :UInt64;
  # The CPU time spent running its JavaScript, in microseconds: the time its isolate was held
  # under lock, on the threads that served it.
  droppedTraces @2 :List(UInt64);
  # The traces each `tailBatch` target dropped, because its queue was full or their delivery
  # failed, by the target's index in the Worker's `tails`. The entry of a target that does not
  # batch is 0, and the targets after the last one that has had a trace are left out.
}

interface ScheduledCompletion {
  # One dispatched scheduled event's settlement. The event runs detached from this capability:
  # dropping it, or losing the admin connection, does not cancel the handler.

  wait @0 () -> (outcome :Text, retry :Bool, deadlineExceeded :Bool);
  # Resolves once the event's handler and its waitUntil tasks have settled. `outcome` names the
  # event's outcome ("ok", "exception", ...); `retry` is false when the handler called noRetry().
  # A dispatch its deadline cut short reports `deadlineExceeded`, outcome "exceededWallTime" and
  # `retry` true: the cancellation destroys the event's context, so a noRetry() the handler made
  # is not observable.
}

interface WorkerdAdmin {
  # Privileged process control interface served over the connected Unix stream passed by --admin-fd.

  stats @0 () -> (workerServiceCount :UInt32, workers :List(WorkerCpu));
  # `workers` has one entry per Worker service: the config's, in config order, then the
  # dynamically added ones, the removed ones not listed. Worker Loader workers are not services
  # and have no entry.

  # Adds the Worker `worker` to the service graph as `serviceName`, which must not be the name of
  # a configured service. `digest` identifies the configuration: adding the same digest again
  # answers `alreadyLoaded`, a different one `restartRequired`.
  #
  # A Worker whose configuration only a restart could serve is refused: `inherit`, containers
  # (the Worker's `containerEngine` and a namespace's `container` options), a
  # `durableObjectUniqueKeyModifier`, a `workflowsEngine`, workerLoader and access bindings, the
  # inspector, and the module, binding, wrapped-depth and size limits (see
  # `DynamicWorkerPolicy`).
  #
  # Durable Object topology is the Worker's own: a namespace's storage is the disk service its
  # `durableObjectStorage` names, which must be a writable disk of this instance, and in cluster
  # mode the namespaces join the cluster before their storage opens, as a config's do. Their
  # unique keys must not be those of a namespace this instance already runs.
  addWorker @1 (serviceName :Text, digest :Data, worker :Workerd.Worker)
      -> (result :AddWorkerResult);

  # Removes a Worker added by `addWorker`: new invocations fail at once and `serviceName` is free
  # for another `addWorker` while the old Worker's requests and waitUntil tasks drain.
  removeWorker @2 (serviceName :Text) -> (result :RemoveWorkerResult);

  # Delivers a ScheduledEvent to the default entrypoint of `serviceName`. Answers `accepted` as
  # soon as the event runs: it then survives RPC cancellation and the admin channel's shutdown,
  # the removal drain counts it, and the process exit drain waits for it. A `deadlineMs` above
  # zero cancels the event that long after acceptance, at the handler's next yield to the event
  # loop. `noHandler` answers a Worker whose default entrypoint does not export scheduled().
  dispatchScheduled @3 (serviceName :Text, scheduledTimeMs :Int64, cron :Text, deadlineMs :UInt32)
      -> (result :DispatchScheduledResult);

  # Points a remote binding of Worker `serviceName`, named `bindingName`, at `targetService` on the
  # instance advertising `address` in the cluster. The binding must have been configured with a
  # `clusterAddress` (a service binding or a Durable Object namespace binding). Requests already
  # started, open WebSockets and existing stubs keep their old target; new requests and stubs go
  # to the new one. The Worker is not reloaded. `notRemote` answers a binding without a cluster
  # address.
  repointBinding @4 (serviceName :Text, bindingName :Text, targetService :Text, address :Text)
      -> (result :RepointBindingResult);

  # Hands about `share` (0..1) of the Durable Objects this instance leads for `serviceName`'s
  # clustered namespaces to the cluster member advertising `address`, hottest first by recent
  # request heat. Each is stopped like a removal's handoff (WebSockets close with 1001, work in
  # flight finishes within the stop timeout, then the object is uploaded and its leader record
  # names the target at the next epoch), so the target opens it from the bucket on its next
  # request and this instance does not claim it again. A `share` below 1 leaves at least one
  # object here. `unavailable` answers an address with no live, non-draining member that holds
  # every one of the Worker's clustered namespaces.
  #
  # With `byHeat` true, `share` is a fraction of the instance's total request heat for the
  # Worker's clustered namespaces: the hottest objects are moved until their summed heat
  # reaches it (at least one object when `share` is above 0 and there is any heat), instead of
  # a fraction of the object count. An object moved by `moveActors` is not selected again by
  # `moveActors` for 60 seconds, on the instance that moved it and on the one that received it.
  moveActors @5 (serviceName :Text, share :Float32, address :Text, byHeat :Bool)
      -> (result :MoveActorsResult);
}
