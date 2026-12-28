// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

#include <workerd/io/trace.h>
#include <workerd/util/sentry.h>

#include <kj/async.h>
#include <kj/function.h>
#include <kj/refcount.h>
#include <kj/vector.h>

namespace workerd::server {

// Collects the completed traces of one buffered tail target of a worker and
// delivers them in batches: one delivery per batch, started at once when
// `maxTraces` traces are queued or after the oldest trace has waited
// `maxDelay`. One batch is in flight per target at a time; traces completed
// meanwhile queue, and the next batch takes as many of them as a batch may
// hold, so batches arrive in order and grow with the backlog.
//
// The queue is bounded by trace count and bytes; when full, a new trace is
// dropped. A failed delivery drops its batch and logs a warning; the batch is
// not retried. Both kinds of dropped trace are counted.
class TraceBatcher final: public kj::Refcounted {
 public:
  struct Options {
    // Queued traces that start a batch at once.
    uint32_t maxTraces = 64;
    // Longest the oldest queued trace waits for a batch.
    kj::Duration maxDelay = 100 * kj::MILLISECONDS;
    // A batch holds at most this many traces, or `maxTraces` if that is more,
    // and ends before the trace that takes its `bytesUsed` past
    // `maxBatchBytes`. It always holds one trace.
    uint32_t maxBatchTraces = 1024;
    uint64_t maxBatchBytes = 4 * 1024 * 1024;
    // Traces queued (not in flight) may reach `queueBatches` times the most a
    // batch holds, and their `bytesUsed` at most `maxBytes`; beyond either,
    // new traces drop.
    uint32_t queueBatches = 4;
    uint64_t maxBytes = 16 * 1024 * 1024;
  };

  // Delivers one non-empty batch of traces.
  using Deliver = kj::Function<kj::Promise<void>(kj::Array<kj::Own<Trace>>)>;

  // `tasks` runs the send loop, so a task set can wait for it. `drops` counts the traces
  // dropped; whoever shares it reads the count.
  TraceBatcher(Options options,
      kj::Timer& timer,
      kj::TaskSet& tasks,
      kj::Rc<uint64_t> drops,
      Deliver deliver);

  // Queues `trace` for delivery; drops it when the queue is full.
  void add(kj::Own<Trace> trace);

  // Sends what is queued without waiting out `maxDelay`. The returned promise
  // resolves once the queue is empty and no batch is in flight.
  kj::Promise<void> flush();

  // Traces queued or in flight.
  size_t pending() const;

 private:
  struct Entry {
    kj::Own<Trace> trace;
    // When the trace was queued.
    kj::TimePoint at;
  };

  kj::Promise<void> pump(kj::Own<TraceBatcher> self);

  Options options;
  kj::Timer& timer;
  kj::TaskSet& tasks;
  kj::Rc<uint64_t> drops;
  Deliver deliver;
  kj::Vector<Entry> queue;
  uint64_t queuedBytes = 0;
  // Traces in the batch being delivered.
  size_t inFlight = 0;
  bool pumping = false;
  bool flushNow = false;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> wake;
  kj::Vector<kj::Own<kj::PromiseFulfiller<void>>> waiters;
};

}  // namespace workerd::server
