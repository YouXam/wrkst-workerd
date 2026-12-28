// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "tail-batcher.h"

#include <kj/debug.h>

namespace workerd::server {

TraceBatcher::TraceBatcher(
    Options options, kj::Timer& timer, kj::TaskSet& tasks, kj::Rc<uint64_t> drops, Deliver deliver)
    : options(options),
      timer(timer),
      tasks(tasks),
      drops(kj::mv(drops)),
      deliver(kj::mv(deliver)) {
  this->options.maxBatchTraces = kj::max(options.maxTraces, options.maxBatchTraces);
}

void TraceBatcher::add(kj::Own<Trace> trace) {
  auto bytes = trace->bytesUsed;
  auto maxQueued = uint64_t(options.maxBatchTraces) * options.queueBatches;
  if (queue.size() >= maxQueued || queuedBytes + bytes > options.maxBytes) {
    auto dropped = ++*drops;
    KJ_LOG(WARNING, "tail batch queue is full; dropping traces", dropped);
    return;
  }
  queuedBytes += bytes;
  queue.add(Entry{kj::mv(trace), timer.now()});
  if (!pumping) {
    pumping = true;
    tasks.add(pump(kj::addRef(*this)));
  } else if (queue.size() >= options.maxTraces) {
    KJ_IF_SOME(fulfiller, wake) {
      fulfiller->fulfill();
      wake = kj::none;
    }
  }
}

kj::Promise<void> TraceBatcher::flush() {
  if (!pumping && queue.empty()) {
    return kj::READY_NOW;
  }
  flushNow = true;
  KJ_IF_SOME(fulfiller, wake) {
    fulfiller->fulfill();
    wake = kj::none;
  }
  if (!pumping) {
    pumping = true;
    tasks.add(pump(kj::addRef(*this)));
  }
  auto pair = kj::newPromiseAndFulfiller<void>();
  waiters.add(kj::mv(pair.fulfiller));
  return kj::mv(pair.promise);
}

size_t TraceBatcher::pending() const {
  return queue.size() + inFlight;
}

kj::Promise<void> TraceBatcher::pump(kj::Own<TraceBatcher> self) {
  KJ_DEFER({
    pumping = false;
    flushNow = false;
    inFlight = 0;
    auto toWake = kj::mv(waiters);
    for (auto& fulfiller: toWake) fulfiller->fulfill();
  });
  for (;;) {
    if (queue.empty()) co_return;
    if (queue.size() < options.maxTraces && !flushNow && options.maxDelay > 0 * kj::SECONDS) {
      auto remaining = options.maxDelay - (timer.now() - queue.front().at);
      if (remaining > 0 * kj::SECONDS) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        wake = kj::mv(pair.fulfiller);
        co_await timer.afterDelay(remaining).exclusiveJoin(kj::mv(pair.promise));
        wake = kj::none;
        if (!flushNow && queue.size() < options.maxTraces) continue;
      }
    }
    if (queue.empty()) co_return;
    auto maxCount = kj::min(queue.size(), size_t(options.maxBatchTraces));
    size_t count = 0;
    uint64_t bytes = 0;
    while (count < maxCount) {
      auto size = queue[count].trace->bytesUsed;
      if (count > 0 && bytes + size > options.maxBatchBytes) break;
      bytes += size;
      ++count;
    }
    queuedBytes -= bytes;
    kj::Vector<kj::Own<Trace>> batch(count);
    for (size_t i = 0; i < count; ++i) {
      batch.add(kj::mv(queue[i].trace));
    }
    // `kj::Vector` has no removeFirst; shift the rest down.
    for (size_t i = count; i < queue.size(); ++i) {
      queue[i - count] = kj::mv(queue[i]);
    }
    queue.truncate(queue.size() - count);
    inFlight = count;
    auto array = batch.releaseAsArray();
    co_await kj::evalNow([&]() {
      return deliver(kj::mv(array));
    }).catch_([this, count](kj::Exception&& e) {
      *drops += count;
      KJ_LOG(WARNING, "tail batch delivery failed; dropping the batch", e);
    });
    inFlight = 0;
  }
}

}  // namespace workerd::server
