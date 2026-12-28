// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "tail-batcher.h"

#include <kj/test.h>

namespace workerd::server {
namespace {

kj::Own<Trace> makeTrace(uint index, size_t bytesUsed = 0) {
  auto trace = kj::refcounted<Trace>(kj::none /* stableId */, kj::none, kj::none, kj::none,
      kj::none, nullptr, kj::none, ExecutionModel::STATELESS);
  trace->bytesUsed = bytesUsed;
  // The id stands in for the trace's identity in deliveries.
  trace->logs.add(kj::UNIX_EPOCH, LogLevel::INFO, kj::str(index));
  return trace;
}

struct Delivered {
  kj::Vector<kj::Vector<kj::String>> batches;
};

// Whether a promise resolved, polled by the test.
struct Waiter {
  bool done = false;
  kj::Maybe<kj::Promise<void>> running;
  void arm(kj::Promise<void> p) {
    running = p.then([this]() { done = true; },
        [](kj::Exception&& e) { KJ_FAIL_EXPECT("flush failed", e); })
                   .eagerlyEvaluate(nullptr);
  }
};

struct ErrorHandler final: public kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&& exception) override {
    KJ_FAIL_EXPECT(exception);
  }
};

// A TraceBatcher whose deliveries `fixture` records; a delivery stalls until
// `release()` is called when `hold` is set.
struct Fixture {
  kj::EventLoop loop;
  kj::WaitScope waitScope{loop};
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  ErrorHandler errorHandler;
  kj::TaskSet tasks{errorHandler};
  Delivered delivered;
  bool hold = false;
  kj::Vector<kj::Own<kj::PromiseFulfiller<void>>> pending;
  kj::Rc<uint64_t> dropped = kj::rc<uint64_t>(0);
  kj::Own<TraceBatcher> batcher;

  explicit Fixture(TraceBatcher::Options options = {}) { init(options); }

  void init(TraceBatcher::Options options) {
    batcher = kj::refcounted<TraceBatcher>(options, timer, tasks, dropped.addRef(),
        [this](kj::Array<kj::Own<Trace>> traces) -> kj::Promise<void> {
      auto batch = kj::Vector<kj::String>();
      for (auto& trace: traces) {
        batch.add(kj::str(trace->logs[0].message));
      }
      delivered.batches.add(kj::mv(batch));
      if (hold) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        pending.add(kj::mv(pair.fulfiller));
        return kj::mv(pair.promise);
      }
      return kj::READY_NOW;
    });
  }

  void release() {
    KJ_ASSERT(!pending.empty());
    pending[0]->fulfill();
    for (auto i: kj::indices(pending)) {
      if (i + 1 < pending.size()) pending[i] = kj::mv(pending[i + 1]);
    }
    pending.removeLast();
  }

  // Runs the loop until the work queued so far settles.
  void poll() {
    for (int i = 0; i < 10; ++i) waitScope.poll();
  }

  kj::String batches() const {
    kj::Vector<kj::String> parts;
    for (auto& batch: delivered.batches) {
      kj::Vector<kj::String> items;
      for (auto& item: batch) items.add(kj::str(item));
      parts.add(kj::str("[", kj::strArray(items, ","), "]"));
    }
    return kj::strArray(parts, " ");
  }
};

KJ_TEST("tail batcher: a full batch is delivered at once") {
  Fixture f(TraceBatcher::Options{.maxTraces = 3, .maxDelay = 100 * kj::SECONDS});
  for (uint i = 0; i < 3; ++i) f.batcher->add(makeTrace(i));
  f.waitScope.poll();
  KJ_EXPECT(f.batches() == "[0,1,2]", f.batches());
  KJ_EXPECT(*f.dropped == 0);
}

KJ_TEST("tail batcher: a partial batch waits for maxDelay") {
  Fixture f(TraceBatcher::Options{.maxTraces = 3, .maxDelay = 100 * kj::MILLISECONDS});
  f.batcher->add(makeTrace(0));
  f.waitScope.poll();
  KJ_EXPECT(f.delivered.batches.empty());
  f.timer.advanceTo(f.timer.now() + 50 * kj::MILLISECONDS);
  f.waitScope.poll();
  KJ_EXPECT(f.delivered.batches.empty());
  f.timer.advanceTo(f.timer.now() + 50 * kj::MILLISECONDS);
  f.waitScope.poll();
  KJ_EXPECT(f.batches() == "[0]", f.batches());
}

KJ_TEST("tail batcher: count reached while a batch is in flight starts the next batch") {
  Fixture f(TraceBatcher::Options{.maxTraces = 2, .maxDelay = 100 * kj::SECONDS});
  f.hold = true;
  f.batcher->add(makeTrace(0));
  f.batcher->add(makeTrace(1));
  f.waitScope.poll();
  KJ_EXPECT(f.batches() == "[0,1]", f.batches());
  // Queued while the first batch is in flight.
  f.batcher->add(makeTrace(2));
  f.batcher->add(makeTrace(3));
  f.waitScope.poll();
  KJ_EXPECT(f.delivered.batches.size() == 1);
  f.release();
  f.waitScope.poll();
  KJ_EXPECT(f.batches() == "[0,1] [2,3]", f.batches());
}

KJ_TEST("tail batcher: a backlog goes out as one batch") {
  Fixture f(TraceBatcher::Options{.maxTraces = 2, .maxDelay = 100 * kj::SECONDS});
  f.hold = true;
  f.batcher->add(makeTrace(0));
  f.batcher->add(makeTrace(1));
  f.poll();
  // Queued while the first batch is in flight.
  for (uint i = 2; i < 7; ++i) f.batcher->add(makeTrace(i));
  f.release();
  f.poll();
  KJ_EXPECT(f.batches() == "[0,1] [2,3,4,5,6]", f.batches());
}

KJ_TEST("tail batcher: a batch ends at the trace and byte limits") {
  Fixture f(TraceBatcher::Options{
    .maxTraces = 1, .maxDelay = 100 * kj::SECONDS, .maxBatchTraces = 3, .maxBatchBytes = 100});
  f.hold = true;
  f.batcher->add(makeTrace(0));
  f.poll();
  // Queued while the first batch is in flight.
  for (uint i = 1; i < 5; ++i) f.batcher->add(makeTrace(i));
  f.batcher->add(makeTrace(5, 60));
  f.batcher->add(makeTrace(6, 60));
  // Larger than a batch may be: it goes alone.
  f.batcher->add(makeTrace(7, 200));
  for (uint i = 0; i < 4; ++i) {
    f.release();
    f.poll();
  }
  KJ_EXPECT(f.batches() == "[0] [1,2,3] [4,5] [6] [7]", f.batches());
}

KJ_TEST("tail batcher: traces stay in order across batches") {
  Fixture f(
      TraceBatcher::Options{.maxTraces = 2, .maxDelay = 100 * kj::SECONDS, .maxBatchTraces = 2});
  f.hold = true;
  for (uint i = 0; i < 5; ++i) f.batcher->add(makeTrace(i));
  f.poll();
  f.release();
  f.poll();
  f.release();
  f.poll();
  KJ_EXPECT(f.batches() == "[0,1] [2,3]", f.batches());
  Waiter waiter;
  waiter.arm(f.batcher->flush());
  f.poll();
  KJ_EXPECT(f.batches() == "[0,1] [2,3] [4]", f.batches());
}

KJ_TEST("tail batcher: flush sends a partial batch without waiting out maxDelay") {
  Fixture f(TraceBatcher::Options{.maxTraces = 64, .maxDelay = 100 * kj::SECONDS});
  f.batcher->add(makeTrace(0));
  f.batcher->add(makeTrace(1));
  f.poll();
  KJ_EXPECT(f.delivered.batches.empty());
  Waiter waiter;
  waiter.arm(f.batcher->flush());
  f.poll();
  KJ_EXPECT(waiter.done);
  KJ_EXPECT(f.batches() == "[0,1]", f.batches());
  KJ_EXPECT(f.batcher->pending() == 0);
}

KJ_TEST("tail batcher: flush waits for an in-flight batch") {
  Fixture f(TraceBatcher::Options{.maxTraces = 1, .maxDelay = 100 * kj::SECONDS});
  f.hold = true;
  f.batcher->add(makeTrace(0));
  f.poll();
  f.batcher->add(makeTrace(1));
  Waiter waiter;
  waiter.arm(f.batcher->flush());
  f.poll();
  KJ_EXPECT(!waiter.done);
  f.hold = false;
  f.release();
  f.poll();
  KJ_EXPECT(waiter.done);
  KJ_EXPECT(f.batches() == "[0] [1]", f.batches());
}

KJ_TEST("tail batcher: a full queue drops traces and counts them") {
  Fixture f(TraceBatcher::Options{.maxTraces = 2,
    .maxDelay = 100 * kj::SECONDS,
    .maxBatchTraces = 2,
    .queueBatches = 2,
    .maxBytes = 1024});
  f.hold = true;
  // Batch of 2 in flight, then a queue of up to 4.
  for (uint i = 0; i < 2; ++i) f.batcher->add(makeTrace(i));
  f.waitScope.poll();
  KJ_EXPECT_LOG(WARNING, "tail batch queue is full; dropping traces");
  for (uint i = 2; i < 8; ++i) f.batcher->add(makeTrace(i));
  KJ_EXPECT(*f.dropped == 2);
  KJ_EXPECT(f.batcher->pending() == 6);
}

KJ_TEST("tail batcher: the byte limit drops traces") {
  Fixture f(TraceBatcher::Options{.maxTraces = 1, .maxDelay = 100 * kj::SECONDS, .maxBytes = 100});
  f.hold = true;
  f.batcher->add(makeTrace(0, 60));
  f.poll();
  KJ_EXPECT_LOG(WARNING, "tail batch queue is full; dropping traces");
  f.batcher->add(makeTrace(1, 60));
  f.batcher->add(makeTrace(2, 40));
  f.batcher->add(makeTrace(3, 1));
  KJ_EXPECT(*f.dropped == 1);
  Waiter waiter;
  waiter.arm(f.batcher->flush());
  f.poll();
  f.hold = false;
  f.release();
  f.poll();
  KJ_EXPECT(waiter.done);
  KJ_EXPECT(f.batches() == "[0] [1,2]", f.batches());
}

KJ_TEST("tail batcher: a failed delivery drops and counts its batch and the next continues") {
  kj::EventLoop loop;
  kj::WaitScope waitScope{loop};
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  ErrorHandler errorHandler;
  kj::TaskSet tasks{errorHandler};
  uint batches = 0;
  bool failNext = true;
  auto dropped = kj::rc<uint64_t>(0);
  auto batcher = kj::refcounted<TraceBatcher>(TraceBatcher::Options{}, timer, tasks,
      dropped.addRef(), [&](kj::Array<kj::Own<Trace>>) -> kj::Promise<void> {
    ++batches;
    if (failNext) {
      failNext = false;
      return KJ_EXCEPTION(FAILED, "tail target refused the batch");
    }
    return kj::READY_NOW;
  });
  KJ_EXPECT_LOG(WARNING, "tail batch delivery failed; dropping the batch");
  batcher->add(makeTrace(0));
  {
    Waiter waiter;
    waiter.arm(batcher->flush());
    for (int i = 0; i < 10; ++i) waitScope.poll();
    KJ_EXPECT(waiter.done);
  }
  KJ_EXPECT(batches == 1);
  batcher->add(makeTrace(1));
  {
    Waiter waiter;
    waiter.arm(batcher->flush());
    for (int i = 0; i < 10; ++i) waitScope.poll();
    KJ_EXPECT(waiter.done);
  }
  KJ_EXPECT(batches == 2);
  KJ_EXPECT(*dropped == 1);
  KJ_EXPECT(batcher->pending() == 0);
}

}  // namespace
}  // namespace workerd::server
