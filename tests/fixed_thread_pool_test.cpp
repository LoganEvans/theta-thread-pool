// FILENAME: tests/fixed_thread_pool_test.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <latch>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#include "theta/thread_pool/detail/decaying_histogram.hpp"
#include "theta/thread_pool/detail/pi_support.hpp"

namespace {

namespace ex = theta::ex;

enum class Signal {
  kNone,
  kValue,
  kStopped,
  kError,
};

struct SignalReceiver {
  using receiver_concept = ex::receiver_t;

  Signal* signal;

  void set_value() noexcept { *signal = Signal::kValue; }
  void set_stopped() noexcept { *signal = Signal::kStopped; }
  void set_error(std::exception_ptr) noexcept { *signal = Signal::kError; }
};

struct InlinePool {
  Signal* signal;
  theta::TaskNode* first_node{nullptr};
  size_t submissions{0};

  size_t num_threads() const noexcept { return 2; }

  void enqueue_task(theta::TaskNode* node) noexcept {
    const bool initial_schedule = submissions++ == 0;
    if (initial_schedule) first_node = node;
    node->execute(node, theta::TaskRunMode::kExecute);
    if (!initial_schedule) EXPECT_EQ(*signal, Signal::kNone);
  }
};

struct ErrorCodeSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<>;

  template <typename Receiver>
  struct Op {
    Receiver receiver;

    void start() noexcept {
      ex::set_error(std::move(receiver),
                    std::make_error_code(std::errc::permission_denied));
    }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const {
    return Op<Receiver>{std::move(receiver)};
  }
};

TEST(FixedThreadPool, SchedulePublishesTheOperationItself) {
  Signal signal = Signal::kNone;
  InlinePool pool{&signal};
  const ex::PoolScheduler scheduler{&pool};
  auto op = ex::connect(ex::schedule(scheduler), SignalReceiver{&signal});
  using Op = decltype(op);
  static_assert(std::is_base_of_v<theta::TaskNode, Op>);
  static_assert(!std::is_copy_constructible_v<Op>);
  static_assert(!std::is_move_constructible_v<Op>);
  static_assert(sizeof(Op) <= 4 * sizeof(void*));

  EXPECT_EQ(scheduler, ex::PoolScheduler{&pool});
  ex::start(op);
  EXPECT_EQ(pool.first_node, static_cast<theta::TaskNode*>(&op));
  EXPECT_EQ(pool.submissions, 1U);
  EXPECT_EQ(signal, Signal::kValue);

  theta::FixedThreadPool clamped(0);
  EXPECT_EQ(clamped.num_threads(), 1U);
}

TEST(FixedThreadPool, TransfersValuesAcrossWorkersAndStoresLetValues) {
  theta::FixedThreadPool source(1);
  theta::FixedThreadPool target(1);
  auto sender =
      ex::starts_on(source.scheduler(), ex::just(std::make_unique<int>(17))) |
      ex::then([&](std::unique_ptr<int> value) {
        EXPECT_TRUE(theta::detail::is_in_pool(&source));
        return *value + 1;
      }) |
      ex::continues_on(target.scheduler()) | ex::let_value([&](int& value) {
        EXPECT_TRUE(theta::detail::is_in_pool(&target));
        return ex::then(
            ex::just(&value, 6),
            [](const int* held, int increment) { return *held + increment; });
      });

  EXPECT_EQ(ex::sync_wait(std::move(sender)), std::optional{24});
  EXPECT_EQ(ex::sync_wait(
                ex::then(ex::just(2, 3), [](int a, int b) { return a * b; })),
            std::optional{6});
  EXPECT_EQ(ex::sync_wait(ex::just()), std::optional{std::monostate{}});
  EXPECT_EQ(ex::sync_wait(ex::just(2, 3)), (std::optional{std::tuple{2, 3}}));
}

TEST(FixedThreadPool, WhenAllFlattensValuesAndOmitsVoid) {
  theta::FixedThreadPool pool(3);
  const auto scheduler = pool.scheduler();
  auto result = ex::sync_wait(ex::when_all(
      ex::starts_on(scheduler, ex::just(1)), ex::schedule(scheduler),
      ex::continues_on(ex::just(2, 3), scheduler)));
  EXPECT_EQ(result, (std::optional{std::tuple{1, 2, 3}}));
  EXPECT_EQ(ex::sync_wait(ex::when_all()), std::optional{std::monostate{}});
}

TEST(FixedThreadPool, BulkTilesRunConcurrentlyAndVisitEveryIndex) {
  constexpr size_t kCount = 10000;
  theta::FixedThreadPool pool(4);
  std::array<std::atomic<unsigned>, kCount> visits{};
  std::array<std::thread::id, 2> worker_ids{};
  std::atomic<size_t> sum{0};
  std::latch both_tiles(2);

  auto work = ex::bulk(ex::schedule(pool.scheduler()), kCount, [&](size_t i) {
    if (i == 0 || i == kCount / 16) {
      const size_t slot = i == 0 ? 0 : 1;
      worker_ids[slot] = std::this_thread::get_id();
      both_tiles.arrive_and_wait();
    }
    visits[i].fetch_add(1, std::memory_order_relaxed);
    sum.fetch_add(i, std::memory_order_relaxed);
  });
  ASSERT_TRUE(ex::sync_wait(std::move(work)).has_value());
  EXPECT_NE(worker_ids[0], worker_ids[1]);
  EXPECT_EQ(sum.load(), kCount * (kCount - 1) / 2);
  for (const auto& visit : visits) EXPECT_EQ(visit.load(), 1U);
}

TEST(FixedThreadPool, BulkKeepsSubmitterAliveUntilAllTilesAreEnqueued) {
  theta::FixedThreadPool pool(4);
  for (int i = 0; i < 500; ++i) {
    Signal signal = Signal::kNone;
    InlinePool inline_pool{&signal};
    size_t inline_visits = 0;
    auto op =
        ex::connect(ex::bulk(ex::schedule(ex::PoolScheduler{&inline_pool}), 32,
                             [&](size_t) { ++inline_visits; }),
                    SignalReceiver{&signal});
    ex::start(op);
    EXPECT_EQ(inline_pool.submissions, 9U);
    EXPECT_EQ(inline_visits, 32U);
    EXPECT_EQ(signal, Signal::kValue);

    std::atomic<size_t> visits{0};
    auto work = ex::starts_on(
        pool.scheduler(), ex::just(3) | ex::bulk(32, [&](size_t, int& value) {
                            visits.fetch_add(static_cast<size_t>(value),
                                             std::memory_order_relaxed);
                          }));
    ASSERT_EQ(ex::sync_wait(std::move(work)), std::optional{3});
    EXPECT_EQ(visits.load(), 96U);
  }
}

TEST(FixedThreadPool, BulkHandlesZeroCountAndPropagatesTileFailure) {
  theta::FixedThreadPool pool(2);
  auto zero = ex::just(7) | ex::bulk(0, [](size_t, int&) { ADD_FAILURE(); });
  EXPECT_EQ(ex::sync_wait(std::move(zero)), std::optional{7});
  auto fail = ex::schedule(pool.scheduler()) | ex::bulk(16, [](size_t i) {
                if (i == 0) throw std::runtime_error("tile failure");
              });
  EXPECT_THROW(ex::sync_wait(std::move(fail)), std::runtime_error);
}

TEST(FixedThreadPool, StopsBeforeStartAndAtSchedulerHandoff) {
  theta::FixedThreadPool pool(1);
  std::stop_source before;
  before.request_stop();
  EXPECT_FALSE(
      ex::sync_wait(ex::schedule(pool.scheduler()), before.get_token()));

  std::stop_source during;
  auto work = ex::then(ex::just(),
                       [&] {
                         during.request_stop();
                         return 7;
                       }) |
              ex::continues_on(pool.scheduler()) |
              ex::then([](int) { ADD_FAILURE(); });
  EXPECT_FALSE(ex::sync_wait(std::move(work), during.get_token()));
}

TEST(FixedThreadPool, SyncWaitRethrowsAndWhenAllCancelsSiblingBranches) {
  theta::FixedThreadPool pool(2);
  auto fail = [] { throw std::runtime_error("branch failure"); };
  EXPECT_THROW(ex::sync_wait(ex::then(ex::just(), fail)), std::runtime_error);
  EXPECT_THROW(ex::sync_wait(ErrorCodeSender{}), std::system_error);

  std::atomic<bool> entered{false};
  auto sibling = ex::starts_on(
      pool.scheduler(), ex::then(ex::just(), [&] { entered.store(true); }));
  EXPECT_THROW(ex::sync_wait(ex::when_all(ex::then(ex::just(), fail),
                                          std::move(sibling))),
               std::runtime_error);
  EXPECT_FALSE(entered.load());
}

TEST(FixedThreadPool, SaturatedWorkersCanNestSyncWaitThreeLevelsDeep) {
  constexpr size_t kParents = 32;
  constexpr size_t kWorkers = 4;
  std::promise<size_t> outcome;
  auto result = outcome.get_future();
  std::thread driver([outcome = std::move(outcome)]() mutable {
    std::latch initial_workers(kWorkers);
    std::atomic<size_t> completed{0};
    theta::FixedThreadPool pool(kWorkers);
    const auto scheduler = pool.scheduler();
    for (size_t i = 0; i < kParents; ++i) {
      pool.post([&, i] {
        if (i < kWorkers) initial_workers.arrive_and_wait();
        auto work = ex::starts_on(
            scheduler,
            ex::just(1) | ex::then([&](int outer) {
              auto middle = ex::starts_on(
                  scheduler, ex::just(1) | ex::then([&](int inner) {
                               const auto leaf = ex::sync_wait(
                                   ex::starts_on(scheduler, ex::just(1)));
                               return inner + leaf.value_or(-100);
                             }));
              return outer + ex::sync_wait(std::move(middle)).value_or(-100);
            }));
        if (ex::sync_wait(std::move(work)) == 3) completed.fetch_add(1);
      });
    }
    pool.join();
    outcome.set_value(completed.load());
  });

  if (result.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
    driver.detach();
    FAIL() << "Nested sync_wait did not finish within five seconds";
  }
  driver.join();
  EXPECT_EQ(result.get(), kParents);
}

TEST(FixedThreadPool, JoinDrainsConcurrentProducersAndDestructorDrains) {
  constexpr size_t kProducers = 8;
  constexpr size_t kTasks = 50000;
  theta::FixedThreadPool pool(4);
  std::atomic<size_t> completed{0};
  std::array<std::thread, kProducers> producers;
  for (auto& producer : producers) {
    producer = std::thread([&] {
      for (size_t i = 0; i < kTasks / kProducers; ++i) {
        pool.post([&] { completed.fetch_add(1, std::memory_order_relaxed); });
      }
    });
  }
  for (auto& producer : producers) producer.join();
  pool.join();
  EXPECT_EQ(completed.load(), kTasks);

  {
    theta::FixedThreadPool draining(1);
    draining.post([&] {
      draining.post([&] { completed.fetch_add(1, std::memory_order_relaxed); });
    });
  }
  EXPECT_EQ(completed.load(), kTasks + 1);
}

TEST(FixedThreadPool, RequestStopCompletesQueuedAndNewOperationsAsStopped) {
  Signal queued_signal = Signal::kNone;
  Signal new_signal = Signal::kNone;
  std::latch entered(1);
  std::latch release(1);
  std::atomic<bool> detached_ran{false};
  theta::FixedThreadPool pool(1);
  pool.post([&] {
    entered.count_down();
    release.wait();
  });
  entered.wait();

  auto queued = ex::connect(ex::schedule(pool.scheduler()),
                            SignalReceiver{&queued_signal});
  ex::start(queued);
  auto unstarted =
      ex::connect(ex::schedule(pool.scheduler()), SignalReceiver{&new_signal});
  pool.post([&] { detached_ran.store(true); });
  pool.request_stop();
  ex::start(unstarted);
  release.count_down();
  pool.join();
  EXPECT_EQ(queued_signal, Signal::kStopped);
  EXPECT_EQ(new_signal, Signal::kStopped);
  EXPECT_FALSE(detached_ran.load());
}

TEST(DecayingLog2Histogram, MedianResistsTailAndTracksShiftAfterDecay) {
  theta::detail::DecayingLog2Histogram histogram;
  EXPECT_EQ(histogram.median_ns(), 0U);
  for (int i = 0; i < 950; ++i) histogram.record_ns(100000);
  for (int i = 0; i < 50; ++i) histogram.record_ns(50000000);

  EXPECT_EQ(histogram.sample_count(), 1000U);
  EXPECT_NEAR(static_cast<double>(histogram.median_ns()), 100000.0, 1000.0);
  EXPECT_GT(histogram.quantile_ns(0.99), 33554432U);
  histogram.decay_half();
  EXPECT_EQ(histogram.sample_count(), 500U);
  for (int i = 0; i < 950; ++i) histogram.record_ns(50000000);
  EXPECT_GT(histogram.median_ns(), 33554432U);

  histogram.clear();
  EXPECT_EQ(histogram.sample_count(), 0U);
  histogram.record_ns(0);
  histogram.record_ns(std::numeric_limits<uint64_t>::max());
  EXPECT_EQ(histogram.quantile_ns(0.5), 0U);
  EXPECT_EQ(histogram.quantile_ns(1.0), (uint64_t{1} << 63) - 1);
  histogram.decay_half();
  EXPECT_EQ(histogram.sample_count(), 0U);
}

TEST(CriticalSectionScope, TracksNestedDepthOnWorkerAndCallingThread) {
  auto exercise = [] {
    const auto initial = theta::detail::current_critical_section_depth();
    const auto& slot = theta::detail::current_critical_section_slot();
    EXPECT_EQ(slot.depth.load(), 0U);
    {
      const theta::CriticalSectionScope outer;
      EXPECT_EQ(theta::detail::current_critical_section_depth(), initial + 1);
      EXPECT_EQ(slot.depth.load(), 1U);
      {
        const theta::CriticalSectionScope inner;
        EXPECT_EQ(theta::detail::current_critical_section_depth(), initial + 2);
        EXPECT_EQ(slot.depth.load(), 2U);
      }
      EXPECT_EQ(theta::detail::current_critical_section_depth(), initial + 1);
    }
    EXPECT_EQ(theta::detail::current_critical_section_depth(), initial);
    EXPECT_EQ(slot.depth.load(), 0U);
  };

  exercise();
  theta::FixedThreadPool pool(1);
  ASSERT_TRUE(
      ex::sync_wait(ex::schedule(pool.scheduler()) | ex::then(exercise)));
}

}  // namespace
