// FILENAME: tests/mutex_thread_pool_test.cpp

#include "theta/thread_pool/mutex_thread_pool.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <latch>
#include <memory>
#include <optional>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "theta/thread_pool/detail/pi_support.hpp"

namespace {

namespace ex = theta::execution;

struct StopEnvironment {
  std::stop_token token;

  std::stop_token get_stop_token() const noexcept { return token; }
};

struct ScheduleReceiver {
  using receiver_concept = ex::receiver_t;

  StopEnvironment env;
  std::optional<theta::TaskRunMode>& mode;

  StopEnvironment get_env() const noexcept { return env; }
  void set_value() noexcept { mode = theta::TaskRunMode::kExecute; }
  void set_stopped() noexcept { mode = theta::TaskRunMode::kShutdownStop; }
};

struct RunProbe : theta::TaskNode {
  RunProbe() : TaskNode{.execute = &RunProbe::run} {}

  static void run(theta::TaskNode* node, theta::TaskRunMode mode) noexcept {
    static_cast<RunProbe*>(node)->mode = mode;
  }

  std::optional<theta::TaskRunMode> mode;
};

int nested_wait(theta::MutexThreadPool& pool, int depth) {
  if (depth == 0) return 1;

  auto result = ex::sync_wait(ex::then(ex::schedule(pool.scheduler()), [&] {
    EXPECT_TRUE(pool.is_in_pool());
    return 1 + nested_wait(pool, depth - 1);
  }));
  return result.value_or(0);
}

TEST(MutexThreadPoolTest, MultiProducerPostPreservesFifo) {
  constexpr std::size_t kProducers = 4;
  constexpr std::size_t kTasksPerProducer = 256;
  std::array<std::vector<std::size_t>, kProducers> observed;
  std::latch start(1);
  theta::MutexThreadPool pool(0);
  EXPECT_EQ(pool.num_threads(), 1U);

  std::array<std::jthread, kProducers> producers;
  for (std::size_t producer = 0; producer < producers.size(); ++producer) {
    producers[producer] = std::jthread([&, producer] {
      start.wait();
      for (std::size_t index = 0; index < kTasksPerProducer; ++index) {
        pool.post(
            [&, producer, index] { observed[producer].push_back(index); });
      }
    });
  }
  start.count_down();
  for (auto& producer : producers) producer.join();
  pool.join();

  for (const auto& sequence : observed) {
    ASSERT_EQ(sequence.size(), kTasksPerProducer);
    for (std::size_t index = 0; index < sequence.size(); ++index) {
      EXPECT_EQ(sequence[index], index);
    }
  }
}

TEST(MutexThreadPoolTest, ExecutionPipeline) {
  theta::MutexThreadPool first(2);
  theta::MutexThreadPool second(3);
  std::array<int, 32> values{};

  auto started = ex::starts_on(first.scheduler(), ex::then(ex::just(), [&] {
                                 EXPECT_TRUE(first.is_in_pool());
                                 return 6;
                               }));
  auto doubled = ex::let_value(std::move(started),
                               [](int& value) { return ex::just(value * 2); });
  auto transferred = ex::continues_on(std::move(doubled), second.scheduler());
  auto tiled = ex::bulk(std::move(transferred), values.size(),
                        [&](std::size_t index, int value) {
                          EXPECT_TRUE(second.is_in_pool());
                          values[index] = value;
                        });
  auto result = ex::sync_wait(
      ex::then(ex::when_all(std::move(tiled), ex::just(5)),
               [](int left, int right) noexcept { return left + right; }));

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, 17);
  for (const int value : values) EXPECT_EQ(value, 12);
}

TEST(MutexThreadPoolTest, CancellationAndStopCompleteScheduledWork) {
  std::latch entered(1);
  std::latch release(1);
  std::optional<theta::TaskRunMode> cancelled;
  std::optional<theta::TaskRunMode> queued;
  std::stop_source stop_source;
  theta::MutexThreadPool pool(1);
  pool.post([&] {
    entered.count_down();
    release.wait();
  });
  entered.wait();

  stop_source.request_stop();
  auto cancelled_op = ex::connect(
      ex::schedule(pool.scheduler()),
      ScheduleReceiver{StopEnvironment{stop_source.get_token()}, cancelled});
  ex::start(cancelled_op);
  EXPECT_EQ(cancelled, theta::TaskRunMode::kShutdownStop);

  auto queued_op = ex::connect(ex::schedule(pool.scheduler()),
                               ScheduleReceiver{StopEnvironment{}, queued});
  ex::start(queued_op);
  pool.request_stop();
  release.count_down();
  pool.join();
  EXPECT_EQ(queued, theta::TaskRunMode::kShutdownStop);
}

TEST(MutexThreadPoolTest, SaturatedNestedWaitsKeepPostsOnPrimaryWorkers) {
  constexpr std::ptrdiff_t kWorkers = 3;
  constexpr std::ptrdiff_t kParents = 24;
  constexpr int kDepth = 5;
  std::latch first_wave_started(kWorkers);
  std::latch begin_waits(1);
  std::latch first_wave_completed(kWorkers);
  std::latch release_primary(1);
  std::atomic<bool> unrelated_ran{false};
  std::atomic<bool> overflow_ran{false};
  std::atomic<int> completed{0};
  theta::MutexThreadPool pool(kWorkers);
  theta::MutexThreadPool relay(1);

  const auto post_parent = [&](bool first_wave) {
    pool.post([&, first_wave] {
      EXPECT_LT(theta::detail::current_worker_context().worker_index,
                pool.num_threads());
      if (first_wave) {
        first_wave_started.count_down();
        begin_waits.wait();
      }

      auto returned =
          ex::continues_on(ex::schedule(relay.scheduler()), pool.scheduler());
      auto result = ex::sync_wait(ex::then(std::move(returned), [&] {
        EXPECT_TRUE(pool.is_in_pool());
        if (theta::detail::current_worker_context().worker_index >=
            pool.num_threads()) {
          overflow_ran.store(true, std::memory_order_relaxed);
        }
        return nested_wait(pool, kDepth);
      }));
      EXPECT_EQ(result, kDepth + 1);
      completed.fetch_add(1, std::memory_order_relaxed);

      if (first_wave) {
        first_wave_completed.count_down();
        release_primary.wait();
      }
    });
  };

  for (std::ptrdiff_t index = 0; index < kWorkers; ++index) post_parent(true);
  first_wave_started.wait();
  pool.post([&] {
    EXPECT_LT(theta::detail::current_worker_context().worker_index,
              pool.num_threads());
    unrelated_ran.store(true, std::memory_order_relaxed);
  });
  for (std::ptrdiff_t index = kWorkers; index < kParents; ++index) {
    post_parent(false);
  }
  begin_waits.count_down();

  first_wave_completed.wait();
  EXPECT_TRUE(overflow_ran.load(std::memory_order_relaxed));
  EXPECT_FALSE(unrelated_ran.load(std::memory_order_relaxed));
  release_primary.count_down();
  pool.join();
  relay.join();

  EXPECT_TRUE(unrelated_ran.load(std::memory_order_relaxed));
  EXPECT_EQ(completed.load(std::memory_order_relaxed), kParents);
}

TEST(MutexThreadPoolTest, WorkerJoinDrainsAndSealsAdmission) {
  std::latch submissions_ready(1);
  RunProbe accepted;
  RunProbe late_external;
  RunProbe late_continuation;
  theta::MutexThreadPool pool(1);
  pool.post([&] {
    submissions_ready.wait();
    pool.join();
  });
  pool.enqueue_task(&accepted);
  submissions_ready.count_down();

  std::jthread concurrent_join([&] { pool.join(); });
  pool.join();
  concurrent_join.join();

  EXPECT_EQ(accepted.mode, theta::TaskRunMode::kExecute);
  pool.enqueue_task(&late_external);
  pool.enqueue_continuation(&late_continuation);
  EXPECT_EQ(late_external.mode, theta::TaskRunMode::kShutdownStop);
  EXPECT_EQ(late_continuation.mode, theta::TaskRunMode::kShutdownStop);
}

TEST(MutexThreadPoolTest, LastOwnerCanResetInsideCallback) {
  std::latch release(1);
  std::latch destroyed(1);
  bool trailing_ran = false;
  auto pool = std::make_shared<theta::MutexThreadPool>(1);
  const std::weak_ptr weak(pool);
  auto* handle = pool.get();
  handle->post([owner = std::move(pool), &release, &destroyed]() mutable {
    release.wait();
    owner.reset();
    destroyed.count_down();
  });
  handle->post([&] { trailing_ran = true; });
  release.count_down();
  destroyed.wait();

  EXPECT_TRUE(weak.expired());
  theta::detail::reap_retired_worker_threads();
  EXPECT_TRUE(trailing_ran);
}

}  // namespace
