// FILENAME: tests/fixed_thread_pool_test.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <future>
#include <latch>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <theta/arch.hpp>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#if THETA_OS_LINUX
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <theta/pi_mutex.hpp>
#endif

#include "theta/thread_pool/detail/decaying_histogram.hpp"
#include "theta/thread_pool/detail/pi_support.hpp"

namespace alloc_probe {
inline thread_local size_t heap_allocation_count = 0;
}  // namespace alloc_probe

#if THETA_ASAN_ENABLED || THETA_TSAN_ENABLED
extern "C" void __sanitizer_malloc_hook(const volatile void*, size_t) {
  ++alloc_probe::heap_allocation_count;
}
extern "C" void __sanitizer_free_hook(const volatile void*) {}
#else
void* operator new(size_t size) {
  ++alloc_probe::heap_allocation_count;
  if (void* block = std::malloc(size == 0 ? 1 : size)) return block;
  throw std::bad_alloc();
}
void operator delete(void* block) noexcept { std::free(block); }
void operator delete(void* block, size_t) noexcept { std::free(block); }
#endif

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

struct PoolManualCompletion {
  void* operation{nullptr};
  void (*deliver)(void*) noexcept {nullptr};

  void complete() const noexcept { deliver(operation); }
};

struct PoolManualSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<>;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t()>;

  PoolManualCompletion* completion;

  template <typename Receiver>
  struct Op {
    using operation_state_concept = ex::operation_state_t;

    Receiver receiver;
    PoolManualCompletion* completion;

    void start() noexcept {
      *completion = {
          this, [](void* operation) noexcept {
            ex::set_value(std::move(static_cast<Op*>(operation)->receiver));
          }};
    }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return Op<Receiver>{std::move(receiver), completion};
  }
};

struct EmergencyClaimGates {
  bool pause_drainer{true};
  std::latch claim_paused{1};
  std::latch resume_claim{1};
  std::latch drainer_idle{1};
  std::latch resume_drainer{1};
  std::atomic<bool> first_ran{false};
};

struct FixedPoolRaceEvents {
  using Event = theta::detail::FixedPoolTestEvent;

  static inline std::atomic<FixedPoolRaceEvents*> active{nullptr};

  FixedPoolRaceEvents(const theta::FixedThreadPool& pool,
                      EmergencyClaimGates* gates = nullptr) noexcept
      : identity(pool.pool_identity()),
        emergency(gates),
        original(theta::detail::fixed_pool_faults_for_test()) {
    active.store(this, std::memory_order_release);
    auto faults = original;
    faults.on_event = &on_event;
    if (gates != nullptr) faults.on_before_emergency_claim = &before_claim;
    theta::detail::set_fixed_pool_faults_for_test(faults);
  }

  FixedPoolRaceEvents(const FixedPoolRaceEvents&) = delete;
  FixedPoolRaceEvents& operator=(const FixedPoolRaceEvents&) = delete;

  ~FixedPoolRaceEvents() {
    theta::detail::set_fixed_pool_faults_for_test(original);
    active.store(nullptr, std::memory_order_release);
  }

  static void before_claim() noexcept {
    auto* ptr = active.load(std::memory_order_acquire);
    if (ptr == nullptr ||
        theta::detail::current_worker_context().pool != ptr->identity) {
      return;
    }
    auto& gates = *ptr->emergency;
    if (!gates.claim_paused.try_wait()) {
      gates.claim_paused.count_down();
      gates.resume_claim.wait();
    }
  }

  static void on_event(Event event) noexcept {
    auto* ptr = active.load(std::memory_order_acquire);
    if (ptr == nullptr ||
        theta::detail::current_worker_context().pool != ptr->identity) {
      return;
    }
    auto& probe = *ptr;
    switch (event) {
      case Event::kSyncWaitEntered:
        ++probe.sync_wait_entries;
        break;
      case Event::kParkProbe:
        ++probe.park_probes;
        probe.completed_at_park.store(
            probe.completed.load(std::memory_order_acquire),
            std::memory_order_release);
        break;
      case Event::kHelperParking:
        ++probe.helper_parks;
        break;
      case Event::kEligibleHelperParking:
        ++probe.eligible_helper_parks;
        break;
      case Event::kWorkerIdleWithEmergency:
        if (auto* gates = probe.emergency;
            gates != nullptr && gates->pause_drainer &&
            gates->first_ran.load(std::memory_order_acquire) &&
            !gates->drainer_idle.try_wait()) {
          gates->drainer_idle.count_down();
          gates->resume_drainer.wait();
        }
        break;
      case Event::kEmergencyDeferred:
        probe.deferred.store(true, std::memory_order_release);
        break;
    }
  }

  static void fail_overflow_thread() noexcept {
    auto faults = theta::detail::fixed_pool_faults_for_test();
    faults.fail_overflow_thread = true;
    theta::detail::set_fixed_pool_faults_for_test(faults);
  }

  const void* const identity;
  EmergencyClaimGates* const emergency;
  const theta::detail::FixedPoolFaultConfig original;
  std::atomic<size_t> sync_wait_entries{0};
  std::atomic<size_t> completed{0};
  std::atomic<size_t> completed_at_park{0};
  std::atomic<size_t> park_probes{0};
  std::atomic<size_t> helper_parks{0};
  std::atomic<size_t> eligible_helper_parks{0};
  std::atomic<bool> deferred{false};
};

template <typename Predicate>
bool wait_for_pool_event(Predicate ready) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!ready()) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::yield();
  }
  return true;
}

TEST(FixedThreadPool, SpawnFailureWakesParkedSyncWait) {
  PoolManualCompletion completion;
  std::optional<std::monostate> result;
  std::atomic<bool> returned{false};
  std::atomic_flag released;
  std::latch release_publisher{1};
  const auto release = [&] {
    if (!released.test_and_set()) release_publisher.count_down();
  };
  theta::FixedThreadPool pool(2);
  FixedPoolRaceEvents probe(pool);
  pool.post([&] {
    result = ex::sync_wait(PoolManualSender{&completion} |
                           ex::continues_on(pool.scheduler()));
    release();
    returned.store(true);
  });

  const bool entered =
      wait_for_pool_event([&] { return probe.sync_wait_entries.load() != 0; });
  EXPECT_TRUE(entered);
  if (!entered) {
    pool.request_stop();
  } else {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    FixedPoolRaceEvents::fail_overflow_thread();
  }
  pool.post([&] {
    completion.complete();
    release_publisher.wait();
  });

  EXPECT_TRUE(wait_for_pool_event([&] { return returned.load(); }));
  release();
  pool.join();
  EXPECT_EQ(result, std::optional{std::monostate{}});
}

TEST(FixedThreadPool, ExternalPublicationRacesWorkerPark) {
  constexpr size_t kIterations = 1500;
  theta::FixedThreadPool pool(1);
  FixedPoolRaceEvents probe(pool);
  for (size_t i = 0; i < kIterations; ++i) {
    const bool ready = wait_for_pool_event(
        [&] { return probe.completed.load(std::memory_order_acquire) == i; });
    EXPECT_TRUE(ready) << i;
    if (!ready) break;
    for (size_t s = 0; s < (i & 31U); ++s) {
      std::atomic_signal_fence(std::memory_order_seq_cst);
    }
    pool.post([&] { probe.completed.fetch_add(1, std::memory_order_release); });
  }
  EXPECT_TRUE(wait_for_pool_event([&] {
    return probe.completed.load(std::memory_order_acquire) == kIterations;
  }));
  EXPECT_TRUE(wait_for_pool_event([&] {
    return probe.completed_at_park.load(std::memory_order_acquire) ==
           kIterations;
  }));
  pool.join();
  EXPECT_EQ(probe.completed.load(std::memory_order_acquire), kIterations);
}

TEST(FixedThreadPool, CrossPoolSyncWaitKeepsExternalTasksOnPrimary) {
  for (const bool fail_thread : std::array{false, true}) {
    SCOPED_TRACE(fail_thread);
    std::latch release_source{1};
    std::optional<int> result;
    std::atomic<bool> primary_finished{false};
    std::atomic<size_t> external_runs{0};
    theta::FixedThreadPool pool_a(1);
    theta::FixedThreadPool pool_b(1);
    FixedPoolRaceEvents probe(pool_a);

    pool_b.post([&] { release_source.wait(); });
    pool_a.post([&] {
      result =
          ex::sync_wait(ex::starts_on(pool_b.scheduler(), ex::just(21)) |
                        ex::continues_on(pool_a.scheduler()) |
                        ex::then([](int value) noexcept { return value * 2; }));
      primary_finished.store(true);
    });

    EXPECT_TRUE(wait_for_pool_event(
        [&] { return probe.sync_wait_entries.load() != 0; }));
    if (fail_thread) FixedPoolRaceEvents::fail_overflow_thread();
    for (size_t i = 0; i < 2; ++i) {
      pool_a.post([&] {
        EXPECT_TRUE(primary_finished.load());
        ++external_runs;
      });
    }
    release_source.count_down();
    pool_b.join();
    EXPECT_TRUE(wait_for_pool_event([&] { return primary_finished.load(); }));
    pool_a.join();
    EXPECT_EQ(result, std::optional{42});
    EXPECT_EQ(external_runs.load(), 2U);
  }
}

TEST(FixedThreadPool, EmergencyClaimDefersToIdlePrimaryWithHelperParked) {
  EmergencyClaimGates gates;
  PoolManualCompletion completion;
  std::latch publish{1};
  std::latch allow_drain{1};
  std::latch release_helper{1};
  std::atomic<bool> publisher_running{false};
  std::atomic<bool> helper_running{false};
  std::thread::id drainer;
  std::thread::id second_executor;
  theta::FixedThreadPool pool(2);
  FixedPoolRaceEvents probe(pool, &gates);

  pool.post([&] {
    drainer = std::this_thread::get_id();
    publisher_running.store(true);
    publish.wait();
    if (helper_running.load()) {
      pool.enqueue_continuation(theta::detail::make_detached_task(
          [&] { gates.first_ran.store(true); }));
      completion.complete();
      allow_drain.wait();
    }
  });
  EXPECT_TRUE(wait_for_pool_event([&] { return publisher_running.load(); }));

  pool.post([&] {
    auto hold_helper =
        ex::starts_on(pool.scheduler(), ex::just() | ex::then([&]() noexcept {
                                          helper_running.store(true);
                                          release_helper.wait();
                                        }));
    auto second = PoolManualSender{&completion} |
                  ex::continues_on(pool.scheduler()) | ex::then([&]() noexcept {
                    second_executor = std::this_thread::get_id();
                  });
    EXPECT_TRUE(
        ex::sync_wait(ex::when_all(std::move(hold_helper), std::move(second))));
  });

  const bool helper_started =
      wait_for_pool_event([&] { return helper_running.load(); });
  EXPECT_TRUE(helper_started);
  FixedPoolRaceEvents::fail_overflow_thread();
  publish.count_down();
  EXPECT_TRUE(
      wait_for_pool_event([&] { return gates.claim_paused.try_wait(); }));
  allow_drain.count_down();
  EXPECT_TRUE(
      wait_for_pool_event([&] { return gates.drainer_idle.try_wait(); }));
  release_helper.count_down();
  EXPECT_TRUE(
      wait_for_pool_event([&] { return probe.helper_parks.load() != 0; }));
  gates.resume_claim.count_down();
  EXPECT_TRUE(wait_for_pool_event([&] { return probe.deferred.load(); }));
  gates.resume_drainer.count_down();
  pool.join();

  EXPECT_TRUE(gates.first_ran.load());
  EXPECT_EQ(second_executor, drainer);
}

TEST(FixedThreadPool, EmergencyClaimHandlesStalePrecheckAfterDrainerParks) {
  EmergencyClaimGates gates;
  gates.pause_drainer = false;
  PoolManualCompletion completion;
  std::latch publish{1};
  std::latch allow_drain{1};
  std::atomic<bool> publisher_running{false};
  std::thread::id drainer;
  std::thread::id waiter_tid;
  std::thread::id second_executor;
  theta::FixedThreadPool pool(2);
  FixedPoolRaceEvents probe(pool, &gates);

  pool.post([&] {
    drainer = std::this_thread::get_id();
    publisher_running.store(true, std::memory_order_release);
    publish.wait();
    pool.enqueue_continuation(theta::detail::make_detached_task(
        [&] { gates.first_ran.store(true, std::memory_order_release); }));
    allow_drain.wait();
  });
  EXPECT_TRUE(wait_for_pool_event(
      [&] { return publisher_running.load(std::memory_order_acquire); }));

  pool.post([&] {
    waiter_tid = std::this_thread::get_id();
    auto work = PoolManualSender{&completion} |
                ex::continues_on(pool.scheduler()) | ex::then([&]() noexcept {
                  second_executor = std::this_thread::get_id();
                });
    EXPECT_TRUE(ex::sync_wait(std::move(work)));
  });

  EXPECT_TRUE(wait_for_pool_event([&] {
    return publisher_running.load(std::memory_order_acquire) &&
           probe.sync_wait_entries.load(std::memory_order_acquire) != 0;
  }));
  std::this_thread::sleep_for(std::chrono::milliseconds(5));

  FixedPoolRaceEvents::fail_overflow_thread();
  publish.count_down();
  EXPECT_TRUE(
      wait_for_pool_event([&] { return gates.claim_paused.try_wait(); }));

  const size_t parks_before = probe.park_probes.load(std::memory_order_acquire);
  allow_drain.count_down();
  EXPECT_TRUE(wait_for_pool_event([&] {
    return gates.first_ran.load(std::memory_order_acquire) &&
           probe.park_probes.load(std::memory_order_acquire) > parks_before;
  }));

  completion.complete();
  gates.resume_claim.count_down();
  pool.join();

  EXPECT_TRUE(gates.first_ran.load(std::memory_order_acquire));
  EXPECT_EQ(second_executor, drainer);
  EXPECT_NE(second_executor, waiter_tid);
  EXPECT_FALSE(probe.deferred.load(std::memory_order_acquire));
}

TEST(FixedThreadPool, EligibleOverflowHelperLeavesBothExternalQueuesAlone) {
  PoolManualCompletion completion;
  std::atomic<size_t> helper_park_baseline{0};
  std::atomic<size_t> external_runs{0};
  std::atomic<bool> primary_finished{false};
  theta::FixedThreadPool pool(1);
  FixedPoolRaceEvents probe(pool);

  pool.post([&] {
    EXPECT_EQ(ex::sync_wait(ex::starts_on(pool.scheduler(), ex::just(21))),
              std::optional{21});

    const auto external = [&] {
      EXPECT_TRUE(primary_finished.load());
      ++external_runs;
    };
    pool.post(external);
    auto faults = theta::detail::fixed_pool_faults_for_test();
    faults.fail_queue_push = true;
    theta::detail::set_fixed_pool_faults_for_test(faults);
    pool.post(external);
    faults.fail_queue_push = false;
    theta::detail::set_fixed_pool_faults_for_test(faults);

    helper_park_baseline.store(probe.eligible_helper_parks.load());
    EXPECT_TRUE(ex::sync_wait(PoolManualSender{&completion}));
    EXPECT_EQ(external_runs.load(), 0U);
    primary_finished.store(true);
  });

  EXPECT_TRUE(
      wait_for_pool_event([&] { return probe.sync_wait_entries.load() >= 2; }));
  EXPECT_TRUE(wait_for_pool_event([&] {
    return probe.eligible_helper_parks.load() > helper_park_baseline.load();
  }));
  EXPECT_EQ(external_runs.load(), 0U);
  completion.complete();
  pool.join();
  EXPECT_EQ(external_runs.load(), 2U);
}

TEST(FixedThreadPool, OriginContinuationIsStoppedAfterJoin) {
  struct OriginReceiver : SignalReceiver {
    const void* pool;
    auto get_env() const noexcept { return ex::detail::SyncWaitEnv{{}, pool}; }
  };

  theta::FixedThreadPool pool(1);
  pool.join();
  Signal signal = Signal::kNone;
  auto op = ex::connect(ex::schedule(pool.scheduler()),
                        OriginReceiver{{&signal}, pool.pool_identity()});
  ex::start(op);
  EXPECT_EQ(signal, Signal::kStopped);
}

struct ErrorCodeSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<int>;
  using completion_signatures =
      ex::CompletionSignatures<ex::set_value_t(int),
                               ex::set_error_t(std::error_code)>;

  bool fail;

  template <typename Receiver>
  struct Op {
    using operation_state_concept = ex::operation_state_t;

    Receiver receiver;
    bool fail;

    void start() noexcept {
      if (fail) {
        ex::set_error(std::move(receiver),
                      std::make_error_code(std::errc::invalid_argument));
      } else {
        ex::set_value(std::move(receiver), 42);
      }
    }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return Op<Receiver>{std::move(receiver), fail};
  }
};

struct EmptySender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<>;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t()>;

  template <typename Receiver>
  struct EmptyOp {
    using operation_state_concept = ex::operation_state_t;

    static inline thread_local std::optional<Receiver> target;

    EmptyOp() = default;
    EmptyOp(const EmptyOp&) = delete;
    EmptyOp& operator=(const EmptyOp&) = delete;
    EmptyOp(EmptyOp&&) = delete;
    EmptyOp& operator=(EmptyOp&&) = delete;

    void start() noexcept {
      auto receiver = std::move(*target);
      target.reset();
      ex::set_value(std::move(receiver));
    }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const noexcept {
    using Op = EmptyOp<Receiver>;
    static_assert(std::is_empty_v<Op>);
    static_assert(!std::is_move_constructible_v<Op>);
    Op::target.emplace(std::move(receiver));
    return Op{};
  }
};

using StrictResult = std::variant<std::monostate, int, std::error_code>;

template <bool CanStop>
struct StrictErrorCodeReceiver {
  using receiver_concept = ex::receiver_t;

  StrictResult* result;

  void set_value(int value) noexcept { *result = value; }
  void set_error(std::error_code error) noexcept { *result = error; }
  void set_error(std::exception_ptr) noexcept = delete;
  void set_stopped() noexcept
    requires CanStop
  {
    *result = std::monostate{};
  }
};

template <bool CanStop, typename Sender>
void expect_error_code_completion(Sender sender, bool fail) {
  using ValuesAndErrors = ErrorCodeSender::completion_signatures;
  using WithStop = ex::CompletionSignatures<ex::set_value_t(int),
                                            ex::set_error_t(std::error_code),
                                            ex::set_stopped_t()>;
  using Expected = std::conditional_t<CanStop, WithStop, ValuesAndErrors>;
  static_assert(
      std::is_same_v<typename Sender::completion_signatures, Expected>);

  StrictResult result;
  auto op =
      ex::connect(std::move(sender), StrictErrorCodeReceiver<CanStop>{&result});
  ex::start(op);
  const StrictResult expected =
      fail ? StrictResult{std::make_error_code(std::errc::invalid_argument)}
           : StrictResult{42};
  EXPECT_EQ(result, expected);
}

struct MultipleValuesSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<int>;
  using completion_signatures =
      ex::CompletionSignatures<ex::set_value_t(int), ex::set_value_t(int, int)>;

  bool pair;

  template <typename Receiver>
  struct Op {
    using operation_state_concept = ex::operation_state_t;

    Receiver receiver;
    bool pair;

    void start() noexcept {
      if (pair) {
        ex::set_value(std::move(receiver), 19, 23);
      } else {
        ex::set_value(std::move(receiver), 42);
      }
    }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return Op<Receiver>{std::move(receiver), pair};
  }
};

struct ReceiverSensitiveSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<>;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t()>;

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_empty_v<std::remove_cvref_t<Receiver>>) {
    if constexpr (!std::is_empty_v<std::remove_cvref_t<Receiver>>) {
      throw std::runtime_error("child connect");
    }
    return ex::connect(ex::just(), std::move(receiver));
  }
};

struct StrictExceptionReceiver {
  using receiver_concept = ex::receiver_t;

  std::exception_ptr* error;

  void set_value() noexcept { ADD_FAILURE() << "unexpected value"; }
  void set_error(std::exception_ptr caught) noexcept {
    *error = std::move(caught);
  }
  template <typename Error>
  void set_error(Error&&) noexcept = delete;
  void set_stopped() noexcept = delete;
};

TEST(FixedThreadPool, LetValueAdvertisesReceiverDependentConnectError) {
  auto sender = ex::just() | ex::let_value([]() noexcept {
                  return ReceiverSensitiveSender{};
                });
  using Expected =
      ex::CompletionSignatures<ex::set_value_t(),
                               ex::set_error_t(std::exception_ptr)>;
  static_assert(
      std::is_same_v<decltype(sender)::completion_signatures, Expected>);

  std::exception_ptr error;
  auto op = ex::connect(std::move(sender), StrictExceptionReceiver{&error});
  ex::start(op);

  ASSERT_TRUE(error);
  try {
    std::rethrow_exception(error);
  } catch (const std::runtime_error& caught) {
    EXPECT_STREQ(caught.what(), "child connect");
  }
}

template <typename T>
struct ReferenceSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<T&>;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t(T&)>;

  T* value;

  template <typename Receiver>
  struct Op {
    using operation_state_concept = ex::operation_state_t;

    Receiver receiver;
    T* value;

    void start() noexcept { ex::set_value(std::move(receiver), *value); }
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return Op<Receiver>{std::move(receiver), value};
  }
};

template <typename T>
struct StrictReferenceReceiver {
  using receiver_concept = ex::receiver_t;

  T** result;

  void set_value(T& value) noexcept { *result = std::addressof(value); }
  template <typename Error>
  void set_error(Error&&) noexcept = delete;
  void set_stopped() noexcept { ADD_FAILURE() << "unexpected stop"; }
};

using TwoInts = int[2];
using ConstStringRefSender = ReferenceSender<const std::string>;

TEST(FixedThreadPool, ContinuesOnAndBulkPreserveArrayReferenceIdentity) {
  theta::FixedThreadPool pool(2);
  TwoInts values{11, 29};
  TwoInts* result = nullptr;
  std::array<bool, 4> visited{};
  auto sender =
      ReferenceSender<TwoInts>{&values} | ex::continues_on(pool.scheduler()) |
      ex::bulk(visited.size(), [&](size_t index, TwoInts& array) noexcept {
        EXPECT_EQ(&array, &values);
        EXPECT_EQ(array[0], 11);
        EXPECT_EQ(array[1], 29);
        visited.at(index) = true;
      });
  using Expected =
      ex::CompletionSignatures<ex::set_value_t(TwoInts&), ex::set_stopped_t()>;
  static_assert(
      std::is_same_v<decltype(sender)::completion_signatures, Expected>);

  auto op =
      ex::connect(std::move(sender), StrictReferenceReceiver<TwoInts>{&result});
  ex::start(op);
  pool.join();

  ASSERT_EQ(result, &values);
  EXPECT_EQ((*result)[0], 11);
  EXPECT_EQ((*result)[1], 29);
  for (const bool visit : visited) EXPECT_TRUE(visit);
}

TEST(FixedThreadPool, ContinuesOnAndBulkOwnRvalueArrays) {
  theta::FixedThreadPool pool(2);
  TwoInts values{11, 29};
  auto sender =
      ex::just() |
      ex::then([&]() noexcept -> TwoInts&& { return std::move(values); }) |
      ex::continues_on(pool.scheduler()) |
      ex::bulk(1,
               [&](size_t, TwoInts& array) noexcept {
                 EXPECT_NE(&array, &values);
                 array[0] += 2;
               }) |
      ex::then([](TwoInts&& array) noexcept { return array[0] + array[1]; });
  using Expected =
      ex::CompletionSignatures<ex::set_value_t(int), ex::set_stopped_t()>;
  static_assert(
      std::is_same_v<decltype(sender)::completion_signatures, Expected>);

  EXPECT_EQ(ex::sync_wait(std::move(sender)), std::optional{42});
  EXPECT_EQ(values[0], 11);
}

TEST(FixedThreadPool, BulkStringReferenceNeedsNoExceptionCompletion) {
  const std::string input = "borrowed";
  const std::string* result = nullptr;
  size_t calls = 0;
  auto sender = ConstStringRefSender{&input} |
                ex::bulk(8, [&](size_t, const std::string& value) noexcept {
                  EXPECT_EQ(&value, &input);
                  ++calls;
                });
  using Expected = ex::CompletionSignatures<ex::set_value_t(const std::string&),
                                            ex::set_stopped_t()>;
  static_assert(
      std::is_same_v<decltype(sender)::completion_signatures, Expected>);

  auto op = ex::connect(std::move(sender),
                        StrictReferenceReceiver<const std::string>{&result});
  ex::start(op);

  EXPECT_EQ(result, &input);
  EXPECT_EQ(calls, 8U);
}

struct ThrowingCopySender {
  using sender_concept = ex::sender_t;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t()>;

  ThrowingCopySender() = default;
  ThrowingCopySender(const ThrowingCopySender&) noexcept(false) {
    throw std::runtime_error("schedule sender copy");
  }

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return ex::connect(ex::just(), std::move(receiver));
  }
};

struct ThrowingCopyScheduler {
  const ThrowingCopySender* sender;

  const ThrowingCopySender& schedule() const noexcept { return *sender; }
};

template <typename Scheduler>
concept CanSchedule =
    requires(const Scheduler& scheduler) { ex::schedule(scheduler); };

TEST(FixedThreadPool, ScheduleIncludesSenderCopyInNoexcept) {
  const ThrowingCopySender sender;
  const ThrowingCopyScheduler scheduler{&sender};
  static_assert(CanSchedule<ThrowingCopyScheduler>);
  static_assert(!CanSchedule<ex::detail::NoScheduler>);
  static_assert(!noexcept(ex::schedule(scheduler)));

  EXPECT_THROW((void)ex::schedule(scheduler), std::runtime_error);
}

enum class TileCompletion { kValue, kError, kConstError };

struct CountingScheduleState {
  TileCompletion first_completion{TileCompletion::kValue};
  size_t schedules{0};
  size_t starts{0};
  bool running{false};
};

struct CountingScheduleSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<>;
  using completion_signatures =
      ex::CompletionSignatures<ex::set_value_t(),
                               ex::set_error_t(std::error_code)>;

  CountingScheduleState* state;

  template <typename Receiver>
  class Op {
   public:
    using operation_state_concept = ex::operation_state_t;

    Op(Receiver receiver, CountingScheduleState* state) noexcept(
        std::is_nothrow_move_constructible_v<Receiver>)
        : receiver_(std::move(receiver)), state_(state) {}
    Op(const Op&) = delete;
    Op& operator=(const Op&) = delete;

    void start() noexcept {
      auto* current = state_;
      const bool first = current->starts++ == 0;
      current->running = true;
      if (first && current->first_completion == TileCompletion::kError) {
        ex::set_error(std::move(receiver_), error_);
        error_.clear();
      } else if (first &&
                 current->first_completion == TileCompletion::kConstError) {
        ex::set_error(std::move(receiver_), std::as_const(error_));
        error_.clear();
      } else {
        ex::set_value(std::move(receiver_));
      }
      current->running = false;
    }

   private:
    Receiver receiver_;
    CountingScheduleState* state_;
    std::error_code error_{std::make_error_code(std::errc::invalid_argument)};
  };

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return Op<Receiver>{std::move(receiver), state};
  }
};

struct CountingScheduler {
  using scheduler_concept = ex::scheduler_t;

  CountingScheduleState* state;

  bool operator==(const CountingScheduler&) const noexcept = default;

  auto schedule() const noexcept {
    ++state->schedules;
    return CountingScheduleSender{state};
  }
};

template <typename Scheduler>
struct AdvertisedSchedulerSender {
  using sender_concept = ex::sender_t;
  using value_tuple = std::tuple<int>;
  using completion_signatures = ex::CompletionSignatures<ex::set_value_t(int)>;

  Scheduler scheduler;

  auto get_env() const noexcept { return ex::detail::CompletionEnv{scheduler}; }

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
    return ex::connect(ex::just(42), std::move(receiver));
  }
};

TEST(FixedThreadPool, BulkRunsEachIndexOnAdvertisedCustomScheduler) {
  CountingScheduleState state;
  std::array<size_t, 16> visits{};
  auto sender = AdvertisedSchedulerSender{CountingScheduler{&state}} |
                ex::bulk(visits.size(), [&](size_t index, int& value) noexcept {
                  EXPECT_TRUE(state.running);
                  EXPECT_EQ(value, 42);
                  ++visits.at(index);
                });

  expect_error_code_completion<true>(std::move(sender), false);
  EXPECT_EQ(state.schedules, visits.size());
  EXPECT_EQ(state.starts, visits.size());
  for (const size_t count : visits) EXPECT_EQ(count, 1U);
}

TEST(FixedThreadPool, BulkOwnsCustomSchedulerErrorsEmittedAsLvalues) {
  for (const auto completion :
       {TileCompletion::kError, TileCompletion::kConstError}) {
    CountingScheduleState state{.first_completion = completion};
    auto sender = AdvertisedSchedulerSender{CountingScheduler{&state}} |
                  ex::bulk(16, [](size_t, int&) noexcept {
                    ADD_FAILURE() << "unexpected bulk invocation";
                  });

    expect_error_code_completion<true>(std::move(sender), true);
    EXPECT_EQ(state.schedules, 16U);
    EXPECT_EQ(state.starts, 16U);
  }
}

TEST(FixedThreadPool, BulkAdvertisesAndDeliversCustomScheduleSetupError) {
  const ThrowingCopySender child;
  auto sender = AdvertisedSchedulerSender{ThrowingCopyScheduler{&child}} |
                ex::bulk(16, [](size_t, int&) noexcept {
                  ADD_FAILURE() << "unexpected bulk invocation";
                });
  using Expected = ex::CompletionSignatures<ex::set_value_t(int),
                                            ex::set_error_t(std::exception_ptr),
                                            ex::set_stopped_t()>;
  static_assert(
      std::is_same_v<decltype(sender)::completion_signatures, Expected>);

  EXPECT_THROW((void)ex::sync_wait(std::move(sender)), std::runtime_error);
}

struct ContinuationPool {
  size_t tasks{0};
  size_t continuations{0};

  const void* pool_identity() const noexcept { return this; }

  void enqueue_task(theta::TaskNode* node) noexcept {
    ++tasks;
    run(node);
  }

  void enqueue_continuation(theta::TaskNode* node) noexcept {
    ++continuations;
    run(node);
  }

  void run(theta::TaskNode* node) noexcept {
    const theta::detail::WorkerContextGuard context({.pool = this});
    node->execute(node, theta::TaskRunMode::kExecute);
  }
};

TEST(FixedThreadPool, ScheduleUsesSyncWaitOriginAcrossScheduledEnvironment) {
  ContinuationPool origin;
  ContinuationPool remote;
  const ex::PoolScheduler origin_scheduler{&origin};
  const ex::PoolScheduler remote_scheduler{&remote};

  EXPECT_TRUE(ex::sync_wait(ex::schedule(origin_scheduler)));
  EXPECT_EQ(origin.tasks, 1U);
  EXPECT_EQ(origin.continuations, 0U);

  const theta::detail::WorkerContextGuard context({.pool = &origin});
  EXPECT_TRUE(ex::sync_wait(ex::schedule(origin_scheduler)));
  EXPECT_EQ(origin.continuations, 1U);

  EXPECT_TRUE(ex::sync_wait(
      ex::starts_on(remote_scheduler, ex::schedule(origin_scheduler))));
  EXPECT_EQ(remote.tasks, 1U);
  EXPECT_EQ(remote.continuations, 0U);
  EXPECT_EQ(origin.tasks, 1U);
  EXPECT_EQ(origin.continuations, 2U);
}

struct WaitHookPool {
  enum class Event { kRegister, kEnter, kDrive, kExit, kUnregister };

  theta::TaskNode* pending{nullptr};
  theta::detail::SyncWaiterNode* waiter{nullptr};
  std::array<Event, 5> events{};
  size_t count{0};

  void enqueue_task(theta::TaskNode* node) noexcept { pending = node; }

  void record(Event event) noexcept {
    ASSERT_LT(count, events.size());
    events.at(count++) = event;
  }

  static void register_waiter(void* context,
                              theta::detail::SyncWaiterNode* node,
                              bool enter) noexcept {
    auto& pool = *static_cast<WaitHookPool*>(context);
    EXPECT_NE(node->cv, nullptr);
    ASSERT_NE(node->mutex, nullptr);
    const bool unlocked = node->mutex->try_lock();
    EXPECT_TRUE(unlocked);
    if (unlocked) node->mutex->unlock();
    if (enter) {
      EXPECT_EQ(node->next, nullptr);
      EXPECT_EQ(pool.waiter, nullptr);
      pool.waiter = node;
      pool.record(Event::kRegister);
    } else {
      EXPECT_EQ(pool.waiter, node);
      pool.waiter = nullptr;
      pool.record(Event::kUnregister);
    }
  }

  static void enter(void* context) noexcept {
    auto& pool = *static_cast<WaitHookPool*>(context);
    EXPECT_NE(pool.waiter, nullptr);
    pool.record(Event::kEnter);
  }

  static bool drive(void* context) noexcept {
    auto& pool = *static_cast<WaitHookPool*>(context);
    pool.record(Event::kDrive);
    auto* node = std::exchange(pool.pending, nullptr);
    node->execute(node, theta::TaskRunMode::kExecute);
    return true;
  }

  static void exit(void* context) noexcept {
    auto& pool = *static_cast<WaitHookPool*>(context);
    EXPECT_NE(pool.waiter, nullptr);
    pool.record(Event::kExit);
  }
};

TEST(FixedThreadPool, SyncWaitRegistersTheWaiterAroundWorkerHooks) {
  WaitHookPool pool;
  const theta::detail::WorkerContextGuard context({
      .pool = &pool,
      .hook_ctx = &pool,
      .on_sync_wait_enter = &WaitHookPool::enter,
      .on_sync_wait_exit = &WaitHookPool::exit,
      .emergency_drive_step = &WaitHookPool::drive,
      .register_sync_waiter = &WaitHookPool::register_waiter,
  });
  const ex::PoolScheduler scheduler{&pool};

  EXPECT_TRUE(ex::sync_wait(ex::schedule(scheduler)));
  using Event = WaitHookPool::Event;
  const std::array expected{Event::kRegister, Event::kEnter, Event::kDrive,
                            Event::kExit, Event::kUnregister};
  EXPECT_EQ(pool.count, expected.size());
  EXPECT_EQ(pool.events, expected);
  EXPECT_EQ(pool.waiter, nullptr);
}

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

TEST(FixedThreadPool, WhenAllStartsEmptyImmovableChildOperations) {
  EXPECT_EQ(ex::sync_wait(ex::when_all(EmptySender{}, ex::just(42))),
            std::optional{42});
}

TEST(FixedThreadPool, AdaptorsAdvertiseAndDeliverTypedErrors) {
  Signal signal = Signal::kNone;
  InlinePool pool{&signal};
  const ex::PoolScheduler scheduler{&pool};

  for (const bool fail : {false, true}) {
    const ErrorCodeSender source{fail};
    expect_error_code_completion<false>(
        ex::then(source, [](int value) noexcept { return value; }), fail);
    expect_error_code_completion<true>(ex::continues_on(source, scheduler),
                                       fail);
    expect_error_code_completion<false>(
        ex::let_value(source,
                      [](int& value) noexcept { return ex::just(value); }),
        fail);
    expect_error_code_completion<false>(
        ex::let_value(ex::just(fail),
                      [](bool& child_fails) noexcept {
                        return ErrorCodeSender{child_fails};
                      }),
        fail);
    expect_error_code_completion<true>(
        ex::bulk(source, 1, [](size_t, int&) noexcept {}), fail);
    expect_error_code_completion<true>(ex::when_all(ex::just(), source), fail);
  }
}

TEST(FixedThreadPool, AdaptorsHandleEachAdvertisedValuePack) {
  const auto sum = [](auto... values) noexcept { return (values + ...); };
  const auto make_child = [](auto&... values) noexcept {
    return ex::just((values + ...));
  };
  const auto visit = [](size_t, auto&...) noexcept {};
  using Expected = ex::CompletionSignatures<ex::set_value_t(int)>;

  Signal signal = Signal::kNone;
  InlinePool pool{&signal};
  const ex::PoolScheduler scheduler{&pool};

  for (const bool pair : {false, true}) {
    const MultipleValuesSender source{pair};
    auto then = ex::then(source, sum);
    auto let = ex::let_value(source, make_child);
    static_assert(
        std::is_same_v<decltype(then)::completion_signatures, Expected>);
    static_assert(
        std::is_same_v<decltype(let)::completion_signatures, Expected>);
    EXPECT_EQ(ex::sync_wait(std::move(then)), std::optional{42});
    EXPECT_EQ(ex::sync_wait(std::move(let)), std::optional{42});
    EXPECT_EQ(
        ex::sync_wait(ex::continues_on(source, scheduler) | ex::then(sum)),
        std::optional{42});
    EXPECT_EQ(ex::sync_wait(ex::bulk(source, 1, visit) | ex::then(sum)),
              std::optional{42});
    EXPECT_EQ(ex::sync_wait(ex::when_all(source, ex::just(1)) | ex::then(sum)),
              std::optional{43});
  }
}

TEST(FixedThreadPool, BulkFollowsTheLetValueChildPool) {
  constexpr size_t kCount = 64;
  constexpr size_t kSecondTile = 4;
  theta::FixedThreadPool pool_a(1);
  theta::FixedThreadPool pool_b(4);
  std::array<std::atomic<unsigned>, kCount> visits{};
  std::array<std::thread::id, 2> workers{};
  std::array<std::promise<void>, 2> entered;
  std::array ready{entered[0].get_future(), entered[1].get_future()};

  auto work = ex::let_value(ex::schedule(pool_a.scheduler()),
                            [&]() noexcept {
                              pool_a.request_stop();
                              return ex::schedule(pool_b.scheduler());
                            }) |
              ex::bulk(kCount, [&](size_t index) {
                EXPECT_TRUE(pool_b.is_current_thread_in_pool());
                EXPECT_FALSE(pool_a.is_current_thread_in_pool());
                visits[index].fetch_add(1, std::memory_order_relaxed);
                if (index == 0 || index == kSecondTile) {
                  const size_t slot = index == 0 ? 0 : 1;
                  workers[slot] = std::this_thread::get_id();
                  entered[slot].set_value();
                  EXPECT_EQ(ready[1 - slot].wait_for(std::chrono::seconds(5)),
                            std::future_status::ready);
                }
              });

  ASSERT_TRUE(ex::sync_wait(std::move(work)).has_value());
  EXPECT_NE(workers[0], workers[1]);
  for (const auto& visit : visits) EXPECT_EQ(visit.load(), 1U);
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
  EXPECT_THROW(ex::sync_wait(ErrorCodeSender{true}), std::system_error);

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

TEST(FixedThreadPool, ConnectAndStartDoNotAllocate) {
  Signal signal = Signal::kNone;
  InlinePool pool{&signal};
  const ex::PoolScheduler scheduler{&pool};

  const auto before = alloc_probe::heap_allocation_count;
  auto op = ex::connect(ex::schedule(scheduler), SignalReceiver{&signal});
  ex::start(op);
  const auto after = alloc_probe::heap_allocation_count;

  EXPECT_EQ(after - before, 0U);
  EXPECT_EQ(signal, Signal::kValue);
}

#if THETA_OS_LINUX

int thread_nice(int32_t tid) {
  errno = 0;
  const int value = ::getpriority(PRIO_PROCESS, static_cast<id_t>(tid));
  EXPECT_EQ(errno, 0);
  return value;
}

// Installs a deterministic theta-mutex nice driver so tests never depend on
// RLIMIT_NICE or on seccomp permitting SYS_setpriority. Destroy it only after
// every thread that may reach the driver has been joined.
class ScopedMockNiceDriver {
 public:
  explicit ScopedMockNiceDriver(const theta::detail::ThreadCriticalSectionSlot*
                                    watched = nullptr) noexcept
      : watched_slot_(watched),
        ops_{&ScopedMockNiceDriver::min_raisable_nice,
             &ScopedMockNiceDriver::apply_nice, this} {
    theta::detail::mutex::set_nice_driver_for_test(&ops_);
  }

  ScopedMockNiceDriver(const ScopedMockNiceDriver&) = delete;
  ScopedMockNiceDriver& operator=(const ScopedMockNiceDriver&) = delete;

  ~ScopedMockNiceDriver() {
    theta::detail::mutex::set_nice_driver_for_test(nullptr);
  }

  // Demotions applied while the watched slot has depth != 0 are counted.
  void watch(const theta::detail::ThreadCriticalSectionSlot* slot) noexcept {
    watched_slot_.store(slot, std::memory_order_release);
  }

  std::atomic<unsigned> apply_count{0};
  std::atomic<int> last_nice{0};
  std::atomic<int32_t> last_tid{0};
  std::atomic<unsigned> mid_scope_demotions{0};

 private:
  static int8_t min_raisable_nice(void*) noexcept {
    return static_cast<int8_t>(-20);
  }

  static int apply_nice(void* ctx, int32_t tid, uint32_t,
                        int8_t target_nice) noexcept {
    auto& self = *static_cast<ScopedMockNiceDriver*>(ctx);
    const auto* slot = self.watched_slot_.load(std::memory_order_acquire);
    if (target_nice > 0 && slot != nullptr &&
        slot->depth.load(std::memory_order_acquire) != 0) {
      self.mid_scope_demotions.fetch_add(1);
    }
    self.last_tid.store(tid);
    self.last_nice.store(static_cast<int>(target_nice));
    self.apply_count.fetch_add(1);
    return 0;
  }

  std::atomic<const theta::detail::ThreadCriticalSectionSlot*> watched_slot_;
  theta::detail::mutex::NiceDriverOps ops_;
};

void wait_until_at_least(const std::atomic<uint32_t>& value, uint32_t target) {
  while (value.load(std::memory_order_acquire) < target) {
    std::this_thread::yield();
  }
}

TEST(NiceRequests, RejectsOutOfRangeArguments) {
  theta::detail::ThreadCriticalSectionSlot slot;
  const auto tid = theta::detail::current_tid();
  EXPECT_FALSE(theta::detail::request_worker_nice(slot, 0, 3));
  EXPECT_FALSE(theta::detail::request_worker_nice(slot, tid, -21));
  EXPECT_FALSE(theta::detail::request_worker_nice(slot, tid, 20));
  EXPECT_FALSE(theta::detail::set_worker_nice(0, 3));
  EXPECT_FALSE(theta::detail::set_worker_nice(tid, 20));
  EXPECT_EQ(slot.deferred_nice.load(), theta::detail::kNoDeferredNice);
}

TEST(NiceRequests, DemotionIsDeferredUntilOuterScopeExit) {
  ScopedMockNiceDriver driver;
  std::thread worker([&driver] {
    const uint64_t tok = theta::detail::register_worker_pi_thread();
    const int32_t tid = theta::detail::current_tid();
    theta::detail::ThreadCriticalSectionSlot slot;
    slot.bind_thread(tid, tok);
    const theta::detail::CriticalSectionRegistration registration(slot);
    driver.watch(&slot);
    {
      const theta::CriticalSectionScope outer;
      {
        const theta::CriticalSectionScope inner;
        EXPECT_EQ(slot.depth.load(), 2U);
      }
      EXPECT_EQ(slot.depth.load(), 1U);
      EXPECT_TRUE(theta::detail::request_worker_nice(slot, tid, 6, tok));
      EXPECT_EQ(slot.deferred_nice.load(), 6);
      EXPECT_EQ(driver.apply_count.load(), 0U);
    }
    EXPECT_EQ(slot.deferred_nice.load(), theta::detail::kNoDeferredNice);
    EXPECT_EQ(driver.apply_count.load(), 1U);
    EXPECT_EQ(driver.last_nice.load(), 6);
    EXPECT_EQ(driver.mid_scope_demotions.load(), 0U);
    driver.watch(nullptr);
  });
  worker.join();
}

TEST(NiceRequests, PromotionCancelsPendingDeferral) {
  ScopedMockNiceDriver driver;
  std::thread worker([&driver] {
    const uint64_t tok = theta::detail::register_worker_pi_thread();
    const int32_t tid = theta::detail::current_tid();
    theta::detail::ThreadCriticalSectionSlot slot;
    slot.bind_thread(tid, tok);
    const theta::detail::CriticalSectionRegistration registration(slot);
    driver.watch(&slot);
    {
      const theta::CriticalSectionScope scope;
      EXPECT_TRUE(theta::detail::request_worker_nice(slot, tid, 6, tok));
      EXPECT_EQ(slot.deferred_nice.load(), 6);
      EXPECT_EQ(driver.apply_count.load(), 0U);
      EXPECT_TRUE(theta::detail::request_worker_nice(slot, tid, 0, tok));
      EXPECT_EQ(slot.deferred_nice.load(), theta::detail::kNoDeferredNice);
    }
    EXPECT_EQ(slot.deferred_nice.load(), theta::detail::kNoDeferredNice);
    EXPECT_LE(driver.last_nice.load(), 0);
    EXPECT_EQ(driver.mid_scope_demotions.load(), 0U);
    driver.watch(nullptr);
  });
  worker.join();
}

TEST(NiceRequests, FallsBackFromTokenToTidToSetpriority) {
  ScopedMockNiceDriver driver;
  std::latch ready(1);
  std::latch finish(1);
  std::atomic<int32_t> reg_tid{0};
  std::atomic<uint64_t> reg_tok{0};
  std::thread registered([&] {
    reg_tok.store(theta::detail::register_worker_pi_thread(),
                  std::memory_order_release);
    reg_tid.store(theta::detail::current_tid(), std::memory_order_release);
    ready.count_down();
    finish.wait();
  });
  ready.wait();

  const int32_t reg_tid_val = reg_tid.load(std::memory_order_acquire);
  const uint64_t reg_tok_val = reg_tok.load(std::memory_order_acquire);
  EXPECT_NE(reg_tok_val, 0ULL);

  // Valid token: routed through the registered table to the driver.
  EXPECT_TRUE(theta::detail::set_worker_nice(reg_tid_val, 6, reg_tok_val));
  EXPECT_EQ(driver.apply_count.load(), 1U);
  EXPECT_EQ(driver.last_nice.load(), 6);

  // Stale token: falls back to the tid-based set_thread_base_nice.
  const uint64_t stale_tok = (uint64_t{999999} << 16) | 1ULL;
  EXPECT_TRUE(theta::detail::set_worker_nice(reg_tid_val, 4, stale_tok));
  EXPECT_EQ(driver.apply_count.load(), 2U);
  EXPECT_EQ(driver.last_nice.load(), 4);

  // No token at all.
  EXPECT_TRUE(theta::detail::set_worker_nice(reg_tid_val, 0, 0ULL));
  EXPECT_EQ(driver.apply_count.load(), 3U);
  EXPECT_EQ(driver.last_nice.load(), 0);

  std::latch unreg_ready(1);
  std::latch unreg_finish(1);
  std::atomic<int32_t> unreg_tid{0};
  std::thread unregistered([&] {
    unreg_tid.store(theta::detail::current_tid(), std::memory_order_release);
    unreg_ready.count_down();
    unreg_finish.wait();
  });
  unreg_ready.wait();

  // An unregistered thread bypasses theta-mutex's table and reaches the raw
  // ::setpriority fallback, whose result depends on the sandbox's seccomp
  // policy. Mirror it and require the same outcome without touching the
  // driver.
  const int32_t unreg_tid_val = unreg_tid.load(std::memory_order_acquire);
  const int unreg_nice = thread_nice(unreg_tid_val);
  const bool raw_setprio_ok =
      (::setpriority(PRIO_PROCESS, static_cast<id_t>(unreg_tid_val),
                     unreg_nice) == 0);
  const unsigned applies_before = driver.apply_count.load();
  EXPECT_EQ(theta::detail::set_worker_nice(unreg_tid_val, unreg_nice, 0ULL),
            raw_setprio_ok);
  EXPECT_EQ(driver.apply_count.load(), applies_before);

  unreg_finish.count_down();
  finish.count_down();
  unregistered.join();
  registered.join();
}

TEST(NiceRequests, RequesterRacingScopeExitNeverChangesNiceInsideScope) {
  // Each iteration the worker holds a scope while the requester issues
  // demotions (depth != 0 is guaranteed for those calls), then the requester
  // keeps issuing requests while the worker leaves the scope. The worker only
  // re-enters after the requester finishes the iteration, so any demotion the
  // driver sees with depth != 0 means a request leaked into a live scope.
  constexpr uint32_t kIterations = 2000;
  theta::detail::ThreadCriticalSectionSlot slot;
  ScopedMockNiceDriver driver(&slot);
  std::atomic<uint32_t> entered{0};
  std::atomic<uint32_t> released{0};
  std::atomic<uint32_t> finished{0};
  std::latch ready(1);
  int32_t worker_tid = 0;
  uint64_t worker_tok = 0;

  std::thread worker([&] {
    worker_tok = theta::detail::register_worker_pi_thread();
    worker_tid = theta::detail::current_tid();
    slot.bind_thread(worker_tid, worker_tok);
    const theta::detail::CriticalSectionRegistration registration(slot);
    ready.count_down();
    for (uint32_t i = 1; i <= kIterations; ++i) {
      {
        const theta::CriticalSectionScope scope;
        entered.store(i, std::memory_order_release);
        wait_until_at_least(released, i);
      }
      wait_until_at_least(finished, i);
    }
  });
  ready.wait();

  for (uint32_t i = 1; i <= kIterations; ++i) {
    wait_until_at_least(entered, i);
    // The worker is pinned inside its scope: demotions must be deferred.
    EXPECT_TRUE(
        theta::detail::request_worker_nice(slot, worker_tid, 6, worker_tok));
    theta::detail::request_worker_nice(slot, worker_tid, 0, worker_tok);
    theta::detail::request_worker_nice(slot, worker_tid, 6, worker_tok);
    released.store(i, std::memory_order_release);
    // Race the outermost scope exit and its deferred flush.
    theta::detail::request_worker_nice(slot, worker_tid, 0, worker_tok);
    theta::detail::request_worker_nice(slot, worker_tid, 6, worker_tok);
    theta::detail::request_worker_nice(slot, worker_tid, 0, worker_tok);
    finished.store(i, std::memory_order_release);
  }
  worker.join();

  EXPECT_EQ(driver.mid_scope_demotions.load(), 0U);
  EXPECT_GT(driver.apply_count.load(), 0U);
  EXPECT_EQ(slot.depth.load(), 0U);
}

TEST(FixedThreadPool, WorkersBindCriticalSectionSlotsAtStartup) {
  theta::FixedThreadPool pool(2);
  std::latch both_running(2);
  std::latch done(2);
  for (int i = 0; i < 2; ++i) {
    pool.post([&] {
      both_running.arrive_and_wait();
      done.count_down();
    });
  }
  done.wait();

  const auto& first = pool.worker_critical_slot(0);
  const auto& second = pool.worker_critical_slot(1);
  EXPECT_GT(first.bound_tid.load(), 0);
  EXPECT_GT(second.bound_tid.load(), 0);
  EXPECT_NE(first.bound_pi_token_raw.load(), 0ULL);
  EXPECT_NE(second.bound_pi_token_raw.load(), 0ULL);
  EXPECT_NE(first.bound_tid.load(), second.bound_tid.load());
}

TEST(CurrentTid, RefreshesAfterFork) {
  const int32_t parent_tid = theta::detail::current_tid();
  ASSERT_GT(parent_tid, 0);
  ASSERT_EQ(parent_tid, static_cast<int32_t>(::syscall(SYS_gettid)));

  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    const int32_t tid = theta::detail::current_tid();
    const bool ok =
        tid == static_cast<int32_t>(::syscall(SYS_gettid)) && tid != parent_tid;
    ::_exit(ok ? 0 : 1);
  }

  int status = 0;
  ASSERT_EQ(::waitpid(child, &status, 0), child);
  EXPECT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

#endif  // THETA_OS_LINUX

class ScopedFixedPoolFaults {
 public:
  explicit ScopedFixedPoolFaults(
      theta::detail::FixedPoolFaultConfig config) noexcept
      : previous_(theta::detail::fixed_pool_faults_for_test()) {
    theta::detail::set_fixed_pool_faults_for_test(config);
  }

  ScopedFixedPoolFaults(const ScopedFixedPoolFaults&) = delete;
  ScopedFixedPoolFaults& operator=(const ScopedFixedPoolFaults&) = delete;

  ~ScopedFixedPoolFaults() {
    theta::detail::set_fixed_pool_faults_for_test(previous_);
  }

 private:
  theta::detail::FixedPoolFaultConfig previous_;
};

TEST(FixedThreadPoolTest, QueuePushOomFallsBackWithoutDroppingTasks) {
  const ScopedFixedPoolFaults faults({.fail_queue_push = true});
  theta::FixedThreadPool pool(4);

  constexpr size_t kPostedTasks = 200;
  std::atomic<size_t> count{0};
  for (size_t i = 0; i < kPostedTasks; ++i) {
    pool.post([&] { count.fetch_add(1, std::memory_order_relaxed); });
  }

  auto pipeline = ex::starts_on(pool.scheduler(), ex::just(21)) |
                  ex::continues_on(pool.scheduler()) |
                  ex::then([](int value) { return value * 2; });
  EXPECT_EQ(ex::sync_wait(std::move(pipeline)), std::optional{42});

  pool.join();
  EXPECT_EQ(count.load(), kPostedTasks);
}

TEST(FixedThreadPoolTest, WorkerCallbackJoinAndSelfDestruction) {
  auto pool = std::make_shared<theta::FixedThreadPool>(3);
  constexpr size_t kSiblingTasks = 16;
  std::atomic<size_t> siblings_done{0};
  std::latch trigger_ready(1);
  std::latch owner_released(1);
  std::latch callback_finished(1);
  std::atomic<bool> finished_after_reset{false};
  std::atomic<size_t> retire_allocs{std::numeric_limits<size_t>::max()};

  for (size_t i = 0; i < kSiblingTasks; ++i) {
    pool->post([&] { siblings_done.fetch_add(1, std::memory_order_relaxed); });
  }

  pool->post([pool, &trigger_ready, &owner_released, &callback_finished,
              &finished_after_reset, &retire_allocs]() mutable {
    trigger_ready.count_down();
    owner_released.wait();
    const auto allocs_before = alloc_probe::heap_allocation_count;
    pool->join();
    pool.reset();
    const auto allocs_after = alloc_probe::heap_allocation_count;
    retire_allocs.store(allocs_after - allocs_before,
                        std::memory_order_release);
    finished_after_reset.store(true, std::memory_order_release);
    callback_finished.count_down();
  });

  trigger_ready.wait();
  pool.reset();
  owner_released.count_down();
  callback_finished.wait();
  theta::detail::reap_retired_worker_threads();

  EXPECT_TRUE(finished_after_reset.load(std::memory_order_acquire));
  EXPECT_EQ(retire_allocs.load(std::memory_order_acquire), 0U);
  EXPECT_EQ(siblings_done.load(std::memory_order_relaxed), kSiblingTasks);
}

TEST(FixedThreadPoolTest,
     ConcurrentExternalJoinCallersBothWaitUntilWorkersExit) {
  theta::FixedThreadPool pool(2);
  std::latch started(1);
  std::latch release_worker(1);
  std::latch join_callers_entered(2);
  std::atomic<bool> task_finished{false};

  pool.post([&] {
    started.count_down();
    release_worker.wait();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    task_finished.store(true, std::memory_order_release);
  });

  started.wait();

  std::array<std::atomic<bool>, 2> saw_finished{};
  std::array<std::thread, 2> joiners;
  for (size_t i = 0; i < joiners.size(); ++i) {
    joiners[i] = std::thread([&, i] {
      join_callers_entered.count_down();
      pool.join();
      saw_finished[i].store(task_finished.load(std::memory_order_acquire),
                            std::memory_order_release);
    });
  }

  join_callers_entered.wait();
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  release_worker.count_down();

  for (auto& joiner : joiners) joiner.join();

  EXPECT_TRUE(task_finished.load(std::memory_order_acquire));
  EXPECT_TRUE(saw_finished[0].load(std::memory_order_acquire));
  EXPECT_TRUE(saw_finished[1].load(std::memory_order_acquire));
}

TEST(FixedThreadPoolTest,
     OverflowHelpersIsolateExternalTasksAcrossNestedWaits) {
  theta::FixedThreadPool pool(1);
  std::latch t1_started(1);
  std::latch e2_posted(1);
  std::atomic<bool> t1_completed{false};
  std::atomic<bool> e2_ran_during_t1{false};
  std::atomic<bool> e2_ran{false};
  std::atomic<int> nested_sum{0};

  pool.post([&] {
    const auto& ctx = theta::detail::current_worker_context();
    EXPECT_EQ(ctx.pool_concurrency, 1U);
    EXPECT_NE(ctx.enqueue_on_pool, nullptr);
    t1_started.count_down();
    e2_posted.wait();
    const auto outer = ex::sync_wait(ex::starts_on(
        pool.scheduler(), ex::just() | ex::then([&] {
                            const auto first = ex::sync_wait(
                                ex::starts_on(pool.scheduler(), ex::just(17)));
                            const auto second = ex::sync_wait(
                                ex::starts_on(pool.scheduler(), ex::just(25)));
                            return first.value_or(-100) + second.value_or(-100);
                          })));
    nested_sum.store(outer.value_or(-1), std::memory_order_release);
    t1_completed.store(true, std::memory_order_release);
  });

  t1_started.wait();
  pool.post([&] {
    if (!t1_completed.load(std::memory_order_acquire)) {
      e2_ran_during_t1.store(true, std::memory_order_release);
    }
    e2_ran.store(true, std::memory_order_release);
  });
  e2_posted.count_down();

  pool.join();
  EXPECT_EQ(nested_sum.load(std::memory_order_acquire), 42);
  EXPECT_FALSE(e2_ran_during_t1.load(std::memory_order_acquire));
  EXPECT_TRUE(e2_ran.load(std::memory_order_acquire));
}

TEST(FixedThreadPoolTest, OverflowSpawnFailureRecoversViaEmergencyDriveStep) {
  const std::array<theta::detail::FixedPoolFaultConfig, 2> configs{
      theta::detail::FixedPoolFaultConfig{.fail_overflow_alloc = true},
      theta::detail::FixedPoolFaultConfig{.fail_overflow_thread = true},
  };
  for (const auto config : configs) {
    const ScopedFixedPoolFaults faults(config);
    theta::FixedThreadPool pool(1);
    std::atomic<int> result{0};
    pool.post([&] {
      const auto outer = ex::sync_wait(ex::starts_on(
          pool.scheduler(), ex::just() | ex::then([&] {
                              const auto inner = ex::sync_wait(ex::starts_on(
                                  pool.scheduler(),
                                  ex::then(ex::just(), [] { return 99; })));
                              return inner.value_or(-1);
                            })));
      result.store(outer.value_or(-1), std::memory_order_release);
    });
    pool.join();
    EXPECT_EQ(result.load(std::memory_order_acquire), 99);
  }
}

}  // namespace
