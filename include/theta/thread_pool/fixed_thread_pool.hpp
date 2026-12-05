// FILENAME: include/theta/thread_pool/fixed_thread_pool.hpp
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <limits>
#include <memory>
#include <mutex>
#include <theta/condition_variable.hpp>
#include <theta/mutex.hpp>
#include <theta/queue.hpp>
#include <thread>
#include <utility>
#include <vector>

#include "theta/thread_pool/detail/pi_support.hpp"
#include "theta/thread_pool/task_node.hpp"

namespace theta {

namespace detail {

enum class FixedPoolTestEvent {
  kSyncWaitEntered,
  kParkProbe,
  kHelperParking,
  kEligibleHelperParking,
  kWorkerIdleWithEmergency,
  kEmergencyDeferred,
};

struct FixedPoolFaultConfig {
  bool fail_queue_push{false};
  bool fail_overflow_alloc{false};
  bool fail_overflow_thread{false};
  void (*on_before_emergency_claim)() noexcept {nullptr};
  void (*on_event)(FixedPoolTestEvent) noexcept {nullptr};
};

void set_fixed_pool_faults_for_test(FixedPoolFaultConfig config) noexcept;
FixedPoolFaultConfig fixed_pool_faults_for_test() noexcept;

}  // namespace detail

class FixedThreadPool {
 public:
  explicit FixedThreadPool(
      size_t num_threads = std::thread::hardware_concurrency());
  FixedThreadPool(const FixedThreadPool&) = delete;
  FixedThreadPool& operator=(const FixedThreadPool&) = delete;
  FixedThreadPool(FixedThreadPool&&) = delete;
  FixedThreadPool& operator=(FixedThreadPool&&) = delete;
  ~FixedThreadPool();

  size_t num_threads() const noexcept { return state_->num_threads; }
  const detail::ThreadCriticalSectionSlot& worker_critical_slot(
      size_t index) const noexcept {
    return state_->critical_slots[index];
  }
  const void* pool_identity() const noexcept { return state_.get(); }
  bool is_current_thread_in_pool() const noexcept {
    return detail::is_in_pool(state_.get());
  }
  ex::PoolScheduler<FixedThreadPool> scheduler() noexcept {
    return ex::PoolScheduler<FixedThreadPool>{this};
  }

  template <typename Fn>
  void post(Fn&& fn) {
    state_->enqueue_external(detail::make_detached_task(std::forward<Fn>(fn)));
  }

  void enqueue_task(TaskNode* node) noexcept;
  void enqueue_continuation(TaskNode* node) noexcept {
    state_->enqueue_continuation(node);
  }
  void request_stop() noexcept;
  void join() noexcept;

 private:
  struct State : std::enable_shared_from_this<State> {
    struct WaitHook {
      State* state;
      size_t sync_wait_depth{0};
    };

    static constexpr size_t kDraining =
        size_t{1} << (std::numeric_limits<size_t>::digits - 1);
    static constexpr size_t kStopping = kDraining >> 1;
    static constexpr size_t kExited = kStopping >> 1;
    static constexpr size_t kWorkMask = kExited - 1;

    explicit State(size_t threads);

    static void sync_wait_enter(void* context) noexcept;
    static void sync_wait_exit(void* context) noexcept;
    static void register_sync_waiter(void* context,
                                     detail::SyncWaiterNode* waiter,
                                     bool enter) noexcept;
    static bool emergency_drive_step(void* context) noexcept;
    static void enqueue_on_pool(const void* pool, TaskNode* node) noexcept;

    bool admit(bool internal) noexcept;
    bool seal_if_drained() noexcept;
    void enqueue_external(TaskNode* node) noexcept;
    void enqueue_continuation(TaskNode* node) noexcept;
    void enqueue(TaskNode* node, bool continuation, bool internal) noexcept;
    void finish_task() noexcept;
    void notify_work() noexcept;
    void notify_work_locked() noexcept;
    void notify_workers_locked() noexcept;
    void wake_sync_waiters_locked() noexcept;
    void request_stop() noexcept;
    void join() noexcept;
    void retire_on_worker() noexcept;
    void spawn_overflow_if_needed_locked() noexcept;
    bool can_take_work(bool overflow) const noexcept;
    TaskNode* pop_fallback_locked(bool continuation) noexcept;
    TaskNode* try_pop_fallback(bool continuation,
                               bool wake_mutex_held) noexcept;
    TaskNode* pop_emergency_locked() noexcept;
    TaskNode* pop_non_emergency_continuation_locked() noexcept;
    TaskNode* try_take_queued_task(bool continuation,
                                   bool wake_mutex_held) noexcept;
    TaskNode* try_take_continuation(bool wake_mutex_held) noexcept;
    TaskNode* try_take_external(bool wake_mutex_held) noexcept;
    TaskNode* try_take_task(bool overflow, bool wake_mutex_held) noexcept;
    TaskNode* wait_for_task(bool overflow) noexcept;
    void run_worker(size_t index, bool overflow) noexcept;

    const size_t num_threads;
    std::unique_ptr<detail::ThreadCriticalSectionSlot[]> critical_slots;
    UMPMCQueue<TaskNode*> external_queue;
    UMPMCQueue<TaskNode*> continuation_queue;
    // The count covers work from admission through the end of its callback.
    std::atomic<size_t> work_state{0};
    std::atomic<size_t> pending_ext{0};
    std::atomic<size_t> pending_cont{0};
    std::atomic<size_t> parked_workers{0};
    std::atomic<size_t> busy_workers{0};
    std::atomic<size_t> busy_primary{0};
    std::atomic<size_t> blocked_in_sync_wait{0};
    std::atomic<size_t> overflow_count{0};
    std::atomic<size_t> ext_fallback_count{0};
    std::atomic<size_t> cont_fallback_count{0};
    std::atomic<size_t> emergency_count{0};
    theta::Mutex wake_mutex;
    theta::ConditionVariable wake_cv;
    TaskNode* ext_fallback_head{nullptr};
    TaskNode* ext_fallback_tail{nullptr};
    TaskNode* cont_fallback_head{nullptr};
    TaskNode* cont_fallback_tail{nullptr};
    TaskNode* emergency_head{nullptr};
    TaskNode* emergency_tail{nullptr};
    detail::SyncWaiterNode* sync_waiters_head{nullptr};
    bool retired_on_worker{false};
    std::mutex join_mutex;
    std::condition_variable join_cv;
    bool joining{false};
    bool joined{false};
    std::vector<std::thread> workers;
    std::vector<std::thread> overflow_workers;
    std::unique_ptr<detail::RetiredThreadBatch> primary_retire_batch;
    std::unique_ptr<detail::RetiredThreadBatch> overflow_retire_batch;
  };

  std::shared_ptr<State> state_;
};

namespace detail {

inline bool is_in_pool(const FixedThreadPool* pool) noexcept {
  return pool != nullptr && pool->is_current_thread_in_pool();
}

}  // namespace detail

}  // namespace theta
