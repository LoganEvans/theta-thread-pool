// FILENAME: include/theta/thread_pool/fixed_thread_pool.hpp
#pragma once

#include <atomic>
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

class FixedThreadPool {
 public:
  explicit FixedThreadPool(
      size_t num_threads = std::thread::hardware_concurrency());
  FixedThreadPool(const FixedThreadPool&) = delete;
  FixedThreadPool& operator=(const FixedThreadPool&) = delete;
  FixedThreadPool(FixedThreadPool&&) = delete;
  FixedThreadPool& operator=(FixedThreadPool&&) = delete;
  ~FixedThreadPool();

  size_t num_threads() const noexcept { return num_threads_; }
  const detail::ThreadCriticalSectionSlot& worker_critical_slot(
      size_t index) const noexcept {
    return critical_slots_[index];
  }
  ex::PoolScheduler<FixedThreadPool> scheduler() noexcept {
    return ex::PoolScheduler<FixedThreadPool>{this};
  }

  template <typename Fn>
  void post(Fn&& fn) {
    enqueue_task(detail::make_detached_task(std::forward<Fn>(fn)));
  }

  void enqueue_task(TaskNode* node) noexcept;
  void request_stop() noexcept;
  void join() noexcept;

 private:
  struct WaitHook {
    FixedThreadPool* pool;
    bool overflow;
  };

  static constexpr size_t kDraining =
      size_t{1} << (std::numeric_limits<size_t>::digits - 1);
  static constexpr size_t kStopping = kDraining >> 1;
  static constexpr size_t kWorkMask = kStopping - 1;

  static void sync_wait_enter(void* context) noexcept;
  static void sync_wait_exit(void* context) noexcept;

  bool admit(bool internal) noexcept;
  bool drained() const noexcept;
  void finish_task() noexcept;
  void notify_work() noexcept;
  void spawn_overflow_if_needed();
  bool can_take_work(bool overflow) const noexcept;
  TaskNode* try_take_task() noexcept;
  TaskNode* wait_for_task(bool overflow) noexcept;
  void run_worker(size_t index, bool overflow) noexcept;

  const size_t num_threads_;
  std::unique_ptr<detail::ThreadCriticalSectionSlot[]> critical_slots_;
  UMPMCQueue<TaskNode*> external_queue_;
  UMPMCQueue<TaskNode*> continuation_queue_;
  // The count covers work from admission through the end of its callback.
  std::atomic<size_t> work_state_{0};
  std::atomic<size_t> pending_tasks_{0};
  std::atomic<size_t> parked_workers_{0};
  std::atomic<size_t> blocked_in_sync_wait_{0};
  std::atomic<size_t> blocked_primary_{0};
  theta::Mutex wake_mutex_;
  theta::ConditionVariable wake_cv_;
  std::mutex join_mutex_;
  std::vector<std::thread> workers_;
  std::vector<std::thread> overflow_workers_;
};

}  // namespace theta
