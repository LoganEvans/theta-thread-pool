// FILENAME: src/fixed_thread_pool.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <mutex>
#include <theta/arch.hpp>
#include <theta/pi_mutex.hpp>
#include <thread>
#include <type_traits>

#if THETA_OS_LINUX
#include <linux/membarrier.h>
#include <pthread.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace theta::detail {

namespace {

// Once true, never reset: scope entry mode and issue_expedited_membarrier()
// must always agree.
std::atomic<bool> g_membarrier_active{false};
std::atomic<uint64_t> g_fork_epoch{1};

#if THETA_OS_LINUX
bool register_private_membarrier() noexcept {
#if defined(SYS_membarrier)
  return ::syscall(SYS_membarrier, MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED, 0,
                   0) == 0;
#else
  return false;
#endif
}

void fork_child_handler() noexcept {
  g_fork_epoch.fetch_add(1, std::memory_order_acq_rel);
  register_private_membarrier();
}

void install_fork_handler() noexcept {
  static std::once_flag installed;
  std::call_once(installed, [] {
    ::pthread_atfork(nullptr, nullptr, &fork_child_handler);
  });
}
#endif

struct TidCache {
  int32_t tid;
  uint64_t epoch;
};

}  // namespace

int32_t current_tid() noexcept {
#if THETA_OS_LINUX && defined(SYS_gettid)
  thread_local TidCache cache{0, 0};
  const auto epoch = g_fork_epoch.load(std::memory_order_relaxed);
  if (cache.tid <= 0 || cache.epoch != epoch) {
    install_fork_handler();
    cache.epoch = g_fork_epoch.load(std::memory_order_relaxed);
    cache.tid = static_cast<int32_t>(::syscall(SYS_gettid));
  }
  return cache.tid;
#else
  return 0;
#endif
}

void register_expedited_membarrier() noexcept {
#if THETA_OS_LINUX && defined(SYS_membarrier)
  install_fork_handler();
  static std::once_flag registration;
  std::call_once(registration, [] {
    if (register_private_membarrier() &&
        ::syscall(SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0) ==
            0) {
      g_membarrier_active.store(true, std::memory_order_release);
    }
  });
#endif
}

bool membarrier_expedited_active() noexcept {
  register_expedited_membarrier();
  return g_membarrier_active.load(std::memory_order_acquire);
}

void issue_expedited_membarrier() noexcept {
#if THETA_OS_LINUX && defined(SYS_membarrier)
  if (membarrier_expedited_active()) {
    if (::syscall(SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0) ==
        0) {
      return;
    }
    // A forked child may not have re-registered yet; retry once.
    register_private_membarrier();
    if (::syscall(SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0) ==
        0) {
      return;
    }
  }
#endif
  std::atomic_thread_fence(std::memory_order_seq_cst);
}

uint64_t register_worker_pi_thread() noexcept {
  return theta::this_thread::pi_token().raw;
}

bool can_reversibly_set_nice(int unfavored_nice) noexcept {
#if THETA_OS_LINUX
  if (unfavored_nice < -20 || unfavored_nice > 19) return false;
  errno = 0;
  const int original_nice = ::getpriority(PRIO_PROCESS, 0);
  if (errno != 0) return false;
  if (unfavored_nice == original_nice) return true;

  const int favored_nice = std::min(original_nice, unfavored_nice);
  const int floor_nice = static_cast<int>(theta::min_raisable_nice());
  return floor_nice <= favored_nice;
#else
  static_cast<void>(unfavored_nice);
  return false;
#endif
}

bool set_worker_nice(int32_t tid, int nice_val,
                     uint64_t pi_token_raw) noexcept {
#if THETA_OS_LINUX
  if (tid <= 0 || nice_val < -20 || nice_val > 19) return false;
  if (nice_val > 0 && !can_reversibly_set_nice(nice_val)) return false;

  const auto nice = static_cast<int8_t>(nice_val);
  if (pi_token_raw != 0ULL &&
      theta::set_thread_base_nice(theta::PiThreadToken{.raw = pi_token_raw},
                                  nice)) {
    return true;
  }
  if (theta::set_thread_base_nice(tid, nice)) return true;
  // Unregistered thread fallback.
  return ::setpriority(PRIO_PROCESS, static_cast<id_t>(tid), nice_val) == 0;
#else
  static_cast<void>(tid);
  static_cast<void>(nice_val);
  static_cast<void>(pi_token_raw);
  return false;
#endif
}

void flush_deferred_slot_nice(ThreadCriticalSectionSlot& slot) noexcept {
  for (;;) {
    const int32_t pending =
        slot.deferred_nice.exchange(kNoDeferredNice, std::memory_order_acq_rel);
    if (pending == kNoDeferredNice) return;

    if (slot.depth.load(std::memory_order_acquire) == 0) {
      const auto token =
          slot.bound_pi_token_raw.load(std::memory_order_acquire);
      auto tid = slot.bound_tid.load(std::memory_order_relaxed);
      if (tid == 0) tid = current_tid();
      set_worker_nice(tid, pending, token);
      return;
    }

    // The worker re-entered a scope; hand the request back to its exit path
    // unless a newer request already replaced it.
    int32_t expected = kNoDeferredNice;
    if (!slot.deferred_nice.compare_exchange_strong(
            expected, pending, std::memory_order_acq_rel)) {
      return;
    }
    if (slot.depth.load(std::memory_order_seq_cst) != 0) return;
  }
}

bool request_worker_nice(ThreadCriticalSectionSlot& slot, int32_t tid,
                         int nice_val, uint64_t pi_token_raw) noexcept {
  if (tid <= 0 || nice_val < -20 || nice_val > 19) return false;

  if (nice_val <= 0) {
    slot.deferred_nice.store(kNoDeferredNice, std::memory_order_release);
    return set_worker_nice(tid, nice_val, pi_token_raw);
  }

  if (!can_reversibly_set_nice(nice_val)) return false;
  slot.deferred_nice.store(nice_val, std::memory_order_seq_cst);
  issue_expedited_membarrier();
  if (slot.depth.load(std::memory_order_acquire) == 0) {
    int32_t expected = nice_val;
    if (slot.deferred_nice.compare_exchange_strong(expected, kNoDeferredNice,
                                                   std::memory_order_acq_rel)) {
      return set_worker_nice(tid, nice_val, pi_token_raw);
    }
    return true;
  }
  // Inside a scope: the outermost ~CriticalSectionScope flushes it.
  return true;
}

uint32_t current_critical_section_depth() noexcept {
  return std::max(
      current_critical_section_slot().depth.load(std::memory_order_relaxed),
      static_cast<uint32_t>(theta::this_thread::critical_section_depth()));
}

void enter_mutex_critical_section() noexcept {
  theta::this_thread::enter_critical_section();
}

void leave_mutex_critical_section() noexcept {
  theta::this_thread::leave_critical_section();
}

}  // namespace theta::detail

namespace theta {

namespace {

template <typename Queue>
bool push_task(Queue& queue, TaskNode* node) {
  if constexpr (std::is_same_v<decltype(queue.push(node)), bool>) {
    return queue.push(node);
  } else {
    queue.push(node);
    return true;
  }
}

template <typename Queue>
TaskNode* pop_task(Queue& queue) noexcept {
  TaskNode* node = nullptr;
  if constexpr (requires { queue.try_pop(node); }) {
    return queue.try_pop(node) ? node : nullptr;
  } else if constexpr (requires { queue.try_pop(&node); }) {
    return queue.try_pop(&node) ? node : nullptr;
  } else {
    auto result = queue.try_pop();
    if constexpr (std::is_pointer_v<decltype(result)>) {
      return result;
    } else {
      return result ? *result : nullptr;
    }
  }
}

}  // namespace

FixedThreadPool::FixedThreadPool(size_t num_threads)
    : num_threads_(std::max<size_t>(1, num_threads)),
      critical_slots_(
          std::make_unique<detail::ThreadCriticalSectionSlot[]>(num_threads_)) {
  workers_.reserve(num_threads_);
  try {
    for (size_t i = 0; i < num_threads_; ++i) {
      workers_.emplace_back([this, i] { run_worker(i, false); });
    }
  } catch (...) {
    request_stop();
    join();
    throw;
  }
}

FixedThreadPool::~FixedThreadPool() { join(); }

bool FixedThreadPool::admit(bool internal) noexcept {
  auto state = work_state_.load(std::memory_order_relaxed);
  do {
    if ((state & kStopping) != 0 || ((state & kDraining) != 0 && !internal) ||
        (state & kWorkMask) == kWorkMask) {
      return false;
    }
  } while (!work_state_.compare_exchange_weak(state, state + 1));
  return true;
}

void FixedThreadPool::enqueue_task(TaskNode* node) noexcept {
  const bool internal = detail::is_in_pool(this);
  if (!admit(internal)) {
    node->execute(node, TaskRunMode::kShutdownStop);
    return;
  }

  bool published = false;
  try {
    auto& queue = internal ? continuation_queue_ : external_queue_;
    published = push_task(queue, node);
  } catch (...) {
    // Admission still owns the node when queue allocation fails.
    published = false;
  }
  if (!published) {
    node->execute(node, TaskRunMode::kShutdownStop);
    finish_task();
    return;
  }

  pending_tasks_.fetch_add(1);
  notify_work();
}

void FixedThreadPool::notify_work() noexcept {
  // Pair publication and this check with the waiter's parked increment
  // and subsequent work check. The mutex closes the window before wait().
  if (parked_workers_.load() == 0 && blocked_in_sync_wait_.load() == 0) return;
  const std::lock_guard lock(wake_mutex_);
  spawn_overflow_if_needed();
  if (overflow_workers_.empty() && (work_state_.load() & kDraining) == 0) {
    wake_cv_.notify_one();
  } else {
    wake_cv_.notify_all();
  }
}

bool FixedThreadPool::drained() const noexcept {
  const auto state = work_state_.load();
  return (state & kDraining) != 0 && (state & kWorkMask) == 0;
}

void FixedThreadPool::finish_task() noexcept {
  const auto state = work_state_.fetch_sub(1);
  if ((state & kDraining) != 0 && (state & kWorkMask) == 1) notify_work();
}

void FixedThreadPool::request_stop() noexcept {
  work_state_.fetch_or(kDraining | kStopping);
  notify_work();
}

void FixedThreadPool::join() noexcept {
  work_state_.fetch_or(kDraining);
  notify_work();
  if (detail::is_in_pool(this)) return;

  const std::lock_guard lock(join_mutex_);
  for (auto& worker : workers_) {
    if (worker.joinable()) worker.join();
  }
  // Primary workers exit only after the admitted work count reaches zero.
  // No worker can enter sync_wait and create a helper after that point.
  for (auto& worker : overflow_workers_) {
    if (worker.joinable()) worker.join();
  }
}

void FixedThreadPool::sync_wait_enter(void* context) noexcept {
  const auto& hook = *static_cast<const WaitHook*>(context);
  auto& pool = *hook.pool;
  const std::lock_guard lock(pool.wake_mutex_);
  pool.blocked_in_sync_wait_.fetch_add(1);
  if (!hook.overflow) pool.blocked_primary_.fetch_add(1);
  pool.spawn_overflow_if_needed();
  pool.wake_cv_.notify_all();
}

void FixedThreadPool::sync_wait_exit(void* context) noexcept {
  const auto& hook = *static_cast<const WaitHook*>(context);
  auto& pool = *hook.pool;
  const std::lock_guard lock(pool.wake_mutex_);
  if (!hook.overflow) pool.blocked_primary_.fetch_sub(1);
  pool.blocked_in_sync_wait_.fetch_sub(1);
}

void FixedThreadPool::spawn_overflow_if_needed() {
  const auto blocked = blocked_in_sync_wait_.load();
  const auto helpers = overflow_workers_.size();
  if (blocked >= num_threads_ && blocked - num_threads_ == helpers &&
      pending_tasks_.load() != 0) {
    const auto index = num_threads_ + helpers;
    overflow_workers_.emplace_back([this, index] { run_worker(index, true); });
  }
}

bool FixedThreadPool::can_take_work(bool overflow) const noexcept {
  return !overflow || blocked_primary_.load() == num_threads_;
}

TaskNode* FixedThreadPool::try_take_task() noexcept {
  auto pending = pending_tasks_.load();
  while (pending != 0) {
    if (pending_tasks_.compare_exchange_weak(pending, pending - 1)) {
      // Each credit represents a completed publication. A consumer may
      // encounter a producer still publishing an earlier queue entry.
      for (;;) {
        if (auto* node = pop_task(continuation_queue_)) return node;
        if (auto* node = pop_task(external_queue_)) return node;
        std::this_thread::yield();
      }
    }
  }
  return nullptr;
}

TaskNode* FixedThreadPool::wait_for_task(bool overflow) noexcept {
  std::unique_lock lock(wake_mutex_);
  parked_workers_.fetch_add(1);
  TaskNode* node = nullptr;
  while (!drained()) {
    if (can_take_work(overflow)) {
      node = try_take_task();
      if (node != nullptr) break;
    }
    detail::wait_with_lock(wake_cv_, lock);
  }
  parked_workers_.fetch_sub(1);
  return node;
}

void FixedThreadPool::run_worker(size_t index, bool overflow) noexcept {
  detail::ThreadCriticalSectionSlot overflow_slot;
  auto& slot = overflow ? overflow_slot : critical_slots_[index];
  const detail::CriticalSectionRegistration registration(slot);
  const uint64_t pi_tok = detail::register_worker_pi_thread();
  slot.bind_thread(detail::current_tid(), pi_tok);

  WaitHook hook{this, overflow};
  const auto worker_index = static_cast<uint32_t>(
      std::min<size_t>(index, std::numeric_limits<uint32_t>::max()));
  const detail::WorkerContextGuard context(
      {this, worker_index, &hook, &sync_wait_enter, &sync_wait_exit});

  for (;;) {
    auto* node = can_take_work(overflow) ? try_take_task() : nullptr;
    if (node == nullptr) node = wait_for_task(overflow);
    if (node == nullptr) return;

    const auto mode = (work_state_.load() & kStopping) != 0
                          ? TaskRunMode::kShutdownStop
                          : TaskRunMode::kExecute;
    node->execute(node, mode);
    finish_task();
  }
}

}  // namespace theta
