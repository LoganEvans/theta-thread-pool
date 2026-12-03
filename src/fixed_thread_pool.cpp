// FILENAME: src/fixed_thread_pool.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <algorithm>
#include <cerrno>
#include <concepts>
#include <cstdint>
#include <theta/arch.hpp>
#include <type_traits>

#if THETA_OS_LINUX
#include <linux/capability.h>
#include <linux/membarrier.h>
#include <pthread.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#if __has_include(<theta/pi_mutex.hpp>)
#include <theta/pi_mutex.hpp>
#endif

namespace theta::detail {

struct MissingPiFunction {};

}  // namespace theta::detail

// Qualified lookup prefers declarations supplied by theta-mutex. The
// directives give older headers a well-formed result for the same queries.
namespace theta::this_thread {

namespace pool_pi_defaults {

inline detail::MissingPiFunction critical_section_depth() noexcept {
  return {};
}

inline detail::MissingPiFunction enter_critical_section() noexcept {
  return {};
}

inline detail::MissingPiFunction leave_critical_section() noexcept {
  return {};
}

}  // namespace pool_pi_defaults

using namespace pool_pi_defaults;

}  // namespace theta::this_thread

namespace theta {

namespace pool_pi_defaults {

inline detail::MissingPiFunction set_thread_base_nice(int32_t,
                                                      int8_t) noexcept {
  return {};
}

}  // namespace pool_pi_defaults

using namespace pool_pi_defaults;

namespace detail {

namespace {

struct MutexPiApi {
  static auto depth() noexcept {
    return theta::this_thread::critical_section_depth();
  }

  static auto enter() noexcept {
    return theta::this_thread::enter_critical_section();
  }

  static auto leave() noexcept {
    return theta::this_thread::leave_critical_section();
  }

  static auto set_nice(int32_t tid, int8_t nice_val) noexcept {
    return theta::set_thread_base_nice(tid, nice_val);
  }
};

template <typename Api>
concept HasCriticalSections = requires {
  { Api::depth() } -> std::convertible_to<uint32_t>;
  Api::enter();
  Api::leave();
  requires(!std::same_as<decltype(Api::enter()), MissingPiFunction>);
  requires(!std::same_as<decltype(Api::leave()), MissingPiFunction>);
};

template <typename Api>
uint32_t mutex_depth() noexcept {
  if constexpr (HasCriticalSections<Api>) {
    return static_cast<uint32_t>(Api::depth());
  }
  return 0;
}

template <typename Api>
void mutex_enter() noexcept {
  if constexpr (HasCriticalSections<Api>) Api::enter();
}

template <typename Api>
void mutex_leave() noexcept {
  if constexpr (HasCriticalSections<Api>) Api::leave();
}

#if THETA_OS_LINUX
template <typename Api>
concept HasBaseNice = requires(int32_t tid, int8_t nice_val) {
  Api::set_nice(tid, nice_val);
  requires(
      !std::same_as<decltype(Api::set_nice(tid, nice_val)), MissingPiFunction>);
};

template <typename Api>
bool change_worker_nice(int32_t tid, int nice_val) noexcept {
  if constexpr (HasBaseNice<Api>) {
    using Result = decltype(Api::set_nice(tid, static_cast<int8_t>(nice_val)));
    if constexpr (std::is_void_v<Result>) {
      Api::set_nice(tid, static_cast<int8_t>(nice_val));
      return true;
    } else if constexpr (std::is_same_v<Result, bool>) {
      return Api::set_nice(tid, static_cast<int8_t>(nice_val));
    } else {
      return Api::set_nice(tid, static_cast<int8_t>(nice_val)) == 0;
    }
  } else {
    return ::setpriority(PRIO_PROCESS, static_cast<id_t>(tid), nice_val) == 0;
  }
}

bool has_sys_nice() noexcept {
#if defined(SYS_capget)
  __user_cap_header_struct header{_LINUX_CAPABILITY_VERSION_3, 0};
  __user_cap_data_struct data[_LINUX_CAPABILITY_U32S_3]{};
  if (::syscall(SYS_capget, &header, data) != 0) return false;
  const unsigned capability = CAP_SYS_NICE;
  return (data[capability / 32].effective &
          (uint32_t{1} << (capability % 32))) != 0;
#else
  return false;
#endif
}

#if defined(SYS_membarrier)
void register_private_membarrier() noexcept {
  ::syscall(SYS_membarrier, MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED, 0, 0);
}
#endif
#endif

}  // namespace

int32_t current_tid() noexcept {
#if THETA_OS_LINUX && defined(SYS_gettid)
  thread_local const auto tid = static_cast<int32_t>(::syscall(SYS_gettid));
  return tid;
#else
  return 0;
#endif
}

void register_expedited_membarrier() noexcept {
#if THETA_OS_LINUX && defined(SYS_membarrier)
  static std::once_flag registration;
  std::call_once(registration, [] {
    register_private_membarrier();
    ::pthread_atfork(nullptr, nullptr, &register_private_membarrier);
  });
#endif
}

void issue_expedited_membarrier() noexcept {
#if THETA_OS_LINUX && defined(SYS_membarrier)
  register_expedited_membarrier();
  if (::syscall(SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0, 0) == 0) {
    return;
  }
#endif
  std::atomic_thread_fence(std::memory_order_seq_cst);
}

bool can_reversibly_set_nice(int unfavored_nice) noexcept {
#if THETA_OS_LINUX
  if (unfavored_nice < -20 || unfavored_nice > 19) return false;
  errno = 0;
  const int original_nice = ::getpriority(PRIO_PROCESS, 0);
  if (errno != 0) return false;

  if (unfavored_nice == original_nice || has_sys_nice()) return true;
  const int favored_nice = std::min(original_nice, unfavored_nice);
  rlimit limit{};
  return ::getrlimit(RLIMIT_NICE, &limit) == 0 &&
         limit.rlim_cur >= static_cast<rlim_t>(20 - favored_nice);
#else
  static_cast<void>(unfavored_nice);
  return false;
#endif
}

bool set_worker_nice(int32_t tid, int nice_val) noexcept {
#if THETA_OS_LINUX
  if (tid <= 0 || nice_val < -20 || nice_val > 19) return false;
  return change_worker_nice<MutexPiApi>(tid, nice_val);
#else
  static_cast<void>(tid);
  static_cast<void>(nice_val);
  return false;
#endif
}

uint32_t current_critical_section_depth() noexcept {
  return std::max(
      current_critical_section_slot().depth.load(std::memory_order_relaxed),
      mutex_depth<MutexPiApi>());
}

void enter_mutex_critical_section() noexcept { mutex_enter<MutexPiApi>(); }

void leave_mutex_critical_section() noexcept { mutex_leave<MutexPiApi>(); }

}  // namespace detail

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
  const detail::CriticalSectionRegistration registration(
      overflow ? overflow_slot : critical_slots_[index]);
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
