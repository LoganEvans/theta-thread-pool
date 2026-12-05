// FILENAME: src/fixed_thread_pool.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <system_error>
#include <theta/arch.hpp>
#include <theta/pi_mutex.hpp>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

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
std::atomic<uint8_t> g_fixed_pool_fault_bits{0};
std::atomic<decltype(FixedPoolFaultConfig::on_before_emergency_claim)>
    g_before_emergency_claim{nullptr};
std::atomic<decltype(FixedPoolFaultConfig::on_event)> g_fixed_pool_event{
    nullptr};

void emit_fixed_pool_test_event(FixedPoolTestEvent event) noexcept {
  if (const auto hook = g_fixed_pool_event.load(std::memory_order_acquire)) {
    hook(event);
  }
}

constexpr uint8_t kFaultFailQueuePush = uint8_t{1} << 0;
constexpr uint8_t kFaultFailOverflowAlloc = uint8_t{1} << 1;
constexpr uint8_t kFaultFailOverflowThread = uint8_t{1} << 2;

class RetiredThreadReaper {
 public:
  ~RetiredThreadReaper() { reap(); }

  void retire(std::unique_ptr<RetiredThreadBatch> batch) noexcept {
    if (!batch || batch->threads.empty()) return;
    const std::lock_guard lock(mutex_);
    batch->next = head_;
    head_ = batch.release();
  }

  void reap() noexcept {
    const auto self = std::this_thread::get_id();
    for (;;) {
      std::thread next;
      RetiredThreadBatch* empty_head = nullptr;
      {
        const std::lock_guard lock(mutex_);
        RetiredThreadBatch** link = &head_;
        while (*link != nullptr) {
          RetiredThreadBatch* batch = *link;
          size_t i = 0;
          while (i < batch->threads.size()) {
            if (!batch->threads[i].joinable()) {
              if (i + 1 < batch->threads.size()) {
                batch->threads[i] = std::move(batch->threads.back());
              }
              batch->threads.pop_back();
              continue;
            }
            if (batch->threads[i].get_id() != self) {
              next = std::move(batch->threads[i]);
              if (i + 1 < batch->threads.size()) {
                batch->threads[i] = std::move(batch->threads.back());
              }
              batch->threads.pop_back();
              break;
            }
            ++i;
          }
          if (batch->threads.empty()) {
            *link = batch->next;
            batch->next = empty_head;
            empty_head = batch;
          } else {
            link = &batch->next;
          }
          if (next.joinable()) break;
        }
      }
      while (empty_head != nullptr) {
        RetiredThreadBatch* batch = empty_head;
        empty_head = batch->next;
        delete batch;
      }
      if (!next.joinable()) return;
      next.join();
    }
  }

 private:
  std::mutex mutex_;
  RetiredThreadBatch* head_{nullptr};
};

RetiredThreadReaper& retired_thread_reaper() noexcept {
  static RetiredThreadReaper reaper;
  return reaper;
}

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

void retire_worker_batch(std::unique_ptr<RetiredThreadBatch> batch) noexcept {
  retired_thread_reaper().retire(std::move(batch));
}

void reap_retired_worker_threads() noexcept { retired_thread_reaper().reap(); }

void set_fixed_pool_faults_for_test(FixedPoolFaultConfig config) noexcept {
  uint8_t bits = 0;
  if (config.fail_queue_push) bits |= kFaultFailQueuePush;
  if (config.fail_overflow_alloc) bits |= kFaultFailOverflowAlloc;
  if (config.fail_overflow_thread) bits |= kFaultFailOverflowThread;
  g_before_emergency_claim.store(config.on_before_emergency_claim,
                                 std::memory_order_release);
  g_fixed_pool_event.store(config.on_event, std::memory_order_release);
  g_fixed_pool_fault_bits.store(bits, std::memory_order_release);
}

FixedPoolFaultConfig fixed_pool_faults_for_test() noexcept {
  const uint8_t bits = g_fixed_pool_fault_bits.load(std::memory_order_acquire);
  return FixedPoolFaultConfig{
      .fail_queue_push = (bits & kFaultFailQueuePush) != 0,
      .fail_overflow_alloc = (bits & kFaultFailOverflowAlloc) != 0,
      .fail_overflow_thread = (bits & kFaultFailOverflowThread) != 0,
      .on_before_emergency_claim =
          g_before_emergency_claim.load(std::memory_order_acquire),
      .on_event = g_fixed_pool_event.load(std::memory_order_acquire),
  };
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

FixedThreadPool::State::State(size_t threads)
    : num_threads(threads),
      critical_slots(
          std::make_unique<detail::ThreadCriticalSectionSlot[]>(threads)),
      primary_retire_batch(std::make_unique<detail::RetiredThreadBatch>()),
      overflow_retire_batch(std::make_unique<detail::RetiredThreadBatch>()) {}

FixedThreadPool::FixedThreadPool(size_t num_threads) {
  detail::reap_retired_worker_threads();
  state_ = std::make_shared<State>(std::max<size_t>(1, num_threads));
  state_->workers.reserve(state_->num_threads);
  try {
    for (size_t i = 0; i < state_->num_threads; ++i) {
      state_->workers.emplace_back(
          [state = state_, i] { state->run_worker(i, false); });
    }
  } catch (...) {
    request_stop();
    join();
    throw;
  }
}

FixedThreadPool::~FixedThreadPool() {
  if (!state_) return;
  if (detail::is_in_pool(state_.get())) {
    state_->retire_on_worker();
    return;
  }
  join();
}

void FixedThreadPool::enqueue_task(TaskNode* node) noexcept {
  state_->enqueue_external(node);
}

void FixedThreadPool::request_stop() noexcept { state_->request_stop(); }

void FixedThreadPool::join() noexcept {
  const auto state = state_;
  state->join();
}

bool FixedThreadPool::State::admit(bool internal) noexcept {
  auto state = work_state.load(std::memory_order_relaxed);
  do {
    if ((state & (kStopping | kExited)) != 0 ||
        ((state & kDraining) != 0 && !internal) ||
        (state & kWorkMask) == kWorkMask) {
      return false;
    }
  } while (!work_state.compare_exchange_weak(state, state + 1));
  return true;
}

void FixedThreadPool::State::enqueue_external(TaskNode* node) noexcept {
  enqueue(node, false, detail::is_in_pool(this));
}

void FixedThreadPool::State::enqueue_continuation(TaskNode* node) noexcept {
  enqueue(node, true, true);
}

void FixedThreadPool::State::enqueue(TaskNode* node, bool continuation,
                                     bool internal) noexcept {
  if (!admit(internal)) {
    node->execute(node, TaskRunMode::kShutdownStop);
    return;
  }

  auto& pending = continuation ? pending_cont : pending_ext;
  bool published = false;
  if ((detail::g_fixed_pool_fault_bits.load(std::memory_order_acquire) &
       detail::kFaultFailQueuePush) == 0) {
    try {
      auto& queue = continuation ? continuation_queue : external_queue;
      published = push_task(queue, node);
    } catch (...) {
      // Queue allocation failed. Publish in the intrusive FIFO.
    }
  }
  if (!published) {
    const std::lock_guard lock(wake_mutex);
    auto*& head = continuation ? cont_fallback_head : ext_fallback_head;
    auto*& tail = continuation ? cont_fallback_tail : ext_fallback_tail;
    auto& count = continuation ? cont_fallback_count : ext_fallback_count;
    node->next = nullptr;
    if (tail == nullptr) {
      head = node;
    } else {
      tail->next = node;
    }
    tail = node;
    count.fetch_add(1, std::memory_order_release);
    pending.fetch_add(1, std::memory_order_seq_cst);
    notify_work_locked();
    return;
  }

  pending.fetch_add(1, std::memory_order_seq_cst);
  notify_work();
}

void FixedThreadPool::State::notify_work() noexcept {
  // Pair publication and this check with the waiter's parked increment
  // and subsequent work check. The mutex closes the window before wait().
  if (parked_workers.load(std::memory_order_seq_cst) == 0 &&
      blocked_in_sync_wait.load(std::memory_order_seq_cst) == 0) {
    return;
  }
  const std::lock_guard lock(wake_mutex);
  notify_work_locked();
}

void FixedThreadPool::State::notify_work_locked() noexcept {
  spawn_overflow_if_needed_locked();
  notify_workers_locked();
}

void FixedThreadPool::State::notify_workers_locked() noexcept {
  if (overflow_count.load(std::memory_order_relaxed) == 0 &&
      (work_state.load(std::memory_order_acquire) & kDraining) == 0) {
    wake_cv.notify_one();
  } else {
    wake_cv.notify_all();
  }
}

bool FixedThreadPool::State::seal_if_drained() noexcept {
  auto state = work_state.load();
  while ((state & kDraining) != 0 && (state & kWorkMask) == 0) {
    // Seal admission in the same atomic operation that observes zero work.
    if ((state & kExited) != 0 ||
        work_state.compare_exchange_weak(state, state | kExited)) {
      return true;
    }
  }
  return false;
}

void FixedThreadPool::State::finish_task() noexcept {
  const auto state = work_state.fetch_sub(1);
  if ((state & kDraining) != 0 && (state & kWorkMask) == 1) notify_work();
}

void FixedThreadPool::State::request_stop() noexcept {
  work_state.fetch_or(kDraining | kStopping);
  notify_work();
}

void FixedThreadPool::State::join() noexcept {
  work_state.fetch_or(kDraining);
  notify_work();
  if (detail::is_in_pool(this)) return;

  std::unique_lock lock(join_mutex);
  if (joined) return;
  if (joining) {
    join_cv.wait(lock, [this] { return joined; });
    return;
  }
  joining = true;
  std::vector<std::thread> primary = std::move(workers);
  lock.unlock();

  for (auto& worker : primary) {
    if (worker.joinable()) worker.join();
  }
  // Primary workers exit only after the admitted work count reaches zero.
  // No worker can enter sync_wait and create a helper after that point.
  std::vector<std::thread> overflow;
  {
    const std::lock_guard wake_lock(wake_mutex);
    overflow = std::move(overflow_workers);
  }
  for (auto& worker : overflow) {
    if (worker.joinable()) worker.join();
  }

  lock.lock();
  joined = true;
  join_cv.notify_all();
}

void FixedThreadPool::State::retire_on_worker() noexcept {
  work_state.fetch_or(kDraining);
  notify_work();

  std::unique_ptr<detail::RetiredThreadBatch> primary_batch;
  std::unique_ptr<detail::RetiredThreadBatch> overflow_batch;
  {
    const std::lock_guard join_lock(join_mutex);
    const std::lock_guard wake_lock(wake_mutex);
    retired_on_worker = true;
    if (primary_retire_batch) {
      primary_retire_batch->threads.swap(workers);
      primary_batch = std::move(primary_retire_batch);
    }
    if (overflow_retire_batch) {
      overflow_retire_batch->threads.swap(overflow_workers);
      overflow_batch = std::move(overflow_retire_batch);
    }
    joined = true;
    join_cv.notify_all();
  }
  detail::retire_worker_batch(std::move(primary_batch));
  detail::retire_worker_batch(std::move(overflow_batch));
}

void FixedThreadPool::State::sync_wait_enter(void* context) noexcept {
  auto& hook = *static_cast<WaitHook*>(context);
  auto& state = *hook.state;
  const std::lock_guard lock(state.wake_mutex);
  if (hook.sync_wait_depth++ == 0) {
    state.blocked_in_sync_wait.fetch_add(1, std::memory_order_seq_cst);
  }
  state.spawn_overflow_if_needed_locked();
  state.wake_cv.notify_all();
  detail::emit_fixed_pool_test_event(
      detail::FixedPoolTestEvent::kSyncWaitEntered);
}

void FixedThreadPool::State::sync_wait_exit(void* context) noexcept {
  auto& hook = *static_cast<WaitHook*>(context);
  auto& state = *hook.state;
  const std::lock_guard lock(state.wake_mutex);
  if (--hook.sync_wait_depth == 0) {
    state.blocked_in_sync_wait.fetch_sub(1, std::memory_order_acq_rel);
  }
}

void FixedThreadPool::State::register_sync_waiter(
    void* context, detail::SyncWaiterNode* waiter, bool enter) noexcept {
  auto& state = *static_cast<WaitHook*>(context)->state;
  const std::lock_guard lock(state.wake_mutex);
  if (enter) {
    waiter->next = state.sync_waiters_head;
    state.sync_waiters_head = waiter;
    return;
  }

  auto** link = &state.sync_waiters_head;
  while (*link != waiter) link = &(*link)->next;
  *link = waiter->next;
  waiter->next = nullptr;
}

void FixedThreadPool::State::wake_sync_waiters_locked() noexcept {
  for (auto* waiter = sync_waiters_head; waiter != nullptr;
       waiter = waiter->next) {
    {
      const std::lock_guard lock(*waiter->mutex);
    }
    waiter->cv->notify_all();
  }
}

bool FixedThreadPool::State::emergency_drive_step(void* context) noexcept {
  auto& state = *static_cast<const WaitHook*>(context)->state;
  if (state.emergency_count.load(std::memory_order_acquire) == 0) return false;
  if (const auto hook =
          detail::g_before_emergency_claim.load(std::memory_order_acquire)) {
    hook();
  }

  TaskNode* node = nullptr;
  {
    const std::lock_guard lock(state.wake_mutex);
    if (state.emergency_head == nullptr) return false;
    const size_t total = state.num_threads +
                         state.overflow_count.load(std::memory_order_relaxed);
    if (state.parked_workers.load(std::memory_order_seq_cst) != 0 ||
        state.busy_workers.load(std::memory_order_seq_cst) < total) {
      state.notify_workers_locked();
      detail::emit_fixed_pool_test_event(
          detail::FixedPoolTestEvent::kEmergencyDeferred);
      return false;
    }
    node = state.pop_emergency_locked();
  }

  const auto mode =
      (state.work_state.load(std::memory_order_acquire) & kStopping) != 0
          ? TaskRunMode::kShutdownStop
          : TaskRunMode::kExecute;
  node->execute(node, mode);
  state.finish_task();
  return true;
}

void FixedThreadPool::State::enqueue_on_pool(const void* pool,
                                             TaskNode* node) noexcept {
  static_cast<State*>(const_cast<void*>(pool))->enqueue_continuation(node);
}

void FixedThreadPool::State::spawn_overflow_if_needed_locked() noexcept {
  if (blocked_in_sync_wait.load(std::memory_order_acquire) == 0 ||
      parked_workers.load(std::memory_order_seq_cst) != 0) {
    return;
  }
  const size_t helpers = overflow_count.load(std::memory_order_relaxed);
  const size_t total = num_threads + helpers;
  if (busy_workers.load(std::memory_order_seq_cst) < total) return;
  if (pending_cont.load(std::memory_order_seq_cst) == 0) {
    if (emergency_head != nullptr) wake_sync_waiters_locked();
    return;
  }

  const auto index = total;
  try {
    const auto faults = detail::fixed_pool_faults_for_test();
    if (faults.fail_overflow_alloc) throw std::bad_alloc();
    if (faults.fail_overflow_thread) {
      throw std::system_error(
          std::make_error_code(std::errc::resource_unavailable_try_again));
    }
    if (retired_on_worker) {
      auto late_batch = std::make_unique<detail::RetiredThreadBatch>();
      late_batch->threads.reserve(1);
      late_batch->threads.emplace_back([state = shared_from_this(), index] {
        state->run_worker(index, true);
      });
      overflow_count.fetch_add(1, std::memory_order_release);
      detail::retire_worker_batch(std::move(late_batch));
    } else {
      overflow_workers.reserve(overflow_workers.size() + 1);
      overflow_workers.emplace_back([state = shared_from_this(), index] {
        state->run_worker(index, true);
      });
      overflow_count.fetch_add(1, std::memory_order_release);
    }
  } catch (...) {
    while (auto* node = pop_non_emergency_continuation_locked()) {
      node->next = nullptr;
      if (emergency_tail == nullptr) {
        emergency_head = node;
      } else {
        emergency_tail->next = node;
      }
      emergency_tail = node;
      emergency_count.fetch_add(1, std::memory_order_release);
    }
    wake_cv.notify_all();
    wake_sync_waiters_locked();
  }
}

bool FixedThreadPool::State::can_take_work(bool overflow) const noexcept {
  if (!overflow) return true;
  return blocked_in_sync_wait.load(std::memory_order_acquire) > 0 &&
         busy_primary.load(std::memory_order_acquire) >= num_threads;
}

TaskNode* FixedThreadPool::State::pop_fallback_locked(
    bool continuation) noexcept {
  TaskNode*& head = continuation ? cont_fallback_head : ext_fallback_head;
  TaskNode*& tail = continuation ? cont_fallback_tail : ext_fallback_tail;
  if (head == nullptr) return nullptr;
  TaskNode* const node = head;
  head = node->next;
  if (head == nullptr) tail = nullptr;
  node->next = nullptr;
  auto& count = continuation ? cont_fallback_count : ext_fallback_count;
  count.fetch_sub(1, std::memory_order_release);
  return node;
}

TaskNode* FixedThreadPool::State::try_pop_fallback(
    bool continuation, bool wake_mutex_held) noexcept {
  const auto& count = continuation ? cont_fallback_count : ext_fallback_count;
  if (count.load(std::memory_order_acquire) == 0) return nullptr;
  if (wake_mutex_held) return pop_fallback_locked(continuation);
  const std::lock_guard lock(wake_mutex);
  return pop_fallback_locked(continuation);
}

TaskNode* FixedThreadPool::State::pop_emergency_locked() noexcept {
  auto* node = emergency_head;
  if (node == nullptr) return nullptr;
  emergency_head = node->next;
  if (emergency_head == nullptr) emergency_tail = nullptr;
  node->next = nullptr;
  emergency_count.fetch_sub(1, std::memory_order_release);
  return node;
}

TaskNode* FixedThreadPool::State::try_take_queued_task(
    bool continuation, bool wake_mutex_held) noexcept {
  auto& count = continuation ? pending_cont : pending_ext;
  auto& queue = continuation ? continuation_queue : external_queue;
  // Pair the parked increment and this load with publication and its check
  // of parked_workers in the sequentially consistent order.
  auto pending = count.load(std::memory_order_seq_cst);
  while (pending != 0) {
    if (count.compare_exchange_weak(pending, pending - 1,
                                    std::memory_order_acq_rel,
                                    std::memory_order_acquire)) {
      // A credit covers a published node even if an earlier slot is pending.
      for (;;) {
        if (auto* node = pop_task(queue)) return node;
        if (auto* node = try_pop_fallback(continuation, wake_mutex_held)) {
          return node;
        }
        std::this_thread::yield();
      }
    }
  }
  return nullptr;
}

TaskNode*
FixedThreadPool::State::pop_non_emergency_continuation_locked() noexcept {
  return try_take_queued_task(true, true);
}

TaskNode* FixedThreadPool::State::try_take_continuation(
    bool wake_mutex_held) noexcept {
  if (emergency_count.load(std::memory_order_acquire) != 0) {
    if (wake_mutex_held) {
      if (auto* node = pop_emergency_locked()) return node;
    } else {
      const std::lock_guard lock(wake_mutex);
      if (auto* node = pop_emergency_locked()) return node;
    }
  }
  return try_take_queued_task(true, wake_mutex_held);
}

TaskNode* FixedThreadPool::State::try_take_external(
    bool wake_mutex_held) noexcept {
  return try_take_queued_task(false, wake_mutex_held);
}

TaskNode* FixedThreadPool::State::try_take_task(bool overflow,
                                                bool wake_mutex_held) noexcept {
  if (auto* node = try_take_continuation(wake_mutex_held)) return node;
  if (overflow) return nullptr;
  return try_take_external(wake_mutex_held);
}

TaskNode* FixedThreadPool::State::wait_for_task(bool overflow) noexcept {
  std::unique_lock lock(wake_mutex);
  parked_workers.fetch_add(1, std::memory_order_seq_cst);
  detail::emit_fixed_pool_test_event(detail::FixedPoolTestEvent::kParkProbe);
  TaskNode* node = nullptr;
  while (!seal_if_drained()) {
    const bool eligible = can_take_work(overflow);
    if (eligible) {
      node = try_take_task(overflow, true);
      if (node != nullptr) {
        if (!overflow) busy_primary.fetch_add(1, std::memory_order_seq_cst);
        busy_workers.fetch_add(1, std::memory_order_seq_cst);
        break;
      }
    }
    if (overflow) {
      detail::emit_fixed_pool_test_event(
          eligible ? detail::FixedPoolTestEvent::kEligibleHelperParking
                   : detail::FixedPoolTestEvent::kHelperParking);
    }
    detail::wait_with_lock(wake_cv, lock);
  }
  parked_workers.fetch_sub(1, std::memory_order_release);
  return node;
}

void FixedThreadPool::State::run_worker(size_t index, bool overflow) noexcept {
  detail::ThreadCriticalSectionSlot overflow_slot;
  auto& slot = overflow ? overflow_slot : critical_slots[index];
  const detail::CriticalSectionRegistration registration(slot);
  const uint64_t pi_tok = detail::register_worker_pi_thread();
  slot.bind_thread(detail::current_tid(), pi_tok);

  WaitHook hook{this};
  const auto worker_index = static_cast<uint32_t>(
      std::min<size_t>(index, std::numeric_limits<uint32_t>::max()));
  const detail::WorkerContextGuard context(
      {this, worker_index, &hook, &sync_wait_enter, &sync_wait_exit,
       &emergency_drive_step, num_threads, &enqueue_on_pool,
       &register_sync_waiter});

  for (;;) {
    auto* node =
        can_take_work(overflow) ? try_take_task(overflow, false) : nullptr;
    if (node == nullptr) {
      node = wait_for_task(overflow);
      if (node == nullptr) return;
    } else {
      if (!overflow) busy_primary.fetch_add(1, std::memory_order_seq_cst);
      busy_workers.fetch_add(1, std::memory_order_seq_cst);
    }

    // A concurrent publisher may have observed this worker as available.
    // Recheck when taking work can make every worker busy.
    if (blocked_in_sync_wait.load(std::memory_order_seq_cst) != 0 &&
        (pending_cont.load(std::memory_order_seq_cst) != 0 ||
         emergency_count.load(std::memory_order_acquire) != 0)) {
      notify_work();
    }

    const auto mode =
        (work_state.load(std::memory_order_acquire) & kStopping) != 0
            ? TaskRunMode::kShutdownStop
            : TaskRunMode::kExecute;
    node->execute(node, mode);
    if (!overflow) busy_primary.fetch_sub(1, std::memory_order_release);
    busy_workers.fetch_sub(1, std::memory_order_seq_cst);
    finish_task();
    if (!overflow && emergency_count.load(std::memory_order_acquire) != 0) {
      detail::emit_fixed_pool_test_event(
          detail::FixedPoolTestEvent::kWorkerIdleWithEmergency);
    }
  }
}

}  // namespace theta
