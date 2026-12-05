// FILENAME: src/mutex_thread_pool.cpp

#include "theta/thread_pool/mutex_thread_pool.hpp"

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <utility>
#include <vector>

#include "theta/thread_pool/detail/pi_support.hpp"

namespace theta {
namespace {

void push_intrusive(TaskNode*& head, TaskNode*& tail, TaskNode* node) noexcept {
  node->next = nullptr;
  if (tail == nullptr) {
    head = node;
  } else {
    tail->next = node;
  }
  tail = node;
}

TaskNode* pop_intrusive(TaskNode*& head, TaskNode*& tail) noexcept {
  auto* node = head;
  if (node == nullptr) return nullptr;
  head = node->next;
  if (head == nullptr) tail = nullptr;
  node->next = nullptr;
  return node;
}

void push_queued(std::deque<TaskNode*>& queue, TaskNode*& head, TaskNode*& tail,
                 TaskNode* node) noexcept {
  // Keep later submissions behind the fallback until it is drained.
  if (head == nullptr && queue.size() < queue.max_size()) {
    try {
      queue.push_back(node);
      return;
    } catch (const std::bad_alloc&) {
      push_intrusive(head, tail, node);
      return;
    }
  }
  push_intrusive(head, tail, node);
}

TaskNode* pop_queued(std::deque<TaskNode*>& queue, TaskNode*& head,
                     TaskNode*& tail) noexcept {
  if (queue.empty()) return pop_intrusive(head, tail);
  auto* node = queue.front();
  queue.pop_front();
  return node;
}

}  // namespace

class MutexThreadPool::State : public std::enable_shared_from_this<State> {
 public:
  explicit State(std::size_t num_threads) : num_threads_(num_threads) {}

  std::size_t num_threads() const noexcept { return num_threads_; }

  void start_workers();
  void enqueue(TaskNode* node, bool continuation) noexcept;
  void drain(bool stop) noexcept;
  void join() noexcept;
  void retire_on_worker() noexcept;

 private:
  enum : unsigned {
    kDraining = 1U << 0,
    kStopping = 1U << 1,
    kExited = 1U << 2,
  };

  struct WaitHook {
    State* state;
    std::size_t depth{0};
  };

  static void run_worker(std::shared_ptr<State> state, std::size_t index,
                         bool overflow) noexcept;
  static void enqueue_on_pool(const void* pool, TaskNode* node) noexcept;
  static void sync_wait_enter(void* context) noexcept;
  static void sync_wait_exit(void* context) noexcept;
  static void register_sync_waiter(void* context,
                                   detail::SyncWaiterNode* waiter,
                                   bool enter) noexcept;
  static bool emergency_drive_step(void* context) noexcept;

  bool can_admit_locked(bool continuation) const noexcept;
  void seal_if_drained_locked() noexcept;
  void finish_task_locked() noexcept;
  TaskRunMode run_mode_locked() const noexcept;
  void ensure_continuation_progress_locked() noexcept;
  void spawn_overflow_locked() noexcept;
  void wake_sync_waiters_locked() noexcept;
  TaskNode* pop_continuation_locked() noexcept;
  TaskNode* take_task_locked(bool overflow) noexcept;

  const std::size_t num_threads_;
  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<TaskNode*> external_queue_;
  std::deque<TaskNode*> continuation_queue_;
  TaskNode* ext_fallback_head_{nullptr};
  TaskNode* ext_fallback_tail_{nullptr};
  TaskNode* cont_fallback_head_{nullptr};
  TaskNode* cont_fallback_tail_{nullptr};
  TaskNode* emergency_head_{nullptr};
  TaskNode* emergency_tail_{nullptr};
  detail::SyncWaiterNode* sync_waiters_head_{nullptr};

  // Work stays outstanding until its callback returns.
  std::size_t outstanding_{0};
  std::size_t busy_primary_{0};
  std::size_t blocked_workers_{0};
  std::size_t overflow_count_{0};
  std::size_t idle_overflow_{0};
  unsigned flags_{0};

  std::mutex join_mutex_;
  std::condition_variable join_cv_;
  bool joining_{false};
  bool joined_{false};
  // Writes hold both join_mutex_ and mutex_.
  bool retired_on_worker_{false};
  std::vector<std::thread> workers_;
  std::vector<std::thread> overflow_workers_;
  std::unique_ptr<detail::RetiredThreadBatch> primary_retire_batch_{
      std::make_unique<detail::RetiredThreadBatch>()};
  std::unique_ptr<detail::RetiredThreadBatch> overflow_retire_batch_{
      std::make_unique<detail::RetiredThreadBatch>()};
};

MutexThreadPool::MutexThreadPool(std::size_t num_threads) {
  // A worker can still be needed to drain a pool in the reaper.
  if (detail::current_worker_context().pool == nullptr) {
    detail::reap_retired_worker_threads();
  }
  state_ = std::make_shared<State>(std::max<std::size_t>(1, num_threads));
  try {
    state_->start_workers();
  } catch (...) {
    request_stop();
    join();
    throw;
  }
}

MutexThreadPool::~MutexThreadPool() {
  if (is_in_pool()) {
    state_->retire_on_worker();
  } else {
    join();
  }
}

std::size_t MutexThreadPool::num_threads() const noexcept {
  return state_->num_threads();
}

void MutexThreadPool::enqueue_external(TaskNode* node) noexcept {
  state_->enqueue(node, false);
}

void MutexThreadPool::enqueue_task(TaskNode* node) noexcept {
  // Bulk tiles and scheduler submissions from this pool can release a waiter.
  state_->enqueue(node, is_in_pool());
}

void MutexThreadPool::enqueue_continuation(TaskNode* node) noexcept {
  state_->enqueue(node, true);
}

void MutexThreadPool::request_stop() noexcept { state_->drain(true); }

void MutexThreadPool::join() noexcept {
  const auto state = state_;
  state->join();
}

void MutexThreadPool::State::start_workers() {
  workers_.reserve(num_threads_);
  for (std::size_t index = 0; index < num_threads_; ++index) {
    workers_.emplace_back(&State::run_worker, shared_from_this(), index, false);
  }
}

bool MutexThreadPool::State::can_admit_locked(
    bool continuation) const noexcept {
  return (flags_ & (kStopping | kExited)) == 0 &&
         outstanding_ < std::numeric_limits<std::size_t>::max() &&
         ((flags_ & kDraining) == 0 || continuation ||
          detail::is_in_pool(this));
}

void MutexThreadPool::State::enqueue(TaskNode* node,
                                     bool continuation) noexcept {
  {
    const std::lock_guard lock(mutex_);
    if (can_admit_locked(continuation)) {
      ++outstanding_;
      if (continuation) {
        if (emergency_head_ != nullptr) {
          push_intrusive(emergency_head_, emergency_tail_, node);
        } else {
          push_queued(continuation_queue_, cont_fallback_head_,
                      cont_fallback_tail_, node);
        }
        ensure_continuation_progress_locked();
      } else {
        push_queued(external_queue_, ext_fallback_head_, ext_fallback_tail_,
                    node);
      }
      if (overflow_count_ == 0) {
        cv_.notify_one();
      } else {
        // A helper and a primary worker can differ in eligibility.
        cv_.notify_all();
      }
      return;
    }
  }
  node->execute(node, TaskRunMode::kShutdownStop);
}

void MutexThreadPool::State::seal_if_drained_locked() noexcept {
  if (outstanding_ == 0 && (flags_ & (kDraining | kExited)) == kDraining) {
    flags_ |= kExited;
    cv_.notify_all();
  }
}

void MutexThreadPool::State::finish_task_locked() noexcept {
  --outstanding_;
  seal_if_drained_locked();
}

TaskRunMode MutexThreadPool::State::run_mode_locked() const noexcept {
  return (flags_ & kStopping) != 0 ? TaskRunMode::kShutdownStop
                                   : TaskRunMode::kExecute;
}

void MutexThreadPool::State::drain(bool stop) noexcept {
  const std::lock_guard lock(mutex_);
  flags_ |= stop ? (kDraining | kStopping) : kDraining;
  seal_if_drained_locked();
}

void MutexThreadPool::State::join() noexcept {
  drain(false);
  if (detail::is_in_pool(this)) return;

  std::unique_lock join_lock(join_mutex_);
  if (joining_) {
    join_cv_.wait(join_lock, [this] { return joined_; });
    return;
  }
  joining_ = true;
  const bool retired = retired_on_worker_;
  join_lock.unlock();

  if (retired) {
    // A racing worker destructor has transferred the thread handles.
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [this] { return (flags_ & kExited) != 0; });
  } else {
    for (auto& worker : workers_) worker.join();

    // Primary exit seals admissions and rules out further helper creation.
    std::vector<std::thread> overflow;
    {
      const std::lock_guard lock(mutex_);
      overflow.swap(overflow_workers_);
    }
    for (auto& worker : overflow) worker.join();
  }

  join_lock.lock();
  joined_ = true;
  join_lock.unlock();
  join_cv_.notify_all();
}

void MutexThreadPool::State::retire_on_worker() noexcept {
  drain(false);
  const std::lock_guard join_lock(join_mutex_);
  if (joining_) return;

  const std::lock_guard lock(mutex_);
  retired_on_worker_ = true;
  primary_retire_batch_->threads.swap(workers_);
  overflow_retire_batch_->threads.swap(overflow_workers_);
  detail::retire_worker_batch(std::move(primary_retire_batch_));
  detail::retire_worker_batch(std::move(overflow_retire_batch_));
}

void MutexThreadPool::State::enqueue_on_pool(const void* pool,
                                             TaskNode* node) noexcept {
  static_cast<State*>(const_cast<void*>(pool))->enqueue(node, true);
}

void MutexThreadPool::State::sync_wait_enter(void* context) noexcept {
  auto& hook = *static_cast<WaitHook*>(context);
  auto& state = *hook.state;
  const std::lock_guard lock(state.mutex_);
  if (hook.depth++ == 0) ++state.blocked_workers_;
  state.ensure_continuation_progress_locked();
}

void MutexThreadPool::State::sync_wait_exit(void* context) noexcept {
  auto& hook = *static_cast<WaitHook*>(context);
  auto& state = *hook.state;
  const std::lock_guard lock(state.mutex_);
  if (--hook.depth == 0) --state.blocked_workers_;
}

void MutexThreadPool::State::register_sync_waiter(
    void* context, detail::SyncWaiterNode* waiter, bool enter) noexcept {
  auto& state = *static_cast<const WaitHook*>(context)->state;
  const std::lock_guard lock(state.mutex_);
  if (enter) {
    waiter->next = state.sync_waiters_head_;
    state.sync_waiters_head_ = waiter;
    return;
  }

  auto** link = &state.sync_waiters_head_;
  while (*link != waiter) link = &(*link)->next;
  *link = waiter->next;
  waiter->next = nullptr;
}

void MutexThreadPool::State::wake_sync_waiters_locked() noexcept {
  for (auto* waiter = sync_waiters_head_; waiter != nullptr;
       waiter = waiter->next) {
    // Pair the notification with the waiter's transition into its wait.
    const std::lock_guard lock(*waiter->mutex);
    waiter->cv->notify_all();
  }
}

bool MutexThreadPool::State::emergency_drive_step(void* context) noexcept {
  auto& state = *static_cast<const WaitHook*>(context)->state;
  TaskNode* node = nullptr;
  TaskRunMode mode = TaskRunMode::kExecute;
  {
    const std::lock_guard lock(state.mutex_);
    if (state.busy_primary_ != state.num_threads_) return false;
    node = pop_intrusive(state.emergency_head_, state.emergency_tail_);
    if (node == nullptr) return false;
    mode = state.run_mode_locked();
  }
  node->execute(node, mode);
  const std::lock_guard lock(state.mutex_);
  state.finish_task_locked();
  return true;
}

void MutexThreadPool::State::ensure_continuation_progress_locked() noexcept {
  if (blocked_workers_ == 0 || busy_primary_ != num_threads_) return;
  if (emergency_head_ != nullptr) {
    wake_sync_waiters_locked();
  } else if (!continuation_queue_.empty() || cont_fallback_head_ != nullptr) {
    if (idle_overflow_ == 0) {
      spawn_overflow_locked();
    } else {
      cv_.notify_all();
    }
  }
}

void MutexThreadPool::State::spawn_overflow_locked() noexcept {
  try {
    if (overflow_count_ ==
        std::numeric_limits<std::size_t>::max() - num_threads_) {
      throw std::bad_alloc();
    }
    const auto index = num_threads_ + overflow_count_;
    if (retired_on_worker_) {
      // Prepare ownership before starting a helper during the retired drain.
      auto batch = std::make_unique<detail::RetiredThreadBatch>();
      batch->threads.emplace_back(&State::run_worker, shared_from_this(), index,
                                  true);
      detail::retire_worker_batch(std::move(batch));
    } else {
      overflow_workers_.emplace_back(&State::run_worker, shared_from_this(),
                                     index, true);
    }
    ++overflow_count_;
    ++idle_overflow_;
  } catch (...) {
    while (auto* node = pop_continuation_locked()) {
      push_intrusive(emergency_head_, emergency_tail_, node);
    }
    wake_sync_waiters_locked();
  }
}

TaskNode* MutexThreadPool::State::pop_continuation_locked() noexcept {
  return pop_queued(continuation_queue_, cont_fallback_head_,
                    cont_fallback_tail_);
}

TaskNode* MutexThreadPool::State::take_task_locked(bool overflow) noexcept {
  if (overflow) {
    if (blocked_workers_ == 0 || busy_primary_ != num_threads_) return nullptr;
    return pop_continuation_locked();
  }
  if (auto* node = pop_intrusive(emergency_head_, emergency_tail_)) return node;
  if (auto* node = pop_continuation_locked()) return node;
  return pop_queued(external_queue_, ext_fallback_head_, ext_fallback_tail_);
}

void MutexThreadPool::State::run_worker(std::shared_ptr<State> state,
                                        std::size_t index,
                                        bool overflow) noexcept {
  detail::register_worker_pi_thread();
  WaitHook hook{state.get()};
  const detail::WorkerContextGuard context({
      .pool = state.get(),
      .worker_index = static_cast<std::uint32_t>(std::min<std::size_t>(
          index, std::numeric_limits<std::uint32_t>::max())),
      .hook_ctx = &hook,
      .on_sync_wait_enter = &sync_wait_enter,
      .on_sync_wait_exit = &sync_wait_exit,
      .emergency_drive_step = &emergency_drive_step,
      .pool_concurrency = state->num_threads_,
      .enqueue_on_pool = &enqueue_on_pool,
      .register_sync_waiter = &register_sync_waiter,
  });

  std::unique_lock lock(state->mutex_);
  for (;;) {
    TaskNode* node = nullptr;
    state->cv_.wait(lock, [&] {
      if ((state->flags_ & kExited) != 0) return true;
      node = state->take_task_locked(overflow);
      return node != nullptr;
    });
    if (node == nullptr) return;

    if (overflow) {
      --state->idle_overflow_;
    } else {
      ++state->busy_primary_;
    }
    state->ensure_continuation_progress_locked();
    const auto mode = state->run_mode_locked();
    lock.unlock();
    node->execute(node, mode);
    lock.lock();

    if (overflow) {
      ++state->idle_overflow_;
    } else {
      --state->busy_primary_;
    }
    state->finish_task_locked();
  }
}

}  // namespace theta
