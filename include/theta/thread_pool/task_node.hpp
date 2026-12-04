// FILENAME: include/theta/thread_pool/task_node.hpp
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <stop_token>
#include <system_error>
#include <theta/condition_variable.hpp>
#include <theta/mutex.hpp>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace theta {

enum class TaskRunMode : uint8_t {
  kExecute = 0,
  kShutdownStop = 1,
};

struct TaskNode {
  using ExecuteFn = void (*)(TaskNode*, TaskRunMode) noexcept;
  ExecuteFn execute{nullptr};
  TaskNode* next{nullptr};
};

static_assert(sizeof(TaskNode) == 2 * sizeof(void*));

namespace detail {

inline constexpr size_t kDetachedBlockSize = 64;
inline constexpr size_t kDetachedCacheSize = 64;
inline thread_local bool detached_cache_shutdown = false;

inline void free_detached_block(void* block) noexcept {
  ::operator delete(block, std::align_val_t{kDetachedBlockSize});
}

class DetachedTaskCache {
 public:
  DetachedTaskCache() = default;
  DetachedTaskCache(const DetachedTaskCache&) = delete;
  DetachedTaskCache& operator=(const DetachedTaskCache&) = delete;

  ~DetachedTaskCache() {
    detached_cache_shutdown = true;
    while (size_ != 0) free_detached_block(take());
  }

  void* take() noexcept {
    if (size_ == 0) return nullptr;
    return blocks_[--size_];
  }

  void put(void* block) noexcept {
    if (size_ == blocks_.size()) {
      free_detached_block(block);
    } else {
      blocks_[size_++] = block;
    }
  }

 private:
  std::array<void*, kDetachedCacheSize> blocks_{};
  size_t size_{0};
};

inline DetachedTaskCache& detached_task_cache() noexcept {
  thread_local DetachedTaskCache cache;
  return cache;
}

inline void* allocate_detached_block() {
  if (!detached_cache_shutdown) {
    if (void* block = detached_task_cache().take()) return block;
  }
  return ::operator new(kDetachedBlockSize,
                        std::align_val_t{kDetachedBlockSize});
}

inline void recycle_detached_block(void* block) noexcept {
  // Blocks are independent allocations. The deleting thread owns the cache.
  if (detached_cache_shutdown) {
    free_detached_block(block);
  } else {
    detached_task_cache().put(block);
  }
}

template <typename Fn>
class DetachedTask : public TaskNode {
 public:
  template <typename F>
  static TaskNode* make(F&& fn) {
    if constexpr (uses_cache()) {
      void* block = allocate_detached_block();
      try {
        return ::new (block) DetachedTask(std::forward<F>(fn));
      } catch (...) {
        recycle_detached_block(block);
        throw;
      }
    } else {
      return new DetachedTask(std::forward<F>(fn));
    }
  }

 private:
  template <typename F>
  explicit DetachedTask(F&& fn)
      : TaskNode{&DetachedTask::run, nullptr}, fn_(std::forward<F>(fn)) {}

  static constexpr bool uses_cache() noexcept {
    return sizeof(DetachedTask) <= kDetachedBlockSize &&
           alignof(DetachedTask) <= kDetachedBlockSize &&
           std::is_nothrow_move_constructible_v<Fn>;
  }

  static void destroy(DetachedTask* task) noexcept {
    if constexpr (uses_cache()) {
      void* block = task;
      std::destroy_at(task);
      recycle_detached_block(block);
    } else {
      delete task;
    }
  }

  static void run(TaskNode* node, TaskRunMode mode) noexcept {
    auto* task = static_cast<DetachedTask*>(node);
    if (mode == TaskRunMode::kExecute) {
      try {
        std::invoke(task->fn_);
      } catch (...) {
        destroy(task);
        std::terminate();
      }
    }
    destroy(task);
  }

  Fn fn_;
};

template <typename Fn>
TaskNode* make_detached_task(Fn&& fn) {
  return DetachedTask<std::decay_t<Fn>>::make(std::forward<Fn>(fn));
}

struct WorkerThreadContext {
  const void* pool{nullptr};
  uint32_t worker_index{0};
  void* hook_ctx{nullptr};
  void (*on_sync_wait_enter)(void*) noexcept {nullptr};
  void (*on_sync_wait_exit)(void*) noexcept {nullptr};
  bool (*emergency_drive_step)(void*) noexcept {nullptr};
  size_t pool_concurrency{0};
  void (*enqueue_on_pool)(const void*, TaskNode*) noexcept {nullptr};
};

inline thread_local WorkerThreadContext worker_thread_context;

inline const WorkerThreadContext& current_worker_context() noexcept {
  return worker_thread_context;
}

inline bool is_in_pool(const void* pool) noexcept {
  return pool != nullptr && current_worker_context().pool == pool;
}

class WorkerContextGuard {
 public:
  explicit WorkerContextGuard(WorkerThreadContext context) noexcept
      : previous_(std::exchange(worker_thread_context, context)) {}
  WorkerContextGuard(const WorkerContextGuard&) = delete;
  WorkerContextGuard& operator=(const WorkerContextGuard&) = delete;
  ~WorkerContextGuard() { worker_thread_context = previous_; }

 private:
  WorkerThreadContext previous_;
};

template <typename Condition, typename Lock>
void wait_with_lock(Condition& condition, Lock& lock) {
  if constexpr (requires { condition.wait(lock); }) {
    condition.wait(lock);
  } else {
    condition.wait(*lock.mutex());
  }
}

}  // namespace detail

namespace execution {

struct sender_t {};
struct receiver_t {};
struct operation_state_t {};
struct scheduler_t {};
struct empty_env {};
struct set_value_t {};
struct set_error_t {};
struct set_stopped_t {};

template <typename... Signatures>
struct CompletionSignatures {};

template <typename Receiver, typename... Values>
void set_value(Receiver&& receiver, Values&&... values) noexcept {
  std::forward<Receiver>(receiver).set_value(std::forward<Values>(values)...);
}

template <typename Receiver, typename Error>
void set_error(Receiver&& receiver, Error&& error) noexcept {
  std::forward<Receiver>(receiver).set_error(std::forward<Error>(error));
}

template <typename Receiver>
void set_stopped(Receiver&& receiver) noexcept {
  std::forward<Receiver>(receiver).set_stopped();
}

template <typename Object>
decltype(auto) get_env(Object&& object) noexcept {
  if constexpr (requires { std::forward<Object>(object).get_env(); }) {
    return std::forward<Object>(object).get_env();
  } else {
    return empty_env{};
  }
}

namespace detail {

struct NeverStopToken {
  static constexpr bool stop_requested() noexcept { return false; }
  static constexpr bool stop_possible() noexcept { return false; }
};

struct NoScheduler {};

}  // namespace detail

template <typename Env>
decltype(auto) get_stop_token(Env&& env) noexcept {
  if constexpr (requires { std::forward<Env>(env).get_stop_token(); }) {
    return std::forward<Env>(env).get_stop_token();
  } else {
#if defined(__cpp_lib_inplace_stop_token) && \
    __cpp_lib_inplace_stop_token >= 202311L
    return std::never_stop_token{};
#else
    return detail::NeverStopToken{};
#endif
  }
}

template <typename Completion = set_value_t, typename Env>
auto get_completion_scheduler(const Env& env) noexcept {
  if constexpr (requires {
                  env.template get_completion_scheduler<Completion>();
                }) {
    return env.template get_completion_scheduler<Completion>();
  } else if constexpr (std::is_same_v<Completion, set_value_t> &&
                       requires { env.get_completion_scheduler(); }) {
    return env.get_completion_scheduler();
  } else {
    return detail::NoScheduler{};
  }
}

template <typename Sender, typename Receiver>
decltype(auto) connect(Sender&& sender, Receiver&& receiver) {
  if constexpr (requires {
                  std::forward<Sender>(sender).connect(
                      std::forward<Receiver>(receiver));
                }) {
    return std::forward<Sender>(sender).connect(
        std::forward<Receiver>(receiver));
  } else {
    return std::decay_t<Sender>(sender).connect(
        std::forward<Receiver>(receiver));
  }
}

template <typename Op>
void start(Op& op) noexcept {
  op.start();
}

template <typename Scheduler>
auto schedule(Scheduler&& scheduler) {
  return std::forward<Scheduler>(scheduler).schedule();
}

namespace detail {

template <typename Receiver>
using ReceiverEnv =
    decltype(execution::get_env(std::declval<const Receiver&>()));

template <typename Sender>
using SenderValues = typename std::remove_cvref_t<Sender>::value_tuple;

template <typename Tuple>
struct TupleTraits;

template <typename... Values>
struct TupleTraits<std::tuple<Values...>> {
  using Stored = std::tuple<std::decay_t<Values>...>;
  using Signatures =
      CompletionSignatures<set_value_t(Values...),
                           set_error_t(std::exception_ptr), set_stopped_t()>;

  template <typename Fn>
  using Result = std::invoke_result_t<Fn, Values...>;

  template <typename Fn>
  using BorrowedResult = std::invoke_result_t<Fn, std::decay_t<Values>&...>;
};

template <typename Tuple>
using StoredTuple = typename TupleTraits<Tuple>::Stored;

template <typename Tuple>
using SignaturesFor = typename TupleTraits<Tuple>::Signatures;

template <typename Scheduler>
struct CompletionEnv {
  Scheduler scheduler;

  auto get_completion_scheduler() const noexcept { return scheduler; }
};

template <typename Env, typename Token>
struct StopEnv {
  Env base;
  Token token;

  auto get_stop_token() const noexcept { return token; }

  template <typename Completion>
  auto get_completion_scheduler() const noexcept {
    return execution::get_completion_scheduler<Completion>(base);
  }
};

template <typename Env, typename Scheduler>
struct ScheduledEnv {
  Env base;
  Scheduler scheduler;

  auto get_stop_token() const noexcept {
    return execution::get_stop_token(base);
  }

  auto get_completion_scheduler() const noexcept {
    if constexpr (std::is_same_v<Scheduler, NoScheduler>) {
      return execution::get_completion_scheduler(base);
    } else {
      return scheduler;
    }
  }
};

class Immovable {
 protected:
  Immovable() = default;
  Immovable(const Immovable&) = delete;
  Immovable& operator=(const Immovable&) = delete;
  ~Immovable() = default;
};

template <typename Fn>
struct LazyOp {
  Fn make;

  operator std::invoke_result_t<Fn>() && { return std::move(make)(); }
};

template <typename Fn>
struct PipeClosure {
  Fn apply;

  template <typename Sender>
  friend auto operator|(Sender&& sender, PipeClosure&& closure) {
    return std::move(closure.apply)(std::forward<Sender>(sender));
  }

  template <typename Sender>
  friend auto operator|(Sender&& sender, const PipeClosure& closure) {
    auto copy = closure;
    return std::forward<Sender>(sender) | std::move(copy);
  }
};

template <typename Receiver>
bool stop_requested(const Receiver& receiver) noexcept {
  return execution::get_stop_token(execution::get_env(receiver))
      .stop_requested();
}

template <typename Error>
std::exception_ptr to_exception_ptr(Error&& error) noexcept {
  if constexpr (std::is_same_v<std::decay_t<Error>, std::exception_ptr>) {
    if (error) return std::forward<Error>(error);
  }
  try {
    if constexpr (std::is_constructible_v<std::error_code, Error>) {
      throw std::system_error(std::error_code(std::forward<Error>(error)));
    } else if constexpr (std::is_same_v<std::decay_t<Error>, std::errc>) {
      throw std::system_error(std::make_error_code(error));
    } else {
      throw std::system_error(std::make_error_code(std::errc::io_error));
    }
  } catch (...) {
    return std::current_exception();
  }
}

}  // namespace detail

template <typename Pool>
class PoolScheduler;

template <typename Pool, typename Receiver>
class ScheduleOp : public TaskNode, private detail::Immovable {
 public:
  using operation_state_concept = operation_state_t;

  ScheduleOp(Pool* pool, Receiver receiver)
      : pool_(pool), receiver_(std::move(receiver)) {}

  void start() noexcept {
    if (pool_ == nullptr || detail::stop_requested(receiver_)) {
      execution::set_stopped(std::move(receiver_));
      return;
    }
    execute = &ScheduleOp::run_impl;
    pool_->enqueue_task(this);
  }

 private:
  static void run_impl(TaskNode* node, TaskRunMode mode) noexcept {
    auto* self = static_cast<ScheduleOp*>(node);
    if (mode == TaskRunMode::kShutdownStop ||
        detail::stop_requested(self->receiver_)) {
      execution::set_stopped(std::move(self->receiver_));
    } else {
      execution::set_value(std::move(self->receiver_));
    }
  }

  Pool* pool_;
  [[no_unique_address]] Receiver receiver_;
};

template <typename Pool>
class ScheduleSender {
 public:
  using sender_concept = sender_t;
  using value_tuple = std::tuple<>;
  using completion_signatures = detail::SignaturesFor<value_tuple>;

  explicit ScheduleSender(Pool* pool) noexcept : pool_(pool) {}

  auto get_env() const noexcept {
    return detail::CompletionEnv{PoolScheduler<Pool>{pool_}};
  }

  template <typename Receiver>
  auto connect(Receiver receiver) const {
    return ScheduleOp<Pool, Receiver>(pool_, std::move(receiver));
  }

 private:
  Pool* pool_;
};

template <typename Pool>
class PoolScheduler {
 public:
  using scheduler_concept = scheduler_t;

  PoolScheduler() noexcept = default;
  explicit PoolScheduler(Pool* pool) noexcept : pool_(pool) {}
  bool operator==(const PoolScheduler&) const noexcept = default;

  auto schedule() const noexcept { return ScheduleSender<Pool>{pool_}; }
  Pool* pool() const noexcept { return pool_; }

 private:
  Pool* pool_{nullptr};
};

namespace detail {

template <typename T>
inline constexpr bool kIsPoolScheduler = false;

template <typename Pool>
inline constexpr bool kIsPoolScheduler<PoolScheduler<Pool>> = true;

template <typename Sender, typename Receiver>
auto bound_scheduler(const Sender& sender, const Receiver& receiver) noexcept {
  auto scheduler =
      execution::get_completion_scheduler(execution::get_env(sender));
  if constexpr (kIsPoolScheduler<decltype(scheduler)>) {
    return scheduler;
  } else {
    return execution::get_completion_scheduler(execution::get_env(receiver));
  }
}

template <typename Receiver, typename Values>
struct JustOp {
  using operation_state_concept = operation_state_t;

  Receiver receiver;
  Values values;

  void start() noexcept {
    std::apply(
        [this](auto&&... args) {
          execution::set_value(std::move(receiver),
                               std::forward<decltype(args)>(args)...);
        },
        std::move(values));
  }
};

template <typename... Values>
struct JustSender {
  using sender_concept = sender_t;
  using value_tuple = std::tuple<Values...>;
  using completion_signatures = SignaturesFor<value_tuple>;

  value_tuple values;

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return JustOp<Receiver, value_tuple>{std::move(receiver),
                                         std::move(values)};
  }
};

template <typename Receiver, typename Fn>
struct ThenReceiver {
  using receiver_concept = receiver_t;

  Receiver receiver;
  Fn fn;

  ReceiverEnv<Receiver> get_env() const noexcept {
    return execution::get_env(receiver);
  }

  template <typename... Values>
  void set_value(Values&&... values) noexcept {
    if constexpr (std::is_nothrow_invocable_v<Fn, Values...>) {
      invoke(std::forward<Values>(values)...);
    } else {
      try {
        invoke(std::forward<Values>(values)...);
      } catch (...) {
        execution::set_error(std::move(receiver), std::current_exception());
      }
    }
  }

  template <typename... Values>
  void invoke(Values&&... values) {
    if constexpr (std::is_void_v<std::invoke_result_t<Fn, Values...>>) {
      std::invoke(std::move(fn), std::forward<Values>(values)...);
      execution::set_value(std::move(receiver));
    } else {
      execution::set_value(
          std::move(receiver),
          std::invoke(std::move(fn), std::forward<Values>(values)...));
    }
  }

  template <typename Error>
  void set_error(Error&& error) noexcept {
    execution::set_error(std::move(receiver), std::forward<Error>(error));
  }

  void set_stopped() noexcept { execution::set_stopped(std::move(receiver)); }
};

template <typename Sender, typename Fn>
struct ThenSender {
  using sender_concept = sender_t;
  using Result =
      typename TupleTraits<SenderValues<Sender>>::template Result<Fn>;
  using value_tuple = std::conditional_t<std::is_void_v<Result>, std::tuple<>,
                                         std::tuple<Result>>;
  using completion_signatures = SignaturesFor<value_tuple>;

  Sender sender;
  Fn fn;

  decltype(auto) get_env() const noexcept { return execution::get_env(sender); }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return execution::connect(
        std::move(sender),
        ThenReceiver<Receiver, Fn>{std::move(receiver), std::move(fn)});
  }
};

template <typename Op, typename Receiver>
struct OpReceiver {
  using receiver_concept = receiver_t;

  Op* op;

  ReceiverEnv<Receiver> get_env() const noexcept {
    return execution::get_env(std::as_const(op->receiver()));
  }

  template <typename Error>
  void set_error(Error&& error) noexcept {
    execution::set_error(std::move(op->receiver()), std::forward<Error>(error));
  }

  void set_stopped() noexcept {
    execution::set_stopped(std::move(op->receiver()));
  }
};

template <typename Sender, typename Fn>
using ChildSender =
    typename TupleTraits<SenderValues<Sender>>::template BorrowedResult<Fn>;

template <typename Sender, typename Fn, typename Receiver>
class LetValueOp : private Immovable {
  using Scheduler = decltype(bound_scheduler(std::declval<const Sender&>(),
                                             std::declval<const Receiver&>()));
  using ChildEnv = ScheduledEnv<ReceiverEnv<Receiver>, Scheduler>;

  struct UpstreamReceiver : OpReceiver<LetValueOp, Receiver> {
    template <typename... Values>
    void set_value(Values&&... values) noexcept {
      this->op->launch(std::forward<Values>(values)...);
    }
  };

  struct ChildReceiver : OpReceiver<LetValueOp, Receiver> {
    ChildEnv get_env() const noexcept {
      return {execution::get_env(std::as_const(this->op->receiver())),
              this->op->scheduler_};
    }

    template <typename... Values>
    void set_value(Values&&... values) noexcept {
      execution::set_value(std::move(this->op->receiver()),
                           std::forward<Values>(values)...);
    }
  };

  using UpstreamOp = decltype(execution::connect(std::declval<Sender>(),
                                                 UpstreamReceiver{{nullptr}}));
  using ChildOp = decltype(execution::connect(
      std::declval<ChildSender<Sender, Fn>>(), ChildReceiver{{nullptr}}));

 public:
  using operation_state_concept = operation_state_t;

  LetValueOp(Sender sender, Fn fn, Receiver receiver)
      : receiver_(std::move(receiver)),
        fn_(std::move(fn)),
        scheduler_(bound_scheduler(sender, receiver_)),
        upstream_(
            execution::connect(std::move(sender), UpstreamReceiver{{this}})) {}

  Receiver& receiver() noexcept { return receiver_; }
  void start() noexcept { execution::start(upstream_); }

 private:
  template <typename... Values>
  void launch(Values&&... values) noexcept {
    try {
      values_.emplace(std::forward<Values>(values)...);
      child_.emplace(LazyOp{[this] {
        return std::apply(
            [this](auto&... args) {
              return execution::connect(std::invoke(std::move(fn_), args...),
                                        ChildReceiver{{this}});
            },
            *values_);
      }});
    } catch (...) {
      execution::set_error(std::move(receiver_), std::current_exception());
      return;
    }
    execution::start(*child_);
  }

  Receiver receiver_;
  Fn fn_;
  [[no_unique_address]] Scheduler scheduler_;
  std::optional<StoredTuple<SenderValues<Sender>>> values_;
  std::optional<ChildOp> child_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Fn>
struct LetValueSender {
  using sender_concept = sender_t;
  using value_tuple = SenderValues<ChildSender<Sender, Fn>>;
  using completion_signatures = SignaturesFor<value_tuple>;

  Sender sender;
  Fn fn;

  decltype(auto) get_env() const noexcept { return execution::get_env(sender); }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return LetValueOp<Sender, Fn, Receiver>(std::move(sender), std::move(fn),
                                            std::move(receiver));
  }
};

template <typename Sender, typename Scheduler, typename Receiver>
class ContinuesOnOp : private Immovable {
  struct UpstreamReceiver : OpReceiver<ContinuesOnOp, Receiver> {
    template <typename... Values>
    void set_value(Values&&... values) noexcept {
      this->op->handoff(std::forward<Values>(values)...);
    }
  };

  struct TargetReceiver : OpReceiver<ContinuesOnOp, Receiver> {
    void set_value() noexcept { this->op->deliver(); }
  };

  using UpstreamOp = decltype(execution::connect(std::declval<Sender>(),
                                                 UpstreamReceiver{{nullptr}}));
  using TargetOp = decltype(execution::connect(
      execution::schedule(std::declval<const Scheduler&>()),
      TargetReceiver{{nullptr}}));

 public:
  using operation_state_concept = operation_state_t;

  ContinuesOnOp(Sender sender, const Scheduler& scheduler, Receiver receiver)
      : receiver_(std::move(receiver)),
        target_(execution::connect(execution::schedule(scheduler),
                                   TargetReceiver{{this}})),
        upstream_(
            execution::connect(std::move(sender), UpstreamReceiver{{this}})) {}

  Receiver& receiver() noexcept { return receiver_; }
  void start() noexcept { execution::start(upstream_); }

 private:
  template <typename... Values>
  void handoff(Values&&... values) noexcept {
    try {
      values_.emplace(std::forward<Values>(values)...);
    } catch (...) {
      execution::set_error(std::move(receiver_), std::current_exception());
      return;
    }
    execution::start(target_);
  }

  void deliver() noexcept {
    std::apply(
        [this](auto&&... values) {
          execution::set_value(std::move(receiver_),
                               std::forward<decltype(values)>(values)...);
        },
        std::move(*values_));
  }

  Receiver receiver_;
  std::optional<StoredTuple<SenderValues<Sender>>> values_;
  TargetOp target_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Scheduler>
struct ContinuesOnSender {
  using sender_concept = sender_t;
  using value_tuple = StoredTuple<SenderValues<Sender>>;
  using completion_signatures = SignaturesFor<value_tuple>;

  Sender sender;
  Scheduler scheduler;

  auto get_env() const noexcept { return CompletionEnv{scheduler}; }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return ContinuesOnOp<Sender, Scheduler, Receiver>(
        std::move(sender), scheduler, std::move(receiver));
  }
};

template <typename Sender, typename Fn, typename Receiver, typename Scheduler>
class BulkOp : private Immovable {
  struct Tile : TaskNode {
    BulkOp* owner{nullptr};
    size_t first{0};
    size_t last{0};
  };

  struct UpstreamReceiver : OpReceiver<BulkOp, Receiver> {
    template <typename... Values>
    void set_value(Values&&... values) noexcept {
      this->op->launch(std::forward<Values>(values)...);
    }
  };

  using UpstreamOp = decltype(execution::connect(std::declval<Sender>(),
                                                 UpstreamReceiver{{nullptr}}));
  using Token = std::decay_t<decltype(execution::get_stop_token(
      execution::get_env(std::declval<const Receiver&>())))>;
  static constexpr size_t kInlineTiles = 16;
  static constexpr size_t kMaxTiles = std::numeric_limits<size_t>::max() - 1;

 public:
  using operation_state_concept = operation_state_t;

  BulkOp(Sender sender, size_t count, Fn fn, Receiver receiver,
         Scheduler scheduler)
      : receiver_(std::move(receiver)),
        fn_(std::move(fn)),
        scheduler_(std::move(scheduler)),
        count_(count),
        upstream_(
            execution::connect(std::move(sender), UpstreamReceiver{{this}})) {}

  Receiver& receiver() noexcept { return receiver_; }
  void start() noexcept { execution::start(upstream_); }

 private:
  template <typename... Values>
  void launch(Values&&... values) noexcept {
    try {
      token_.emplace(execution::get_stop_token(
          execution::get_env(std::as_const(receiver_))));
      values_.emplace(std::forward<Values>(values)...);
      if constexpr (kIsPoolScheduler<Scheduler>) {
        auto* pool = scheduler_.pool();
        if (pool != nullptr && count_ != 0 && !token_->stop_requested()) {
          submit(*pool);
          return;
        }
      }
    } catch (...) {
      execution::set_error(std::move(receiver_), std::current_exception());
      return;
    }
    run_range(0, count_);
    complete();
  }

  template <typename Pool>
  void submit(Pool& pool) {
    const size_t concurrency = std::max<size_t>(1, pool.num_threads());
    const size_t limit =
        concurrency > kMaxTiles / 4 ? kMaxTiles : 4 * concurrency;
    const size_t num_tiles = std::min(count_, limit);
    Tile* tiles = inline_tiles_.data();
    if (num_tiles > inline_tiles_.size()) {
      overflow_tiles_ = std::make_unique<Tile[]>(num_tiles);
      tiles = overflow_tiles_.get();
    }

    const size_t width = count_ / num_tiles;
    const size_t extra = count_ % num_tiles;
    // Hold a reference until enqueue_task has returned for every tile.
    remaining_refs_.store(num_tiles + 1, std::memory_order_relaxed);
    size_t first = 0;
    for (size_t i = 0; i < num_tiles; ++i) {
      const size_t last = first + width + static_cast<size_t>(i < extra);
      tiles[i].execute = &BulkOp::run_tile;
      tiles[i].owner = this;
      tiles[i].first = first;
      tiles[i].last = last;
      pool.enqueue_task(&tiles[i]);
      first = last;
    }
    release_ref();
  }

  static void run_tile(TaskNode* node, TaskRunMode mode) noexcept {
    auto* tile = static_cast<Tile*>(node);
    auto* self = tile->owner;
    if (mode == TaskRunMode::kShutdownStop) {
      self->stopped_.store(true, std::memory_order_relaxed);
    } else {
      self->run_range(tile->first, tile->last);
    }
    self->release_ref();
  }

  void run_range(size_t first, size_t last) noexcept {
    try {
      std::apply(
          [this, first, last](auto&... args) {
            for (size_t index = first; index < last; ++index) {
              if (stopped_.load(std::memory_order_relaxed) ||
                  token_->stop_requested()) {
                return;
              }
              std::invoke(fn_, size_t{index}, args...);
            }
          },
          *values_);
    } catch (...) {
      const std::lock_guard lock(error_mutex_);
      if (!error_) error_ = std::current_exception();
      stopped_.store(true, std::memory_order_relaxed);
    }
  }

  void release_ref() noexcept {
    if (remaining_refs_.fetch_sub(1, std::memory_order_acq_rel) == 1)
      complete();
  }

  void complete() noexcept {
    if (error_) {
      execution::set_error(std::move(receiver_), std::move(error_));
    } else if (stopped_.load(std::memory_order_relaxed) ||
               token_->stop_requested()) {
      execution::set_stopped(std::move(receiver_));
    } else {
      std::apply(
          [this](auto&&... args) {
            execution::set_value(std::move(receiver_),
                                 std::forward<decltype(args)>(args)...);
          },
          std::move(*values_));
    }
  }

  Receiver receiver_;
  Fn fn_;
  [[no_unique_address]] Scheduler scheduler_;
  size_t count_;
  std::optional<StoredTuple<SenderValues<Sender>>> values_;
  std::optional<Token> token_;
  std::array<Tile, kInlineTiles> inline_tiles_{};
  std::unique_ptr<Tile[]> overflow_tiles_;
  std::atomic<size_t> remaining_refs_{0};
  std::atomic<bool> stopped_{false};
  theta::Mutex error_mutex_;
  std::exception_ptr error_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Fn>
struct BulkSender {
  using sender_concept = sender_t;
  using value_tuple = StoredTuple<SenderValues<Sender>>;
  using completion_signatures = SignaturesFor<value_tuple>;

  Sender sender;
  size_t count;
  Fn fn;

  decltype(auto) get_env() const noexcept { return execution::get_env(sender); }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    auto scheduler = bound_scheduler(sender, receiver);
    return BulkOp<Sender, Fn, Receiver, decltype(scheduler)>(
        std::move(sender), count, std::move(fn), std::move(receiver),
        std::move(scheduler));
  }
};

struct CancelChildren {
  std::stop_source source;

  void operator()() const noexcept {
    auto keep_alive = source;
    keep_alive.request_stop();
  }
};

template <typename Token, typename = void>
struct StopCallbackFor {
  struct Type {
    Type(const Token&, const CancelChildren&) noexcept {}
  };
};

template <typename Token>
struct StopCallbackFor<
    Token,
    std::void_t<typename Token::template callback_type<CancelChildren>>> {
  using Type = typename Token::template callback_type<CancelChildren>;
};

template <>
struct StopCallbackFor<std::stop_token> {
  using Type = std::stop_callback<CancelChildren>;
};

template <typename Receiver, typename Indices, typename... Senders>
class WhenAllOp;

template <typename Receiver, size_t... Indices, typename... Senders>
class WhenAllOp<Receiver, std::index_sequence<Indices...>, Senders...>
    : private Immovable {
  using Env = ReceiverEnv<Receiver>;
  using Token = std::decay_t<decltype(execution::get_stop_token(
      execution::get_env(std::declval<const Receiver&>())))>;

  template <size_t Index>
  struct BranchReceiver {
    using receiver_concept = receiver_t;
    WhenAllOp* owner;

    StopEnv<Env, std::stop_token> get_env() const noexcept {
      return {execution::get_env(std::as_const(owner->receiver_)),
              owner->stop_source_.get_token()};
    }

    template <typename... Values>
    void set_value(Values&&... values) noexcept {
      owner->template store_value<Index>(std::forward<Values>(values)...);
    }

    template <typename Error>
    void set_error(Error&& error) noexcept {
      owner->fail(to_exception_ptr(std::forward<Error>(error)));
    }

    void set_stopped() noexcept {
      owner->stop_source_.request_stop();
      owner->release_ref();
    }
  };

  using Children = std::tuple<decltype(execution::connect(
      std::declval<Senders>(), BranchReceiver<Indices>{nullptr}))...>;

 public:
  using operation_state_concept = operation_state_t;

  WhenAllOp([[maybe_unused]] std::tuple<Senders...> senders, Receiver receiver)
      : receiver_(std::move(receiver)), children_(LazyOp{[this, &senders] {
          return execution::connect(std::move(std::get<Indices>(senders)),
                                    BranchReceiver<Indices>{this});
        }}...) {}

  void start() noexcept {
    auto token =
        execution::get_stop_token(execution::get_env(std::as_const(receiver_)));
    if (token.stop_requested()) {
      execution::set_stopped(std::move(receiver_));
      return;
    }
    callback_.emplace(token, CancelChildren{stop_source_});
    (execution::start(std::get<Indices>(children_)), ...);
    release_ref();
  }

 private:
  template <size_t Index, typename... Values>
  void store_value(Values&&... values) noexcept {
    try {
      std::get<Index>(values_).emplace(std::forward<Values>(values)...);
    } catch (...) {
      fail(std::current_exception());
      return;
    }
    release_ref();
  }

  void fail(std::exception_ptr error) noexcept {
    {
      const std::lock_guard lock(error_mutex_);
      if (!error_) error_ = std::move(error);
    }
    stop_source_.request_stop();
    release_ref();
  }

  void release_ref() noexcept {
    if (remaining_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;

    if (error_) {
      execution::set_error(std::move(receiver_), std::move(error_));
    } else if (stop_source_.stop_requested()) {
      execution::set_stopped(std::move(receiver_));
    } else {
      auto values = std::tuple_cat(
          std::apply([](auto&... args) { return std::tie(args...); },
                     *std::get<Indices>(values_))...);
      std::apply(
          [this](auto&... args) {
            execution::set_value(std::move(receiver_), std::move(args)...);
          },
          values);
    }
  }

  Receiver receiver_;
  std::stop_source stop_source_;
  std::tuple<std::optional<StoredTuple<SenderValues<Senders>>>...> values_;
  theta::Mutex error_mutex_;
  std::exception_ptr error_;
  std::atomic<size_t> remaining_{sizeof...(Senders) + 1};
  Children children_;
  std::optional<typename StopCallbackFor<Token>::Type> callback_;
};

template <typename... Senders>
struct WhenAllSender {
  using sender_concept = sender_t;
  using value_tuple = decltype(std::tuple_cat(
      std::declval<StoredTuple<SenderValues<Senders>>>()...));
  using completion_signatures = SignaturesFor<value_tuple>;

  std::tuple<Senders...> senders;

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return WhenAllOp<Receiver, std::index_sequence_for<Senders...>, Senders...>(
        std::move(senders), std::move(receiver));
  }
};

template <typename Tuple>
struct WaitValue {
  using Type = StoredTuple<Tuple>;
};

template <>
struct WaitValue<std::tuple<>> {
  using Type = std::monostate;
};

template <typename Value>
struct WaitValue<std::tuple<Value>> {
  using Type = std::decay_t<Value>;
};

template <typename Value>
struct SyncWaitState {
  theta::Mutex mutex;
  theta::ConditionVariable cv;
  std::optional<Value> value;
  std::exception_ptr error;
  bool done{false};

  void signal() noexcept {
    done = true;
    cv.notify_one();
  }
};

struct SyncWaitEnv {
  std::stop_token token;

  auto get_stop_token() const noexcept { return token; }
};

template <typename Value>
struct SyncWaitReceiver {
  using receiver_concept = receiver_t;

  SyncWaitState<Value>* state;
  SyncWaitEnv env;

  SyncWaitEnv get_env() const noexcept { return env; }

  template <typename... Values>
  void set_value(Values&&... values) noexcept {
    const std::lock_guard lock(state->mutex);
    try {
      state->value.emplace(std::forward<Values>(values)...);
    } catch (...) {
      state->error = std::current_exception();
    }
    state->signal();
  }

  template <typename Error>
  void set_error(Error&& error) noexcept {
    const std::lock_guard lock(state->mutex);
    state->error = to_exception_ptr(std::forward<Error>(error));
    state->signal();
  }

  void set_stopped() noexcept {
    const std::lock_guard lock(state->mutex);
    state->signal();
  }
};

}  // namespace detail

template <typename... Values>
auto just(Values&&... values) {
  return detail::JustSender<std::decay_t<Values>...>{
      std::tuple<std::decay_t<Values>...>(std::forward<Values>(values)...)};
}

template <typename Sender, typename Fn>
auto then(Sender&& sender, Fn&& fn) {
  return detail::ThenSender<std::decay_t<Sender>, std::decay_t<Fn>>{
      std::forward<Sender>(sender), std::forward<Fn>(fn)};
}

template <typename Fn>
auto then(Fn&& fn) {
  return detail::PipeClosure{
      [fn = std::forward<Fn>(fn)](auto&& sender) mutable {
        return execution::then(std::forward<decltype(sender)>(sender),
                               std::move(fn));
      }};
}

template <typename Sender, typename Fn>
auto let_value(Sender&& sender, Fn&& fn) {
  return detail::LetValueSender<std::decay_t<Sender>, std::decay_t<Fn>>{
      std::forward<Sender>(sender), std::forward<Fn>(fn)};
}

template <typename Fn>
auto let_value(Fn&& fn) {
  return detail::PipeClosure{
      [fn = std::forward<Fn>(fn)](auto&& sender) mutable {
        return execution::let_value(std::forward<decltype(sender)>(sender),
                                    std::move(fn));
      }};
}

template <typename Scheduler, typename Sender>
auto starts_on(Scheduler&& scheduler, Sender&& sender) {
  return execution::let_value(
      execution::schedule(std::forward<Scheduler>(scheduler)),
      [sender = std::forward<Sender>(sender)]() mutable {
        return std::move(sender);
      });
}

template <typename Scheduler>
auto starts_on(Scheduler&& scheduler) {
  return detail::PipeClosure{
      [scheduler = std::forward<Scheduler>(scheduler)](auto&& sender) mutable {
        return execution::starts_on(std::move(scheduler),
                                    std::forward<decltype(sender)>(sender));
      }};
}

template <typename Sender, typename Scheduler>
auto continues_on(Sender&& sender, Scheduler&& scheduler) {
  return detail::ContinuesOnSender<std::decay_t<Sender>,
                                   std::decay_t<Scheduler>>{
      std::forward<Sender>(sender), std::forward<Scheduler>(scheduler)};
}

template <typename Scheduler>
auto continues_on(Scheduler&& scheduler) {
  return detail::PipeClosure{
      [scheduler = std::forward<Scheduler>(scheduler)](auto&& sender) mutable {
        return execution::continues_on(std::forward<decltype(sender)>(sender),
                                       std::move(scheduler));
      }};
}

template <typename Sender, typename Fn>
auto bulk(Sender&& sender, size_t count, Fn&& fn) {
  return detail::BulkSender<std::decay_t<Sender>, std::decay_t<Fn>>{
      std::forward<Sender>(sender), count, std::forward<Fn>(fn)};
}

template <typename Fn>
auto bulk(size_t count, Fn&& fn) {
  return detail::PipeClosure{
      [count, fn = std::forward<Fn>(fn)](auto&& sender) mutable {
        return execution::bulk(std::forward<decltype(sender)>(sender), count,
                               std::move(fn));
      }};
}

template <typename... Senders>
auto when_all(Senders&&... senders) {
  return detail::WhenAllSender<std::decay_t<Senders>...>{
      std::tuple<std::decay_t<Senders>...>(std::forward<Senders>(senders)...)};
}

template <typename Sender>
auto sync_wait(Sender&& sender, std::stop_token token = {}) {
  using Value = typename detail::WaitValue<detail::SenderValues<Sender>>::Type;
  detail::SyncWaitState<Value> state;
  auto op =
      execution::connect(std::forward<Sender>(sender),
                         detail::SyncWaitReceiver<Value>{&state, {token}});
  execution::start(op);

  const auto context = theta::detail::current_worker_context();
  std::unique_lock lock(state.mutex);
  const bool use_hook = !state.done && context.on_sync_wait_enter != nullptr;
  if (use_hook) {
    lock.unlock();
    context.on_sync_wait_enter(context.hook_ctx);
    lock.lock();
  }
  while (!state.done) {
    if (context.emergency_drive_step != nullptr) {
      lock.unlock();
      const bool stepped = context.emergency_drive_step(context.hook_ctx);
      lock.lock();
      if (state.done || stepped) continue;
    }
    theta::detail::wait_with_lock(state.cv, lock);
  }
  lock.unlock();
  if (use_hook && context.on_sync_wait_exit != nullptr) {
    context.on_sync_wait_exit(context.hook_ctx);
  }
  if (state.error) std::rethrow_exception(state.error);
  return std::move(state.value);
}

}  // namespace execution

namespace ex = execution;

}  // namespace theta
