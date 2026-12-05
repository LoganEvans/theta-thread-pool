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

struct SyncWaiterNode {
  theta::Mutex* mutex{nullptr};
  theta::ConditionVariable* cv{nullptr};
  SyncWaiterNode* next{nullptr};
};

struct WorkerThreadContext {
  const void* pool{nullptr};
  uint32_t worker_index{0};
  void* hook_ctx{nullptr};
  void (*on_sync_wait_enter)(void*) noexcept {nullptr};
  void (*on_sync_wait_exit)(void*) noexcept {nullptr};
  bool (*emergency_drive_step)(void*) noexcept {nullptr};
  size_t pool_concurrency{0};
  void (*enqueue_on_pool)(const void*, TaskNode*) noexcept {nullptr};
  void (*register_sync_waiter)(void*, SyncWaiterNode*,
                               bool enter) noexcept {nullptr};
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

namespace detail {

template <typename Sender, typename Receiver>
concept ConnectsDirectly = requires(Sender&& sender, Receiver&& receiver) {
  std::forward<Sender>(sender).connect(std::forward<Receiver>(receiver));
};

template <typename Sender, typename Receiver>
consteval bool nothrow_connect() {
  if constexpr (ConnectsDirectly<Sender, Receiver>) {
    return noexcept(std::declval<Sender>().connect(std::declval<Receiver>()));
  } else {
    return noexcept(std::decay_t<Sender>(std::declval<Sender&>())
                        .connect(std::declval<Receiver>()));
  }
}

}  // namespace detail

template <typename Sender, typename Receiver>
decltype(auto) connect(Sender&& sender, Receiver&& receiver) noexcept(
    detail::nothrow_connect<Sender, Receiver>()) {
  if constexpr (detail::ConnectsDirectly<Sender, Receiver>) {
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
  requires requires(Scheduler&& s) { std::forward<Scheduler>(s).schedule(); }
auto schedule(Scheduler&& scheduler) noexcept(
    noexcept(auto(std::forward<Scheduler>(scheduler).schedule()))) {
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
  using Signatures = CompletionSignatures<set_value_t(Values...)>;
};

template <typename Tuple>
using StoredTuple = typename TupleTraits<Tuple>::Stored;

template <typename Tuple>
using SignaturesFor = typename TupleTraits<Tuple>::Signatures;

template <typename Sender>
using SenderSignatures =
    typename std::remove_cvref_t<Sender>::completion_signatures;

template <typename... Lists>
struct UniqueSignatures;

template <typename... Kept>
struct UniqueSignatures<CompletionSignatures<Kept...>> {
  using Type = CompletionSignatures<Kept...>;
};

template <typename... Kept, typename... Rest>
struct UniqueSignatures<CompletionSignatures<Kept...>, CompletionSignatures<>,
                        Rest...>
    : UniqueSignatures<CompletionSignatures<Kept...>, Rest...> {};

template <typename... Kept, typename Head, typename... Tail, typename... Rest>
struct UniqueSignatures<CompletionSignatures<Kept...>,
                        CompletionSignatures<Head, Tail...>, Rest...>
    : UniqueSignatures<std::conditional_t<(std::is_same_v<Head, Kept> || ...),
                                          CompletionSignatures<Kept...>,
                                          CompletionSignatures<Kept..., Head>>,
                       CompletionSignatures<Tail...>, Rest...> {};

template <typename... Lists>
using ConcatUniqueSignatures =
    typename UniqueSignatures<CompletionSignatures<>, Lists...>::Type;

template <typename Tag, typename Signature>
struct SelectSignature {
  using Type = CompletionSignatures<>;
};

template <typename Tag, typename... Args>
struct SelectSignature<Tag, Tag(Args...)> {
  using Type = CompletionSignatures<Tag(Args...)>;
};

template <typename Tag, typename... Signatures>
auto select_signatures(CompletionSignatures<Signatures...>)
    -> ConcatUniqueSignatures<
        typename SelectSignature<Tag, Signatures>::Type...>;

template <typename Signatures>
using ExtractValueSignatures =
    decltype(select_signatures<set_value_t>(Signatures{}));

template <typename Signatures>
using ExtractErrorSignatures =
    decltype(select_signatures<set_error_t>(Signatures{}));

template <typename Signatures>
using ExtractStoppedSignatures =
    decltype(select_signatures<set_stopped_t>(Signatures{}));

template <typename Signatures>
using HasStoppedSignature = std::is_same<ExtractStoppedSignatures<Signatures>,
                                         CompletionSignatures<set_stopped_t()>>;

template <bool Include>
using ExceptionSignatureIf =
    std::conditional_t<Include,
                       CompletionSignatures<set_error_t(std::exception_ptr)>,
                       CompletionSignatures<>>;

template <typename... Args, typename... Rest>
auto first_value_tuple(CompletionSignatures<set_value_t(Args...), Rest...>)
    -> std::tuple<Args...>;

auto first_value_tuple(CompletionSignatures<>) -> std::tuple<>;

template <typename Signatures>
using FirstValueTuple =
    decltype(first_value_tuple(ExtractValueSignatures<Signatures>{}));

template <typename Signature, typename... Signatures>
constexpr bool has_signature(CompletionSignatures<Signatures...>) noexcept {
  return (std::is_same_v<Signature, Signatures> || ...);
}

template <typename... Args>
inline constexpr bool kNothrowDecayStore =
    (std::is_nothrow_constructible_v<std::decay_t<Args>, Args&&> && ...);

template <typename Arg>
struct StoredArg {
  using Value = std::remove_cvref_t<Arg>;

  template <typename Input>
    requires std::is_constructible_v<Value, Input&&>
  explicit StoredArg(Input&& input) noexcept(
      std::is_nothrow_constructible_v<Value, Input&&>)
      : value(std::forward<Input>(input)) {}

  Value& borrow() noexcept { return value; }

  Value value;
};

template <typename T>
struct StoredArg<T&> {
  explicit StoredArg(T& arg) noexcept : ptr(std::addressof(arg)) {}

  T& borrow() noexcept { return *ptr; }

  // The sender must keep the referent alive through downstream completion.
  T* ptr;
};

template <typename T, size_t Size>
struct StoredArg<T (&&)[Size]> {
  using Array = std::remove_cv_t<T>[Size];
  using Leaf = std::remove_all_extents_t<T>;
  using Element = std::remove_cv_t<Leaf>;

  explicit StoredArg(T (&&arg)[Size]) noexcept(
      std::is_nothrow_constructible_v<Element, Leaf&&>)
      : StoredArg(
            arg, std::make_index_sequence<sizeof(Array) / sizeof(Element)>{}) {}

  Array& borrow() noexcept { return elems; }

  Array elems;

 private:
  template <size_t Index, typename Row>
  static Leaf&& element_at(Row& row) noexcept {
    using Item = std::remove_extent_t<Row>;
    if constexpr (std::is_array_v<Item>) {
      constexpr size_t kStride = sizeof(Item) / sizeof(Element);
      return element_at<Index % kStride>(row[Index / kStride]);
    } else {
      return static_cast<Leaf&&>(row[Index]);
    }
  }

  template <size_t... Indices>
  StoredArg(T (&arg)[Size], std::index_sequence<Indices...>) noexcept(
      std::is_nothrow_constructible_v<Element, Leaf&&>)
      : elems{Element(element_at<Indices>(arg))...} {}
};

template <typename Arg>
inline constexpr bool kNothrowStoreArg =
    std::is_nothrow_constructible_v<StoredArg<Arg>, Arg>;

template <typename Signature>
inline constexpr bool kNothrowStore = false;

template <typename Tag, typename... Args>
inline constexpr bool kNothrowStore<Tag(Args...)> =
    (kNothrowStoreArg<Args&&> && ...);

template <typename... Signatures>
constexpr bool nothrow_store(CompletionSignatures<Signatures...>) noexcept {
  return (kNothrowStore<Signatures> && ...);
}

template <typename Tag, typename... Args>
struct StoredCompletion {
  std::tuple<StoredArg<Args>...> args;

  template <typename... Inputs>
    requires(std::is_constructible_v<StoredArg<Args>, Inputs&&> && ...)
  explicit StoredCompletion(Inputs&&... values) noexcept(
      (std::is_nothrow_constructible_v<StoredArg<Args>, Inputs&&> && ...))
      : args(std::forward<Inputs>(values)...) {}

  template <typename Fn>
  void apply_lvalues(Fn&& fn) {
    std::apply(
        [&fn](auto&... values) {
          std::invoke(std::forward<Fn>(fn), values.borrow()...);
        },
        args);
  }

  template <typename Receiver>
  void deliver(Receiver& receiver) noexcept {
    if constexpr (std::is_same_v<Tag, set_stopped_t>) {
      execution::set_stopped(std::move(receiver));
    } else {
      apply_lvalues([&receiver](auto&... values) {
        if constexpr (std::is_same_v<Tag, set_value_t>) {
          execution::set_value(std::move(receiver),
                               static_cast<Args>(values)...);
        } else {
          execution::set_error(std::move(receiver),
                               static_cast<Args>(values)...);
        }
      });
    }
  }
};

template <typename Signature>
struct CompletionStorage;

template <typename Tag, typename... Args>
struct CompletionStorage<Tag(Args...)> {
  using Type = StoredCompletion<Tag, Args&&...>;
};

template <typename Signature>
using CompletionStorageFor = typename CompletionStorage<Signature>::Type;

template <typename... Alternatives>
auto completion_variant(CompletionSignatures<Alternatives...>)
    -> std::variant<std::monostate, Alternatives...>;

template <template <typename> typename Alternative, typename... Signatures>
auto completion_storage(CompletionSignatures<Signatures...>)
    -> decltype(completion_variant(
        ConcatUniqueSignatures<
            CompletionSignatures<Alternative<Signatures>>...>{}));

template <typename Signatures>
using StoredCompletions =
    decltype(completion_storage<CompletionStorageFor>(Signatures{}));

template <typename Storage, typename Receiver>
void deliver_completion(Storage& storage, Receiver& receiver) noexcept {
  std::visit(
      [&receiver](auto& completion) {
        if constexpr (!std::is_same_v<std::decay_t<decltype(completion)>,
                                      std::monostate>) {
          completion.deliver(receiver);
        }
      },
      storage);
}

template <typename Receiver, typename Store>
bool try_store(Receiver& receiver, Store&& store) noexcept {
  if constexpr (std::is_nothrow_invocable_v<Store>) {
    std::forward<Store>(store)();
  } else {
    try {
      std::forward<Store>(store)();
    } catch (...) {
      execution::set_error(std::move(receiver), std::current_exception());
      return false;
    }
  }
  return true;
}

template <typename Scheduler>
struct CompletionEnv {
  Scheduler scheduler;

  auto get_completion_scheduler() const noexcept { return scheduler; }
};

template <typename Env>
const void* get_sync_wait_origin_pool(const Env& env) noexcept {
  if constexpr (requires { env.get_sync_wait_origin_pool(); }) {
    return env.get_sync_wait_origin_pool();
  } else {
    return nullptr;
  }
}

struct SyncWaitEnv {
  std::stop_token token;
  const void* origin_pool{nullptr};

  auto get_stop_token() const noexcept { return token; }
  const void* get_sync_wait_origin_pool() const noexcept { return origin_pool; }
};

template <typename Env, typename Token>
struct StopEnv {
  Env base;
  Token token;

  auto get_stop_token() const noexcept { return token; }

  const void* get_sync_wait_origin_pool() const noexcept {
    return detail::get_sync_wait_origin_pool(base);
  }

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

  const void* get_sync_wait_origin_pool() const noexcept {
    return detail::get_sync_wait_origin_pool(base);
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

  ScheduleOp(Pool* pool, Receiver receiver) noexcept(
      std::is_nothrow_move_constructible_v<Receiver>)
      : pool_(pool), receiver_(std::move(receiver)) {}

  void start() noexcept {
    if (pool_ == nullptr || detail::stop_requested(receiver_)) {
      execution::set_stopped(std::move(receiver_));
      return;
    }
    execute = &ScheduleOp::run_impl;
    if constexpr (requires {
                    pool_->enqueue_continuation(this);
                    pool_->pool_identity();
                  }) {
      if (theta::detail::is_in_pool(pool_) ||
          detail::get_sync_wait_origin_pool(execution::get_env(receiver_)) ==
              pool_->pool_identity()) {
        pool_->enqueue_continuation(this);
        return;
      }
    }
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
  using completion_signatures =
      CompletionSignatures<set_value_t(), set_stopped_t()>;

  explicit ScheduleSender(Pool* pool) noexcept : pool_(pool) {}

  auto get_env() const noexcept {
    return detail::CompletionEnv{PoolScheduler<Pool>{pool_}};
  }

  template <typename Receiver>
  auto connect(Receiver receiver) const
      noexcept(std::is_nothrow_move_constructible_v<Receiver>) {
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

template <typename Sender>
using CompletionScheduler = decltype(execution::get_completion_scheduler(
    execution::get_env(std::declval<const Sender&>())));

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
  auto connect(Receiver receiver) && noexcept(
      std::is_nothrow_move_constructible_v<Receiver> &&
      std::is_nothrow_move_constructible_v<value_tuple>) {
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

template <typename Fn, typename Signature>
struct ThenValue;

template <typename Fn, typename... Args>
struct ThenValue<Fn, set_value_t(Args...)> {
  using Result = std::invoke_result_t<Fn, Args...>;
  using Values = std::conditional_t<std::is_void_v<Result>, std::tuple<>,
                                    std::tuple<Result>>;
  using Signatures = SignaturesFor<Values>;
  static constexpr bool kNothrow = std::is_nothrow_invocable_v<Fn, Args...>;
};

template <typename Fn, typename Source, typename... Values>
auto then_signatures(Source, CompletionSignatures<Values...>)
    -> ConcatUniqueSignatures<
        typename ThenValue<Fn, Values>::Signatures...,
        ExtractErrorSignatures<Source>,
        ExceptionSignatureIf<(!ThenValue<Fn, Values>::kNothrow || ...)>,
        ExtractStoppedSignatures<Source>>;

template <typename Sender, typename Fn>
struct ThenSender {
  using sender_concept = sender_t;
  using Source = SenderSignatures<Sender>;
  using completion_signatures =
      decltype(then_signatures<Fn>(Source{}, ExtractValueSignatures<Source>{}));
  using value_tuple = FirstValueTuple<completion_signatures>;

  Sender sender;
  Fn fn;

  decltype(auto) get_env() const noexcept { return execution::get_env(sender); }

  template <typename Receiver>
  auto connect(Receiver receiver) && noexcept(noexcept(execution::connect(
      std::move(sender),
      ThenReceiver<Receiver, Fn>{std::move(receiver), std::move(fn)}))) {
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

struct SignatureReceiver {
  using receiver_concept = receiver_t;

  template <typename... Values>
  void set_value(Values&&...) noexcept {}

  template <typename Error>
  void set_error(Error&&) noexcept {}

  void set_stopped() noexcept {}
};

template <typename Env>
struct SignatureEnvReceiver : SignatureReceiver {
  void* op{nullptr};

  Env get_env() const noexcept { return {}; }
};

template <typename Sender>
using LetValueProbeScheduler = decltype(bound_scheduler(
    std::declval<const Sender&>(), std::declval<const SignatureReceiver&>()));

template <typename Fn, typename Signature>
struct LetValueChild;

template <typename Fn, typename... Args>
struct LetValueChild<Fn, set_value_t(Args...)> {
  using Sender = std::invoke_result_t<Fn, std::decay_t<Args>&...>;
  using Signatures = SenderSignatures<Sender>;

  template <typename Receiver>
  static constexpr bool kNothrow =
      kNothrowDecayStore<Args...> &&
      std::is_nothrow_invocable_v<Fn, std::decay_t<Args>&...> &&
      noexcept(
          execution::connect(std::declval<Sender>(), std::declval<Receiver>()));
};

template <typename Scheduler, typename Token>
using LetValueProbeReceiver =
    SignatureEnvReceiver<ScheduledEnv<StopEnv<empty_env, Token>, Scheduler>>;

template <typename Fn, typename Scheduler, typename Value>
inline constexpr bool kNothrowLetValue =
    LetValueChild<Fn, Value>::template kNothrow<SignatureReceiver> &&
    LetValueChild<Fn, Value>::template kNothrow<
        LetValueProbeReceiver<Scheduler, NeverStopToken>> &&
    LetValueChild<Fn, Value>::template kNothrow<
        LetValueProbeReceiver<Scheduler, std::stop_token>>;

template <typename Sender, typename Fn, typename... Values>
auto let_value_signatures(CompletionSignatures<Values...>)
    -> ConcatUniqueSignatures<
        typename LetValueChild<Fn, Values>::Signatures...,
        ExtractErrorSignatures<SenderSignatures<Sender>>,
        ExtractStoppedSignatures<SenderSignatures<Sender>>,
        ExceptionSignatureIf<
            (!kNothrowLetValue<Fn, LetValueProbeScheduler<Sender>, Values> ||
             ...)>>;

template <typename Sender, typename Fn>
using LetValueSignatures = decltype(let_value_signatures<Sender, Fn>(
    ExtractValueSignatures<SenderSignatures<Sender>>{}));

template <typename Fn, typename Receiver, typename Signature>
struct LetValueState;

template <typename Fn, typename Receiver, typename... Args>
struct LetValueState<Fn, Receiver, set_value_t(Args...)> : private Immovable {
  using Child = LetValueChild<Fn, set_value_t(Args...)>;
  using Op = decltype(execution::connect(std::declval<typename Child::Sender>(),
                                         std::declval<Receiver>()));

  std::tuple<std::decay_t<Args>...> values;
  Op op;

  LetValueState(Fn&& fn, Receiver receiver,
                Args... args) noexcept(Child::template kNothrow<Receiver>)
      : values(std::forward<Args>(args)...),
        op(std::apply(
            [&fn, &receiver](auto&... borrowed) {
              return execution::connect(std::invoke(std::move(fn), borrowed...),
                                        std::move(receiver));
            },
            values)) {}
};

template <typename Fn, typename Receiver, typename Signature>
struct LetValueStorage;

template <typename Fn, typename Receiver, typename... Args>
struct LetValueStorage<Fn, Receiver, set_value_t(Args...)> {
  using Type = LetValueState<Fn, Receiver, set_value_t(Args&&...)>;
};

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
  template <typename Signature>
  using ChildState =
      typename LetValueStorage<Fn, ChildReceiver, Signature>::Type;

  using Values = ExtractValueSignatures<SenderSignatures<Sender>>;
  using Children = decltype(completion_storage<ChildState>(Values{}));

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
  template <typename... Args>
  void launch(Args&&... args) noexcept {
    using Signature = set_value_t(Args && ...);
    using State = ChildState<Signature>;
    using Child = LetValueChild<Fn, Signature>;
    static_assert(
        Child::template kNothrow<ChildReceiver> ||
            has_signature<set_error_t(std::exception_ptr)>(
                LetValueSignatures<Sender, Fn>{}),
        "let_value child connect can throw with the downstream receiver "
        "environment, but the sender does not advertise exception_ptr");
    const bool stored = try_store(
        receiver_, [&]() noexcept(Child::template kNothrow<ChildReceiver>) {
          children_.template emplace<State>(std::move(fn_),
                                            ChildReceiver{{this}},
                                            std::forward<Args>(args)...);
        });
    if (stored) execution::start(std::get<State>(children_).op);
  }

  Receiver receiver_;
  Fn fn_;
  [[no_unique_address]] Scheduler scheduler_;
  Children children_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Fn>
struct LetValueSender {
  using sender_concept = sender_t;
  using completion_signatures = LetValueSignatures<Sender, Fn>;
  using value_tuple = FirstValueTuple<completion_signatures>;

  Sender sender;
  Fn fn;

  empty_env get_env() const noexcept { return {}; }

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
      this->op->template handoff<set_value_t>(std::forward<Values>(values)...);
    }

    template <typename Error>
    void set_error(Error&& error) noexcept {
      this->op->template handoff<set_error_t>(std::forward<Error>(error));
    }

    void set_stopped() noexcept { this->op->template handoff<set_stopped_t>(); }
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
  template <typename Tag, typename... Args>
  void handoff(Args&&... args) noexcept {
    using Completion = StoredCompletion<Tag, Args&&...>;
    const bool stored =
        try_store(receiver_, [&]() noexcept(kNothrowStore<Tag(Args && ...)>) {
          completion_.template emplace<Completion>(std::forward<Args>(args)...);
        });
    if (stored) execution::start(target_);
  }

  void deliver() noexcept { deliver_completion(completion_, receiver_); }

  Receiver receiver_;
  StoredCompletions<SenderSignatures<Sender>> completion_;
  TargetOp target_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Scheduler>
struct ContinuesOnSender {
  using sender_concept = sender_t;
  using Source = SenderSignatures<Sender>;
  using Target = SenderSignatures<decltype(execution::schedule(
      std::declval<const Scheduler&>()))>;
  using completion_signatures = ConcatUniqueSignatures<
      ExtractValueSignatures<Source>, ExtractErrorSignatures<Source>,
      ExtractErrorSignatures<Target>,
      ExceptionSignatureIf<!nothrow_store(Source{})>,
      std::conditional_t<HasStoppedSignature<Source>::value ||
                             HasStoppedSignature<Target>::value,
                         CompletionSignatures<set_stopped_t()>,
                         CompletionSignatures<>>>;
  using value_tuple = FirstValueTuple<completion_signatures>;

  Sender sender;
  Scheduler scheduler;

  auto get_env() const noexcept { return CompletionEnv{scheduler}; }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    return ContinuesOnOp<Sender, Scheduler, Receiver>(
        std::move(sender), scheduler, std::move(receiver));
  }
};

template <typename Fn, typename Signature>
inline constexpr bool kNothrowBulkFunction = false;

template <typename Fn, typename... Args>
inline constexpr bool kNothrowBulkFunction<Fn, set_value_t(Args...)> =
    std::is_nothrow_invocable_v<
        Fn&, size_t, decltype(std::declval<StoredArg<Args&&>&>().borrow())...>;

template <typename Fn, typename... Values>
constexpr bool bulk_function_nothrow(CompletionSignatures<Values...>) noexcept {
  return (kNothrowBulkFunction<Fn, Values> && ...);
}

template <typename Scheduler>
inline constexpr bool kIsCustomBulkScheduler =
    !std::is_same_v<Scheduler, NoScheduler> && !kIsPoolScheduler<Scheduler> &&
    requires(const Scheduler& scheduler) { execution::schedule(scheduler); };

template <typename Op>
struct BulkTileOpBox {
  template <typename Factory>
  explicit BulkTileOpBox(Factory&& factory) noexcept(
      std::is_nothrow_invocable_v<Factory>)
      : op(std::forward<Factory>(factory)()) {}

  Op op;
};

template <typename T, typename From>
inline constexpr bool kNothrowCopyIfSupported =
    !std::is_constructible_v<T, From> ||
    std::is_nothrow_constructible_v<T, From>;

template <typename Arg>
consteval bool nothrow_bulk_tile_error() {
  if constexpr (std::is_lvalue_reference_v<Arg>) {
    return true;
  } else {
    using Value = std::remove_cvref_t<Arg>;
    return kNothrowStoreArg<Arg&&> && kNothrowCopyIfSupported<Value, Value&> &&
           kNothrowCopyIfSupported<Value, const Value&> &&
           kNothrowCopyIfSupported<Value, const Value&&> &&
           kNothrowCopyIfSupported<Value, volatile Value&> &&
           kNothrowCopyIfSupported<Value, volatile Value&&> &&
           kNothrowCopyIfSupported<Value, const volatile Value&> &&
           kNothrowCopyIfSupported<Value, const volatile Value&&>;
  }
}

template <typename... Args>
consteval bool nothrow_bulk_tile_errors(
    CompletionSignatures<set_error_t(Args)...>) {
  return (nothrow_bulk_tile_error<Args>() && ...);
}

template <typename Env>
struct BulkTileProbeReceiver : SignatureEnvReceiver<Env> {
  size_t tile_index{0};
};

template <typename Scheduler, bool = kIsCustomBulkScheduler<Scheduler>>
struct BulkSchedule {
  using Errors = CompletionSignatures<>;
  static constexpr bool kNothrowSetup = true;
  static constexpr bool kNothrowErrorStore = true;

  template <typename, size_t>
  using TileStorage = std::monostate;
};

template <typename Scheduler>
struct BulkSchedule<Scheduler, true> {
  using Sender =
      decltype(execution::schedule(std::declval<const Scheduler&>()));
  using Errors = ExtractErrorSignatures<SenderSignatures<Sender>>;

  template <typename Receiver>
  static constexpr bool kNothrowConnect = noexcept(
      execution::connect(std::declval<Sender>(), std::declval<Receiver>()));

  static constexpr bool kNothrowSetup =
      noexcept(execution::schedule(std::declval<const Scheduler&>())) &&
      kNothrowConnect<BulkTileProbeReceiver<empty_env>> &&
      kNothrowConnect<
          BulkTileProbeReceiver<StopEnv<empty_env, NeverStopToken>>> &&
      kNothrowConnect<
          BulkTileProbeReceiver<StopEnv<empty_env, std::stop_token>>> &&
      kNothrowConnect<BulkTileProbeReceiver<SyncWaitEnv>>;
  static constexpr bool kNothrowErrorStore = nothrow_bulk_tile_errors(Errors{});

  template <typename Receiver>
  using TileOp = decltype(execution::connect(std::declval<Sender>(),
                                             std::declval<Receiver>()));

  template <typename Receiver, size_t Size>
  using TileStorage =
      std::array<std::optional<BulkTileOpBox<TileOp<Receiver>>>, Size>;
};

template <typename Scheduler>
inline constexpr bool kNothrowCustomSchedule =
    BulkSchedule<Scheduler>::kNothrowSetup;

template <typename Fn, typename Values, typename Scheduler>
using BulkTileErrors = ConcatUniqueSignatures<
    typename BulkSchedule<Scheduler>::Errors,
    ExceptionSignatureIf<!bulk_function_nothrow<Fn>(Values{}) ||
                         !BulkSchedule<Scheduler>::kNothrowErrorStore>>;

template <typename Source, typename Fn, typename Scheduler,
          typename Values = ExtractValueSignatures<Source>>
using BulkSignatures = ConcatUniqueSignatures<
    Values, ExtractErrorSignatures<Source>,
    BulkTileErrors<Fn, Values, Scheduler>,
    ExceptionSignatureIf<!nothrow_store(Values{}) ||
                         !kNothrowCustomSchedule<Scheduler>>,
    CompletionSignatures<set_stopped_t()>>;

template <typename Error, typename Signatures>
consteval auto bulk_tile_error_signature(Signatures) {
  using Value = std::remove_cvref_t<Error>;
  if constexpr (has_signature<set_error_t(Value)>(Signatures{})) {
    return std::type_identity<set_error_t(Value)>{};
  } else if constexpr (has_signature<set_error_t(Error&&)>(Signatures{})) {
    return std::type_identity<set_error_t(Error&&)>{};
  } else if constexpr (has_signature<set_error_t(Value&&)>(Signatures{})) {
    return std::type_identity<set_error_t(Value&&)>{};
  } else {
    static_assert(std::is_lvalue_reference_v<Error> &&
                      has_signature<set_error_t(const Value&)>(Signatures{}),
                  "bulk tile emitted an unadvertised error type");
    return std::type_identity<set_error_t(const Value&)>{};
  }
}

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
  using Source = SenderSignatures<Sender>;
  using Values = ExtractValueSignatures<Source>;
  using Schedule = BulkSchedule<Scheduler>;
  using Errors = BulkTileErrors<Fn, Values, Scheduler>;

  struct CustomTileReceiver {
    using receiver_concept = receiver_t;

    BulkOp* op;
    size_t tile_index;

    ReceiverEnv<Receiver> get_env() const noexcept {
      return execution::get_env(std::as_const(op->receiver_));
    }

    void set_value() noexcept {
      op->run_custom_tile(tile_index);
      op->release_ref();
    }

    template <typename Error>
    void set_error(Error&& error) noexcept {
      using Signature = typename decltype(bulk_tile_error_signature<Error>(
          typename Schedule::Errors{}))::type;
      op->template record_error<Signature>(std::forward<Error>(error));
      op->release_ref();
    }

    void set_stopped() noexcept {
      op->stopped_.store(true, std::memory_order_relaxed);
      op->release_ref();
    }
  };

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
        token_(execution::get_stop_token(
            execution::get_env(std::as_const(receiver_)))),
        upstream_(
            execution::connect(std::move(sender), UpstreamReceiver{{this}})) {}

  Receiver& receiver() noexcept { return receiver_; }
  void start() noexcept { execution::start(upstream_); }

 private:
  template <typename... Args>
  void launch(Args&&... args) noexcept {
    using Completion = StoredCompletion<set_value_t, Args&&...>;
    const bool stored = try_store(
        receiver_, [&]() noexcept(kNothrowStore<set_value_t(Args && ...)>) {
          values_.template emplace<Completion>(std::forward<Args>(args)...);
        });
    if (!stored) return;

    if (count_ != 0 && !token_.stop_requested()) {
      if constexpr (kIsPoolScheduler<Scheduler>) {
        if (auto* pool = scheduler_.pool()) {
          submit(std::max<size_t>(1, pool->num_threads()),
                 [pool](TaskNode* node) noexcept { pool->enqueue_task(node); });
          return;
        }
      } else if constexpr (kIsCustomBulkScheduler<Scheduler>) {
        submit_custom();
        return;
      }

      const auto& ctx = theta::detail::current_worker_context();
      if (ctx.pool != nullptr && ctx.enqueue_on_pool != nullptr &&
          ctx.pool_concurrency > 1) {
        submit(ctx.pool_concurrency,
               [pool = ctx.pool, enqueue = ctx.enqueue_on_pool](
                   TaskNode* node) noexcept { enqueue(pool, node); });
        return;
      }
    }
    run_range(0, count_);
    complete();
  }

  void submit_custom() noexcept {
    constexpr bool kNothrowSetup =
        noexcept(execution::schedule(std::declval<const Scheduler&>())) &&
        Schedule::template kNothrowConnect<CustomTileReceiver>;
    static_assert(
        kNothrowSetup || has_signature<set_error_t(std::exception_ptr)>(
                             BulkSignatures<Source, Fn, Scheduler>{}),
        "bulk tile setup can throw with the downstream receiver environment, "
        "but the sender does not advertise exception_ptr");
    const size_t num_tiles = std::min(count_, kInlineTiles);
    const bool stored = try_store(receiver_, [&]() noexcept(kNothrowSetup) {
      for (size_t i = 0; i < num_tiles; ++i) {
        custom_tiles_[i].emplace([this, i]() noexcept(kNothrowSetup) {
          return execution::connect(
              execution::schedule(std::as_const(scheduler_)),
              CustomTileReceiver{this, i});
        });
      }
    });
    if (!stored) return;

    // Synchronous tile completions must leave the state alive through start.
    remaining_refs_.store(num_tiles + 1, std::memory_order_relaxed);
    for (size_t i = 0; i < num_tiles; ++i) {
      execution::start(custom_tiles_[i]->op);
    }
    release_ref();
  }

  void run_custom_tile(size_t index) noexcept {
    const size_t num_tiles = std::min(count_, kInlineTiles);
    const size_t width = count_ / num_tiles;
    const size_t extra = count_ % num_tiles;
    const size_t first = index * width + std::min(index, extra);
    run_range(first, first + width + static_cast<size_t>(index < extra));
  }

  template <typename Enqueue>
  void submit(size_t concurrency, Enqueue enqueue) noexcept {
    const size_t limit =
        concurrency > kMaxTiles / 4 ? kMaxTiles : 4 * concurrency;
    size_t num_tiles = std::min(count_, limit);
    Tile* tiles = inline_tiles_.data();
    if (num_tiles > inline_tiles_.size()) {
      try {
        overflow_tiles_ = std::make_unique<Tile[]>(num_tiles);
        tiles = overflow_tiles_.get();
      } catch (const std::bad_alloc&) {
        num_tiles = inline_tiles_.size();
      }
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
      enqueue(&tiles[i]);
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

  template <typename... Args>
  void invoke_range(size_t first, size_t last, Args&... args) {
    for (size_t index = first; index < last; ++index) {
      if (stopped_.load(std::memory_order_relaxed) || token_.stop_requested()) {
        return;
      }
      std::invoke(fn_, size_t{index}, args...);
    }
  }

  void run_range(size_t first, size_t last) noexcept {
    std::visit(
        [this, first, last](auto& completion) {
          if constexpr (!std::is_same_v<std::decay_t<decltype(completion)>,
                                        std::monostate>) {
            completion.apply_lvalues([this, first, last](auto&... args) {
              if constexpr (std::is_nothrow_invocable_v<Fn&, size_t,
                                                        decltype(args)...>) {
                invoke_range(first, last, args...);
              } else {
                try {
                  invoke_range(first, last, args...);
                } catch (...) {
                  record_error<set_error_t(std::exception_ptr)>(
                      std::current_exception());
                }
              }
            });
          }
        },
        values_);
  }

  template <typename Signature, typename Error>
  void record_error(Error&& error) noexcept {
    using Completion = CompletionStorageFor<Signature>;
    const std::lock_guard lock(error_mutex_);
    if (error_.index() != 0) return;

    if constexpr (std::is_nothrow_constructible_v<Completion, Error&&>) {
      error_.template emplace<Completion>(std::forward<Error>(error));
    } else {
      static_assert(std::is_constructible_v<Completion, Error&&>,
                    "bulk cannot store the advertised tile error");
      using Exception = CompletionStorageFor<set_error_t(std::exception_ptr)>;
      try {
        error_.template emplace<Completion>(std::forward<Error>(error));
      } catch (...) {
        error_.template emplace<Exception>(std::current_exception());
      }
    }
    stopped_.store(true, std::memory_order_relaxed);
  }

  void release_ref() noexcept {
    if (remaining_refs_.fetch_sub(1, std::memory_order_acq_rel) == 1)
      complete();
  }

  void complete() noexcept {
    if (error_.index() != 0) {
      deliver_completion(error_, receiver_);
      return;
    }
    if (stopped_.load(std::memory_order_relaxed) || token_.stop_requested()) {
      execution::set_stopped(std::move(receiver_));
    } else {
      deliver_completion(values_, receiver_);
    }
  }

  Receiver receiver_;
  Fn fn_;
  [[no_unique_address]] Scheduler scheduler_;
  size_t count_;
  Token token_;
  StoredCompletions<Values> values_;
  std::array<Tile, kInlineTiles> inline_tiles_{};
  std::unique_ptr<Tile[]> overflow_tiles_;
  [[no_unique_address]]
  typename Schedule::template TileStorage<CustomTileReceiver, kInlineTiles>
      custom_tiles_{};
  std::atomic<size_t> remaining_refs_{0};
  std::atomic<bool> stopped_{false};
  theta::Mutex error_mutex_;
  StoredCompletions<Errors> error_;
  UpstreamOp upstream_;
};

template <typename Sender, typename Fn>
struct BulkSender {
  using sender_concept = sender_t;
  using Source = SenderSignatures<Sender>;
  using Scheduler = CompletionScheduler<Sender>;
  using completion_signatures = BulkSignatures<Source, Fn, Scheduler>;
  using value_tuple = FirstValueTuple<completion_signatures>;

  Sender sender;
  size_t count;
  Fn fn;

  decltype(auto) get_env() const noexcept { return execution::get_env(sender); }

  template <typename Receiver>
  auto connect(Receiver receiver) && {
    auto scheduler =
        execution::get_completion_scheduler(execution::get_env(sender));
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

template <size_t Index, typename Op>
struct WhenAllChildSlot {
  Op op;
  unsigned char non_empty_padding{0};

  template <typename Senders, typename MakeReceiver>
  WhenAllChildSlot(Senders& senders, MakeReceiver& make_receiver)
      : op(execution::connect(
            std::move(std::get<Index>(senders)),
            make_receiver(std::integral_constant<size_t, Index>{}))) {}
};

template <typename Indices, typename... Ops>
struct WhenAllChildStorage;

template <size_t... Indices, typename... Ops>
struct WhenAllChildStorage<std::index_sequence<Indices...>, Ops...>
    : WhenAllChildSlot<Indices, Ops>... {
  template <typename Senders, typename MakeReceiver>
  explicit WhenAllChildStorage([[maybe_unused]] Senders& senders,
                               [[maybe_unused]] MakeReceiver make_receiver)
      : WhenAllChildSlot<Indices, Ops>(senders, make_receiver)... {}

  void start() noexcept {
    (execution::start(static_cast<WhenAllChildSlot<Indices, Ops>&>(*this).op),
     ...);
  }
};

template <typename... Left, typename... Right>
auto join_value_packs(set_value_t (*)(Left...), set_value_t (*)(Right...))
    -> CompletionSignatures<set_value_t(std::decay_t<Left>...,
                                        std::decay_t<Right>...)>;

template <typename Left, typename... Right>
using JoinRightValuePacks = ConcatUniqueSignatures<decltype(join_value_packs(
    static_cast<Left*>(nullptr), static_cast<Right*>(nullptr)))...>;

template <typename... Left, typename... Right>
auto join_value_lists(CompletionSignatures<Left...>,
                      CompletionSignatures<Right...>)
    -> ConcatUniqueSignatures<JoinRightValuePacks<Left, Right...>...>;

template <typename... Senders>
struct WhenAllValues;

template <>
struct WhenAllValues<> {
  using Type = CompletionSignatures<set_value_t()>;
};

template <typename Sender, typename... Rest>
struct WhenAllValues<Sender, Rest...> {
  using Type = decltype(join_value_lists(
      ExtractValueSignatures<SenderSignatures<Sender>>{},
      typename WhenAllValues<Rest...>::Type{}));
};

template <typename Signature>
struct WhenAllValueStorage;

template <typename... Args>
struct WhenAllValueStorage<set_value_t(Args...)> {
  using Type = std::tuple<std::decay_t<Args>...>;
};

template <typename Signature>
using WhenAllValueStorageFor = typename WhenAllValueStorage<Signature>::Type;

template <typename Signature>
inline constexpr bool kNothrowWhenAllStore = kNothrowStore<Signature>;

template <typename... Args>
inline constexpr bool kNothrowWhenAllStore<set_value_t(Args...)> =
    kNothrowDecayStore<Args...>;

template <typename... Signatures>
constexpr bool nothrow_when_all_store(
    CompletionSignatures<Signatures...>) noexcept {
  return (kNothrowWhenAllStore<Signatures> && ...);
}

template <typename... Senders>
using WhenAllErrors = ConcatUniqueSignatures<
    ExtractErrorSignatures<SenderSignatures<Senders>>...,
    ExceptionSignatureIf<(
        !nothrow_when_all_store(SenderSignatures<Senders>{}) || ...)>>;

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
      owner->fail(std::forward<Error>(error));
    }

    void set_stopped() noexcept {
      owner->stop_source_.request_stop();
      owner->release_ref();
    }
  };

  using Children =
      WhenAllChildStorage<std::index_sequence<Indices...>,
                          decltype(execution::connect(
                              std::declval<Senders>(),
                              BranchReceiver<Indices>{nullptr}))...>;

 public:
  using operation_state_concept = operation_state_t;

  WhenAllOp(std::tuple<Senders...> senders, Receiver receiver)
      : receiver_(std::move(receiver)),
        children_(senders,
                  [this]<size_t Index>(std::integral_constant<size_t, Index>) {
                    return BranchReceiver<Index>{this};
                  }) {}

  void start() noexcept {
    auto token =
        execution::get_stop_token(execution::get_env(std::as_const(receiver_)));
    if (token.stop_requested()) {
      execution::set_stopped(std::move(receiver_));
      return;
    }
    callback_.emplace(token, CancelChildren{stop_source_});
    children_.start();
    release_ref();
  }

 private:
  template <size_t Index, typename... Values>
  void store_value(Values&&... values) noexcept {
    using Completion = WhenAllValueStorageFor<set_value_t(Values && ...)>;
    auto& storage = std::get<Index>(values_);
    if constexpr (kNothrowDecayStore<Values...>) {
      storage.template emplace<Completion>(std::forward<Values>(values)...);
    } else {
      try {
        storage.template emplace<Completion>(std::forward<Values>(values)...);
      } catch (...) {
        fail(std::current_exception());
        return;
      }
    }
    release_ref();
  }

  template <typename Error>
  void fail(Error&& error) noexcept {
    using Completion = StoredCompletion<set_error_t, Error&&>;
    {
      const std::lock_guard lock(error_mutex_);
      if (error_.index() == 0) {
        if constexpr (kNothrowStore<set_error_t(Error&&)>) {
          error_.template emplace<Completion>(std::forward<Error>(error));
        } else {
          try {
            error_.template emplace<Completion>(std::forward<Error>(error));
          } catch (...) {
            using Exception =
                StoredCompletion<set_error_t, std::exception_ptr&&>;
            error_.template emplace<Exception>(std::current_exception());
          }
        }
      }
    }
    stop_source_.request_stop();
    release_ref();
  }

  void deliver_values() noexcept {
    if constexpr (sizeof...(Senders) == 0) {
      execution::set_value(std::move(receiver_));
    } else {
      std::visit(
          [this](auto&... completions) {
            if constexpr ((!std::is_same_v<std::decay_t<decltype(completions)>,
                                           std::monostate> &&
                           ...)) {
              auto values = std::tuple_cat(
                  std::apply([](auto&... args) { return std::tie(args...); },
                             completions)...);
              std::apply(
                  [this](auto&... args) {
                    execution::set_value(std::move(receiver_),
                                         std::move(args)...);
                  },
                  values);
            }
          },
          std::get<Indices>(values_)...);
    }
  }

  void release_ref() noexcept {
    if (remaining_.fetch_sub(1, std::memory_order_acq_rel) != 1) return;

    if (error_.index() != 0) {
      deliver_completion(error_, receiver_);
    } else if (stop_source_.stop_requested()) {
      execution::set_stopped(std::move(receiver_));
    } else {
      deliver_values();
    }
  }

  Receiver receiver_;
  std::stop_source stop_source_;
  std::tuple<decltype(completion_storage<WhenAllValueStorageFor>(
      ExtractValueSignatures<SenderSignatures<Senders>>{}))...>
      values_;
  theta::Mutex error_mutex_;
  StoredCompletions<WhenAllErrors<Senders...>> error_;
  std::atomic<size_t> remaining_{sizeof...(Senders) + 1};
  Children children_;
  std::optional<typename StopCallbackFor<Token>::Type> callback_;
};

template <typename... Senders>
struct WhenAllSender {
  using sender_concept = sender_t;
  using completion_signatures =
      ConcatUniqueSignatures<typename WhenAllValues<Senders...>::Type,
                             WhenAllErrors<Senders...>,
                             CompletionSignatures<set_stopped_t()>>;
  using value_tuple = FirstValueTuple<completion_signatures>;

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
  const auto context = theta::detail::current_worker_context();
  const void* origin_pool = context.pool;
  auto op = execution::connect(
      std::forward<Sender>(sender),
      detail::SyncWaitReceiver<Value>{&state, {token, origin_pool}});
  execution::start(op);

  theta::detail::SyncWaiterNode waiter{&state.mutex, &state.cv, nullptr};
  std::unique_lock lock(state.mutex);
  const bool use_hook = !state.done && context.on_sync_wait_enter != nullptr;
  if (use_hook) {
    lock.unlock();
    if (context.register_sync_waiter != nullptr) {
      context.register_sync_waiter(context.hook_ctx, &waiter, true);
    }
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
  if (use_hook) {
    if (context.on_sync_wait_exit != nullptr) {
      context.on_sync_wait_exit(context.hook_ctx);
    }
    if (context.register_sync_waiter != nullptr) {
      context.register_sync_waiter(context.hook_ctx, &waiter, false);
    }
  }
  if (state.error) std::rethrow_exception(state.error);
  return std::move(state.value);
}

}  // namespace execution

namespace ex = execution;

}  // namespace theta
