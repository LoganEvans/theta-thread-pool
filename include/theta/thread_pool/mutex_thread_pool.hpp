// FILENAME: include/theta/thread_pool/mutex_thread_pool.hpp
#pragma once

#include <cstddef>
#include <memory>
#include <thread>
#include <utility>

#include "theta/thread_pool/task_node.hpp"

namespace theta {

class MutexThreadPool {
 public:
  explicit MutexThreadPool(
      std::size_t num_threads = std::thread::hardware_concurrency());
  MutexThreadPool(const MutexThreadPool&) = delete;
  MutexThreadPool& operator=(const MutexThreadPool&) = delete;
  MutexThreadPool(MutexThreadPool&&) = delete;
  MutexThreadPool& operator=(MutexThreadPool&&) = delete;
  ~MutexThreadPool();

  std::size_t num_threads() const noexcept;
  const void* pool_identity() const noexcept { return state_.get(); }
  bool is_in_pool() const noexcept {
    return detail::is_in_pool(pool_identity());
  }

  ex::PoolScheduler<MutexThreadPool> scheduler() noexcept {
    return ex::PoolScheduler<MutexThreadPool>{this};
  }

  template <typename Fn>
  void post(Fn&& fn) {
    enqueue_external(detail::make_detached_task(std::forward<Fn>(fn)));
  }

  void enqueue_task(TaskNode* node) noexcept;
  void enqueue_continuation(TaskNode* node) noexcept;
  void request_stop() noexcept;
  void join() noexcept;

 private:
  void enqueue_external(TaskNode* node) noexcept;

  class State;
  std::shared_ptr<State> state_;
};

namespace detail {

inline bool is_in_pool(const MutexThreadPool* pool) noexcept {
  return pool != nullptr && pool->is_in_pool();
}

}  // namespace detail

}  // namespace theta
