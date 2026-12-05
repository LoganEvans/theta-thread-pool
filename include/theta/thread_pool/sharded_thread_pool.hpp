// FILENAME: include/theta/thread_pool/sharded_thread_pool.hpp
#pragma once

#include <cstddef>

namespace theta {

class ShardedThreadPool {
 public:
  explicit ShardedThreadPool(std::size_t num_threads = 1) noexcept;
  std::size_t num_threads() const noexcept { return num_threads_; }

 private:
  std::size_t num_threads_;
};

}  // namespace theta
