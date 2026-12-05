// FILENAME: include/theta/thread_pool/mutex_thread_pool.hpp
#pragma once

#include <cstddef>

namespace theta {

class MutexThreadPool {
 public:
  explicit MutexThreadPool(std::size_t num_threads = 1) noexcept;
  std::size_t num_threads() const noexcept { return num_threads_; }

 private:
  std::size_t num_threads_;
};

}  // namespace theta
