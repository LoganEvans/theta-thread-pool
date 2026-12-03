// FILENAME: include/theta/thread_pool/fixed_thread_pool.hpp
#pragma once

#include <cstddef>

#include "theta/thread_pool/task_node.hpp"

namespace theta {

class FixedThreadPool {
 public:
  explicit FixedThreadPool(size_t num_threads = 1) noexcept;
  size_t num_threads() const noexcept { return num_threads_; }

 private:
  size_t num_threads_{1};
};

}  // namespace theta
