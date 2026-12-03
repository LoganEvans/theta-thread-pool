// FILENAME: include/theta/thread_pool/throttling_thread_pool.hpp
#pragma once

#include <cstddef>

#include "theta/thread_pool/detail/decaying_histogram.hpp"
#include "theta/thread_pool/detail/pi_support.hpp"
#include "theta/thread_pool/task_node.hpp"

namespace theta {

class ThrottlingThreadPool {
 public:
  explicit ThrottlingThreadPool(size_t base_threads = 1) noexcept;
  size_t base_threads() const noexcept { return base_threads_; }

 private:
  size_t base_threads_{1};
};

}  // namespace theta
