// FILENAME: src/mutex_thread_pool.cpp

#include "theta/thread_pool/mutex_thread_pool.hpp"

#include <cstddef>

namespace theta {

MutexThreadPool::MutexThreadPool(std::size_t num_threads) noexcept
    : num_threads_(num_threads == 0 ? 1 : num_threads) {}

}  // namespace theta
