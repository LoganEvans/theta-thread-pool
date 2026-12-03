// FILENAME: src/fixed_thread_pool.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

namespace theta {

FixedThreadPool::FixedThreadPool(size_t num_threads) noexcept
    : num_threads_(num_threads == 0 ? 1 : num_threads) {}

}  // namespace theta
