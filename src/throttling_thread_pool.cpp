// FILENAME: src/throttling_thread_pool.cpp

#include "theta/thread_pool/throttling_thread_pool.hpp"

namespace theta {

ThrottlingThreadPool::ThrottlingThreadPool(size_t base_threads) noexcept
    : base_threads_(base_threads == 0 ? 1 : base_threads) {}

}  // namespace theta
