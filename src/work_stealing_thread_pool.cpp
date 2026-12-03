// FILENAME: src/work_stealing_thread_pool.cpp

#include "theta/thread_pool/work_stealing_thread_pool.hpp"

namespace theta {

WorkStealingThreadPool::WorkStealingThreadPool(size_t num_threads) noexcept
    : num_threads_(num_threads == 0 ? 1 : num_threads) {}

}  // namespace theta
