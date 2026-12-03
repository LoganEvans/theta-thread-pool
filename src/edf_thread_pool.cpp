// FILENAME: src/edf_thread_pool.cpp

#include "theta/thread_pool/edf_thread_pool.hpp"

namespace theta {

EdfThreadPool::EdfThreadPool(size_t num_threads) noexcept
    : num_threads_(num_threads == 0 ? 1 : num_threads) {}

}  // namespace theta
