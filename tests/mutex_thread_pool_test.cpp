// FILENAME: tests/mutex_thread_pool_test.cpp

#include "theta/thread_pool/mutex_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(MutexThreadPoolScaffold, Constructs) {
  const theta::MutexThreadPool default_pool;
  const theta::MutexThreadPool zero_pool(0);
  const theta::MutexThreadPool pool(2);

  EXPECT_EQ(default_pool.num_threads(), 1U);
  EXPECT_EQ(zero_pool.num_threads(), 1U);
  EXPECT_EQ(pool.num_threads(), 2U);
}
