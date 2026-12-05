// FILENAME: tests/sharded_thread_pool_test.cpp

#include "theta/thread_pool/sharded_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(ShardedThreadPoolScaffold, Constructs) {
  const theta::ShardedThreadPool default_pool;
  const theta::ShardedThreadPool zero_pool(0);
  const theta::ShardedThreadPool pool(2);

  EXPECT_EQ(default_pool.num_threads(), 1U);
  EXPECT_EQ(zero_pool.num_threads(), 1U);
  EXPECT_EQ(pool.num_threads(), 2U);
}
