// FILENAME: tests/fixed_thread_pool_test.cpp

#include "theta/thread_pool/fixed_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(FixedThreadPoolScaffold, Constructs) {
  theta::FixedThreadPool pool(2);
  EXPECT_EQ(pool.num_threads(), 2U);
}
