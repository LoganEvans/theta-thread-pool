// FILENAME: tests/throttling_thread_pool_test.cpp

#include "theta/thread_pool/throttling_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(ThrottlingThreadPoolScaffold, Constructs) {
  theta::ThrottlingThreadPool pool(2);
  EXPECT_EQ(pool.base_threads(), 2U);
}
