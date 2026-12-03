// FILENAME: tests/work_stealing_thread_pool_test.cpp

#include "theta/thread_pool/work_stealing_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(WorkStealingThreadPoolScaffold, Constructs) {
  theta::WorkStealingThreadPool pool(2);
  EXPECT_EQ(pool.num_threads(), 2U);
}
