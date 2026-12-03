// FILENAME: tests/edf_thread_pool_test.cpp

#include "theta/thread_pool/edf_thread_pool.hpp"

#include <gtest/gtest.h>

TEST(EdfThreadPoolScaffold, Constructs) {
  theta::EdfThreadPool pool(2);
  EXPECT_EQ(pool.num_threads(), 2U);
}
