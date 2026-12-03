// FILENAME: benchmarks/thread_pool_bench.cpp

#include <benchmark/benchmark.h>

#include "theta/thread_pool.hpp"

namespace {

void BM_ScaffoldNoop(benchmark::State& state) {
  theta::FixedThreadPool pool(1);
  for (auto _ : state) {
    benchmark::DoNotOptimize(pool.num_threads());
  }
}

BENCHMARK(BM_ScaffoldNoop);

}  // namespace

BENCHMARK_MAIN();
