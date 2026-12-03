// FILENAME: include/theta/thread_pool/detail/decaying_histogram.hpp
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <theta/arch.hpp>

namespace theta::detail {

class DecayingLog2Histogram {
 public:
  constexpr DecayingLog2Histogram() noexcept = default;

  static constexpr size_t bucket_for_ns(uint64_t ns) noexcept {
    return std::min(kBucketCount - 1, static_cast<size_t>(std::bit_width(ns)));
  }

  void record_ns(uint64_t duration_ns) noexcept {
    buckets_[bucket_for_ns(duration_ns)].fetch_add(1,
                                                   std::memory_order_relaxed);
  }

  void decay_half() noexcept {
    for (auto& bucket : buckets_) {
      auto count = bucket.load(std::memory_order_relaxed);
      while (count != 0 && !bucket.compare_exchange_weak(
                               count, count >> 1, std::memory_order_relaxed)) {
      }
    }
  }

  uint64_t quantile_ns(double q) const noexcept {
    std::array<uint64_t, kBucketCount> snapshot{};
    long double total = 0;
    for (size_t i = 0; i < snapshot.size(); ++i) {
      snapshot[i] = buckets_[i].load(std::memory_order_relaxed);
      total += static_cast<long double>(snapshot[i]);
    }
    if (total == 0) return 0;

    const double quantile = q > 0 ? std::min(q, 1.0) : 0.0;
    const long double rank =
        std::ceil(static_cast<long double>(quantile) * total);
    long double cumulative = 0;
    for (size_t i = 0; i < snapshot.size(); ++i) {
      if (snapshot[i] == 0) continue;
      const auto count = static_cast<long double>(snapshot[i]);
      if (rank <= cumulative + count) {
        if (i == 0) return 0;
        const uint64_t lower = uint64_t{1} << (i - 1);
        const uint64_t upper = uint64_t{1} << i;
        const long double fraction = (rank - cumulative) / count;
        const auto offset = static_cast<uint64_t>(
            fraction * static_cast<long double>(upper - lower));
        return std::min(lower + offset, upper - 1);
      }
      cumulative += count;
    }
    return 0;
  }

  uint64_t median_ns() const noexcept { return quantile_ns(0.5); }

  uint64_t sample_count() const noexcept {
    uint64_t total = 0;
    for (const auto& bucket : buckets_) {
      const auto count = bucket.load(std::memory_order_relaxed);
      if (count > std::numeric_limits<uint64_t>::max() - total) {
        return std::numeric_limits<uint64_t>::max();
      }
      total += count;
    }
    return total;
  }

  void clear() noexcept {
    for (auto& bucket : buckets_) bucket.store(0, std::memory_order_relaxed);
  }

 private:
  static constexpr size_t kBucketCount = 64;
  alignas(theta::arch::kCacheLineBytes)
      std::array<std::atomic<uint64_t>, kBucketCount> buckets_{};
};

}  // namespace theta::detail
