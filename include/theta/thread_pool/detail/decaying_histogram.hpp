// FILENAME: include/theta/thread_pool/detail/decaying_histogram.hpp
#pragma once

#include <cstdint>

namespace theta::detail {

class DecayingLog2Histogram {
 public:
  constexpr DecayingLog2Histogram() noexcept = default;
};

}  // namespace theta::detail
