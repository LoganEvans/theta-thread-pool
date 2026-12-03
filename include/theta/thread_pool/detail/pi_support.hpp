// FILENAME: include/theta/thread_pool/detail/pi_support.hpp
#pragma once

#include <cstdint>

namespace theta::detail {

inline uint32_t current_critical_section_depth() noexcept { return 0U; }

}  // namespace theta::detail
