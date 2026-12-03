// FILENAME: include/theta/thread_pool/detail/pi_support.hpp
#pragma once

#include <atomic>
#include <cstdint>

namespace theta::detail {

struct ThreadCriticalSectionSlot {
  std::atomic<uint32_t> depth{0};
};

inline thread_local ThreadCriticalSectionSlot local_critical_section_slot;
inline thread_local ThreadCriticalSectionSlot* worker_critical_section_slot =
    nullptr;

inline ThreadCriticalSectionSlot& current_critical_section_slot() noexcept {
  if (worker_critical_section_slot != nullptr) {
    return *worker_critical_section_slot;
  }
  return local_critical_section_slot;
}

class CriticalSectionRegistration {
 public:
  explicit CriticalSectionRegistration(ThreadCriticalSectionSlot& slot) noexcept
      : previous_(worker_critical_section_slot) {
    worker_critical_section_slot = &slot;
  }

  CriticalSectionRegistration(const CriticalSectionRegistration&) = delete;
  CriticalSectionRegistration& operator=(const CriticalSectionRegistration&) =
      delete;

  ~CriticalSectionRegistration() { worker_critical_section_slot = previous_; }

 private:
  ThreadCriticalSectionSlot* previous_;
};

int32_t current_tid() noexcept;
void register_expedited_membarrier() noexcept;
void issue_expedited_membarrier() noexcept;
bool can_reversibly_set_nice(int unfavored_nice) noexcept;
bool set_worker_nice(int32_t tid, int nice_val) noexcept;
uint32_t current_critical_section_depth() noexcept;
void enter_mutex_critical_section() noexcept;
void leave_mutex_critical_section() noexcept;

}  // namespace theta::detail

namespace theta {

class CriticalSectionScope {
 public:
  CriticalSectionScope() noexcept
      : slot_(&detail::current_critical_section_slot()) {
    const auto depth = slot_->depth.load(std::memory_order_relaxed);
    slot_->depth.store(depth + 1, std::memory_order_relaxed);
    std::atomic_signal_fence(std::memory_order_seq_cst);
    detail::enter_mutex_critical_section();
  }

  CriticalSectionScope(const CriticalSectionScope&) = delete;
  CriticalSectionScope& operator=(const CriticalSectionScope&) = delete;

  ~CriticalSectionScope() {
    detail::leave_mutex_critical_section();
    std::atomic_signal_fence(std::memory_order_seq_cst);
    const auto depth = slot_->depth.load(std::memory_order_relaxed);
    slot_->depth.store(depth - 1, std::memory_order_release);
  }

 private:
  detail::ThreadCriticalSectionSlot* slot_;
};

}  // namespace theta
