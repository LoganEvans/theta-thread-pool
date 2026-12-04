// FILENAME: include/theta/thread_pool/detail/pi_support.hpp
#pragma once

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

namespace theta::detail {

inline constexpr int32_t kNoDeferredNice = std::numeric_limits<int32_t>::min();

// Lock-free per-worker state. Never add a mutex here: the scope ctor/dtor are
// noexcept and requesters hold no lock across membarrier or setpriority.
struct ThreadCriticalSectionSlot {
  std::atomic<uint32_t> depth{0};
  std::atomic<int32_t> deferred_nice{kNoDeferredNice};
  std::atomic<int32_t> bound_tid{0};
  std::atomic<uint64_t> bound_pi_token_raw{0};

  void bind_thread(int32_t tid, uint64_t pi_token_raw) noexcept {
    bound_tid.store(tid, std::memory_order_relaxed);
    bound_pi_token_raw.store(pi_token_raw, std::memory_order_release);
  }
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
bool membarrier_expedited_active() noexcept;
uint64_t register_worker_pi_thread() noexcept;
bool can_reversibly_set_nice(int unfavored_nice) noexcept;
bool set_worker_nice(int32_t tid, int nice_val,
                     uint64_t pi_token_raw = 0ULL) noexcept;
bool request_worker_nice(ThreadCriticalSectionSlot& slot, int32_t tid,
                         int nice_val, uint64_t pi_token_raw = 0ULL) noexcept;
void flush_deferred_slot_nice(ThreadCriticalSectionSlot& slot) noexcept;
uint32_t current_critical_section_depth() noexcept;
void enter_mutex_critical_section() noexcept;
void leave_mutex_critical_section() noexcept;
struct RetiredThreadBatch {
  RetiredThreadBatch* next{nullptr};
  std::vector<std::thread> threads;
};

void retire_worker_batch(std::unique_ptr<RetiredThreadBatch> batch) noexcept;
void reap_retired_worker_threads() noexcept;

}  // namespace theta::detail

namespace theta {

class CriticalSectionScope {
 public:
  CriticalSectionScope() noexcept
      : slot_(&detail::current_critical_section_slot()) {
    if (detail::membarrier_expedited_active()) {
      // Asymmetric Dekker: requesters pay for a membarrier IPI instead.
      const auto depth = slot_->depth.load(std::memory_order_relaxed);
      slot_->depth.store(depth + 1, std::memory_order_relaxed);
      std::atomic_signal_fence(std::memory_order_seq_cst);
    } else {
      slot_->depth.fetch_add(1, std::memory_order_seq_cst);
    }
    detail::enter_mutex_critical_section();
  }

  CriticalSectionScope(const CriticalSectionScope&) = delete;
  CriticalSectionScope& operator=(const CriticalSectionScope&) = delete;

  ~CriticalSectionScope() {
    detail::leave_mutex_critical_section();
    const auto depth = slot_->depth.load(std::memory_order_relaxed);
    if (depth > 1) {
      slot_->depth.store(depth - 1, std::memory_order_release);
    } else {
      slot_->depth.store(0, std::memory_order_seq_cst);
      if (slot_->deferred_nice.load(std::memory_order_acquire) !=
          detail::kNoDeferredNice) {
        detail::flush_deferred_slot_nice(*slot_);
      }
    }
  }

 private:
  detail::ThreadCriticalSectionSlot* slot_;
};

}  // namespace theta
