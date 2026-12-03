// FILENAME: include/theta/thread_pool/task_node.hpp
#pragma once

#include <cstdint>

namespace theta {

enum class TaskRunMode : uint8_t {
  kExecute = 0,
  kShutdownStop = 1,
};

struct TaskNode {
  using ExecuteFn = void (*)(TaskNode*, TaskRunMode) noexcept;
  ExecuteFn execute{nullptr};
  TaskNode* next{nullptr};
};

}  // namespace theta
