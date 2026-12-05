# FILENAME: CMakeLists.txt

cmake_minimum_required(VERSION 3.25)
project(
  theta-thread-pool
  VERSION 0.2.0
  LANGUAGES CXX)

set(_theta_active_nix_prefixes ${CMAKE_PREFIX_PATH})
if(NOT "$ENV{CMAKE_PREFIX_PATH}" STREQUAL "")
  string(REPLACE ":" ";" _theta_env_cmake_pfx "$ENV{CMAKE_PREFIX_PATH}")
  list(APPEND _theta_active_nix_prefixes ${_theta_env_cmake_pfx})
endif()
if(NOT "$ENV{NIX_CFLAGS_COMPILE}" STREQUAL "")
  string(REGEX MATCHALL "/nix/store/[^ \t;:]+" _theta_nix_inc_matches
               "$ENV{NIX_CFLAGS_COMPILE}")
  foreach(_m IN LISTS _theta_nix_inc_matches)
    string(REGEX REPLACE "^(/nix/store/[^/]+).*$" "\\1" _store_root "${_m}")
    list(APPEND _theta_active_nix_prefixes "${_store_root}")
  endforeach()
endif()
list(REMOVE_DUPLICATES _theta_active_nix_prefixes)

foreach(_dep_pkg IN ITEMS theta-cmake theta-queue theta-mutex)
  if(DEFINED ${_dep_pkg}_DIR AND "${${_dep_pkg}_DIR}" MATCHES "^/nix/store/")
    set(_in_active_prefix OFF)
    foreach(_pfx IN LISTS _theta_active_nix_prefixes)
      if(NOT "${_pfx}" STREQUAL "" AND "${${_dep_pkg}_DIR}" MATCHES
                                       "^${_pfx}(/|$)")
        set(_in_active_prefix ON)
      endif()
    endforeach()
    if(NOT _in_active_prefix AND _theta_active_nix_prefixes)
      unset(${_dep_pkg}_DIR CACHE)
    endif()
  endif()
endforeach()

find_package(theta-cmake CONFIG QUIET)
if(NOT theta-cmake_FOUND
   AND EXISTS
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-utils/cmake/ThetaBuild.cmake")
  include("${CMAKE_CURRENT_SOURCE_DIR}/../theta-utils/cmake/ThetaBuild.cmake")
endif()

theta_enable_strict_warnings()

find_package(Threads REQUIRED)
find_package(absl REQUIRED)

set(_theta_has_sanitizer OFF)
if(CMAKE_CXX_FLAGS MATCHES "-fsanitize"
   OR THETA_ENABLE_ASAN
   OR THETA_ENABLE_UBSAN
   OR THETA_ENABLE_TSAN
   OR THETA_ENABLE_MSAN)
  set(_theta_has_sanitizer ON)
endif()

if(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64")
  add_compile_options($<$<CONFIG:Release,RelWithDebInfo>:-O3>
                      -march=armv8.2-a+lse+rcpc+crc)
  if(NOT _theta_has_sanitizer)
    add_compile_options(-fomit-frame-pointer -fno-stack-protector)
  endif()
elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  add_compile_options($<$<CONFIG:Release,RelWithDebInfo>:-O3> -msse4.2 -mcx16
                      -mbranches-within-32B-boundaries)
  if(NOT _theta_has_sanitizer)
    add_compile_options(-fomit-frame-pointer -fno-stack-protector)
  endif()
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang"
     AND (THETA_ENABLE_LTO OR CMAKE_CXX_FLAGS MATCHES "-flto")
     AND CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    add_link_options(-Wl,-mllvm,--x86-branches-within-32B-boundaries)
  endif()
else()
  add_compile_options($<$<CONFIG:Release,RelWithDebInfo>:-O3>)
endif()

set(THETA_THREAD_POOL_FALLBACK_SRCS "")
set(THETA_THREAD_POOL_FALLBACK_INCLUDES "")

set(_theta_prefer_sibling_for_sanitizer "${_theta_has_sanitizer}")
if(CMAKE_CXX_FLAGS MATCHES "-flto|-fprofile"
   OR THETA_ENABLE_LTO
   OR THETA_PGO_GENERATE
   OR THETA_CSPGO_GENERATE
   OR NOT "${THETA_PGO_PROFILE}" STREQUAL "")
  set(_theta_prefer_sibling_for_sanitizer ON)
endif()

find_package(theta-queue CONFIG QUIET HINTS ${_theta_active_nix_prefixes})
set(THETA_THREAD_POOL_USES_PACKAGE_QUEUE "OFF")
set(THETA_QUEUE_PACKAGE_ROOT "")

if(theta-queue_FOUND
   AND TARGET theta::theta-queue
   AND NOT (_theta_prefer_sibling_for_sanitizer
            AND EXISTS
                "${CMAKE_CURRENT_SOURCE_DIR}/../theta-queue/src/queue.cpp"))
  set(THETA_THREAD_POOL_USES_PACKAGE_QUEUE "ON")
  get_filename_component(_theta_q_cmake_dir "${theta-queue_DIR}" ABSOLUTE)
  get_filename_component(THETA_QUEUE_PACKAGE_ROOT
                         "${_theta_q_cmake_dir}/../../.." ABSOLUTE)
elseif(EXISTS
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-queue/include/theta/queue.hpp")
  list(APPEND THETA_THREAD_POOL_FALLBACK_INCLUDES
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-queue/include")
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../theta-queue/src/queue.cpp")
    list(APPEND THETA_THREAD_POOL_FALLBACK_SRCS
         "${CMAKE_CURRENT_SOURCE_DIR}/../theta-queue/src/queue.cpp")
  endif()
else()
  message(
    FATAL_ERROR "Could not find theta-queue via find_package or ../theta-queue")
endif()

find_package(theta-mutex CONFIG QUIET HINTS ${_theta_active_nix_prefixes})
set(THETA_THREAD_POOL_USES_PACKAGE_MUTEX "OFF")
set(THETA_MUTEX_PACKAGE_ROOT "")

if(theta-mutex_FOUND
   AND TARGET theta::theta-mutex
   AND NOT (_theta_prefer_sibling_for_sanitizer
            AND EXISTS
                "${CMAKE_CURRENT_SOURCE_DIR}/../theta-mutex/src/mutex.cpp"))
  set(THETA_THREAD_POOL_USES_PACKAGE_MUTEX "ON")
  get_filename_component(_theta_mu_cmake_dir "${theta-mutex_DIR}" ABSOLUTE)
  get_filename_component(THETA_MUTEX_PACKAGE_ROOT
                         "${_theta_mu_cmake_dir}/../../.." ABSOLUTE)
elseif(EXISTS
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-mutex/include/theta/mutex.hpp")
  list(APPEND THETA_THREAD_POOL_FALLBACK_INCLUDES
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-mutex/include")
  file(GLOB _theta_mutex_sibling_srcs CONFIGURE_DEPENDS
       "${CMAKE_CURRENT_SOURCE_DIR}/../theta-mutex/src/*.cpp")
  list(FILTER _theta_mutex_sibling_srcs EXCLUDE REGEX "preload\\.cpp$")
  list(APPEND THETA_THREAD_POOL_FALLBACK_SRCS ${_theta_mutex_sibling_srcs})
else()
  message(
    FATAL_ERROR "Could not find theta-mutex via find_package or ../theta-mutex")
endif()

if(THETA_THREAD_POOL_FALLBACK_SRCS)
  set_source_files_properties(
    ${THETA_THREAD_POOL_FALLBACK_SRCS}
    PROPERTIES COMPILE_OPTIONS "-Wno-unneeded-internal-declaration")
endif()

add_library(
  theta-thread-pool STATIC
  src/fixed_thread_pool.cpp
  src/work_stealing_thread_pool.cpp
  src/edf_thread_pool.cpp
  src/throttling_thread_pool.cpp
  src/mutex_thread_pool.cpp
  src/sharded_thread_pool.cpp
  ${THETA_THREAD_POOL_FALLBACK_SRCS})
add_library(theta::theta-thread-pool ALIAS theta-thread-pool)
add_library(theta::thread-pool ALIAS theta-thread-pool)
set_target_properties(theta-thread-pool PROPERTIES POSITION_INDEPENDENT_CODE ON)

target_include_directories(
  theta-thread-pool
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
         $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
if(THETA_THREAD_POOL_FALLBACK_INCLUDES)
  foreach(_inc IN LISTS THETA_THREAD_POOL_FALLBACK_INCLUDES)
    target_include_directories(theta-thread-pool BEFORE
                               PUBLIC $<BUILD_INTERFACE:${_inc}>)
  endforeach()
endif()

target_link_libraries(theta-thread-pool PUBLIC absl::base Threads::Threads)
if(THETA_THREAD_POOL_USES_PACKAGE_QUEUE STREQUAL "ON")
  target_link_libraries(theta-thread-pool PUBLIC theta::theta-queue)
endif()
if(THETA_THREAD_POOL_USES_PACKAGE_MUTEX STREQUAL "ON")
  target_link_libraries(theta-thread-pool PUBLIC theta::theta-mutex)
endif()

add_library(thread-pool INTERFACE)
add_library(theta::thread_pool ALIAS thread-pool)
target_link_libraries(thread-pool INTERFACE theta-thread-pool)

theta_add_header_check()
if(TARGET theta_header_check)
  target_link_libraries(theta_header_check PRIVATE theta::theta-thread-pool)
endif()

if(BUILD_TESTING)
  find_package(GTest REQUIRED)
  include(GoogleTest)

  add_executable(fixed_thread_pool_tests tests/fixed_thread_pool_test.cpp)
  target_link_libraries(fixed_thread_pool_tests PRIVATE theta::theta-thread-pool
                                                        GTest::gtest_main)
  gtest_discover_tests(
    fixed_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)

  add_executable(work_stealing_thread_pool_tests
                 tests/work_stealing_thread_pool_test.cpp)
  target_link_libraries(work_stealing_thread_pool_tests
                        PRIVATE theta::theta-thread-pool GTest::gtest_main)
  gtest_discover_tests(
    work_stealing_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)

  add_executable(edf_thread_pool_tests tests/edf_thread_pool_test.cpp)
  target_link_libraries(edf_thread_pool_tests PRIVATE theta::theta-thread-pool
                                                      GTest::gtest_main)
  gtest_discover_tests(
    edf_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)

  add_executable(throttling_thread_pool_tests
                 tests/throttling_thread_pool_test.cpp)
  target_link_libraries(throttling_thread_pool_tests
                        PRIVATE theta::theta-thread-pool GTest::gtest_main)
  gtest_discover_tests(
    throttling_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)

  add_executable(mutex_thread_pool_tests tests/mutex_thread_pool_test.cpp)
  target_link_libraries(mutex_thread_pool_tests PRIVATE theta::theta-thread-pool
                                                        GTest::gtest_main)
  gtest_discover_tests(
    mutex_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)

  add_executable(sharded_thread_pool_tests tests/sharded_thread_pool_test.cpp)
  target_link_libraries(sharded_thread_pool_tests
                        PRIVATE theta::theta-thread-pool GTest::gtest_main)
  gtest_discover_tests(
    sharded_thread_pool_tests DISCOVERY_TIMEOUT 10
    PROPERTIES
    TIMEOUT 60)
endif()

if(BUILD_BENCHMARK
   OR "$ENV{BUILD_BENCHMARK}" STREQUAL "ON"
   OR "$ENV{BUILD_BENCHMARK}" STREQUAL "true")
  find_package(benchmark REQUIRED)

  add_executable(thread_pool_bench benchmarks/thread_pool_bench.cpp)
  target_link_libraries(
    thread_pool_bench PRIVATE theta::theta-thread-pool benchmark::benchmark
                              Threads::Threads)
  install(TARGETS thread_pool_bench
          RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
endif()

if(NOT "${THETA_PGO_PROFILE}" STREQUAL "")
  file(
    GLOB_RECURSE
    THETA_ALL_CXX_SRCS
    CONFIGURE_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/*.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp")
  if(THETA_THREAD_POOL_FALLBACK_SRCS)
    list(APPEND THETA_ALL_CXX_SRCS ${THETA_THREAD_POOL_FALLBACK_SRCS})
  endif()
  set_property(
    SOURCE ${THETA_ALL_CXX_SRCS}
    APPEND
    PROPERTY OBJECT_DEPENDS "${THETA_PGO_PROFILE}")
endif()

set(THETA_THREAD_POOL_DEPS_CMAKE
    "${CMAKE_CURRENT_BINARY_DIR}/theta-thread-pool-deps.cmake")
configure_file(
  "${CMAKE_CURRENT_SOURCE_DIR}/cmake/theta-thread-pool-deps.cmake.in"
  "${THETA_THREAD_POOL_DEPS_CMAKE}" @ONLY)

theta_install_package(
  TARGETS
  theta-thread-pool
  thread-pool
  EXTRA_CMAKE_INCLUDE
  "theta-thread-pool-deps.cmake"
  EXTRA_CMAKE_FILES
  "${THETA_THREAD_POOL_DEPS_CMAKE}"
  DESCRIPTION
  "C++23 std::execution Fixed, WorkStealing, EDF, and Throttling thread pools")
