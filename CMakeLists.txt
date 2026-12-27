cmake_minimum_required(VERSION 3.14)
project(PulseLive LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(JSONCPP REQUIRED jsoncpp)

# --- PulseRPC + PulseNet dependency (prefer local sibling ../PulseRPC, fallback to FetchContent) ---
set(PULSERPC_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../PulseRPC" CACHE PATH "Path to local PulseRPC directory")
set(PULSERPC_GIT_REPO "https://github.com/zhang-shiyang/PulseRPC.git" CACHE STRING "PulseRPC Git repository URL")
set(PULSERPC_GIT_TAG "v1.0.2" CACHE STRING "PulseRPC Git tag/branch for FetchContent")

set(RPC_BUILD_EXAMPLES ON CACHE BOOL "" FORCE)
set(RPC_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(RPC_BUILD_BENCHMARKS OFF CACHE BOOL "" FORCE)
set(RPC_BUILD_APPS ON CACHE BOOL "" FORCE)

if(EXISTS "${PULSERPC_DIR}/CMakeLists.txt")
    message(STATUS "PulseRPC: using local directory ${PULSERPC_DIR}")
    add_subdirectory("${PULSERPC_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/pulserpc_build")
    set(PULSERPC_SOURCE_DIR "${PULSERPC_DIR}")
else()
    include(FetchContent)
    message(STATUS "PulseRPC: fetching ${PULSERPC_GIT_REPO} (${PULSERPC_GIT_TAG}) via FetchContent...")
    FetchContent_Declare(
        PulseRPC
        GIT_REPOSITORY ${PULSERPC_GIT_REPO}
        GIT_TAG ${PULSERPC_GIT_TAG}
        GIT_SHALLOW TRUE
    )
    FetchContent_MakeAvailable(PulseRPC)
    set(PULSERPC_SOURCE_DIR "${pulserpc_SOURCE_DIR}")
endif()

# 1. Distributed Room & Danmaku Service (PulseRPC RpcServer + TopicClient + PulseConfig Hot-Reload)
add_executable(room_service room_service/room_service.cc)
target_include_directories(room_service PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/common)
target_link_libraries(room_service PRIVATE rpc_core)

# 2. Native PulseNet HTTP + WebSocket Live Gateway (SO_REUSEPORT + TimerWheel + HighWaterMark Backpressure)
add_executable(live_gateway gateway/live_gateway.cc)
target_include_directories(live_gateway PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/common)
target_link_libraries(live_gateway PRIVATE rpc_core pulsenet)

# 3. End-to-End Automated Test & Multi-threaded WebSocket Benchmark
option(PULSELIVE_BUILD_TESTS "Build PulseLive tests and benchmark" ON)
if(PULSELIVE_BUILD_TESTS)
    add_executable(live_e2e_test tests/live_e2e_test.cpp)
    target_include_directories(live_e2e_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/common
        ${PULSERPC_SOURCE_DIR}/apps/config_center
    )
    target_link_libraries(live_e2e_test PRIVATE rpc_core pulsenet)

    add_executable(bench_pulselive tests/bench_pulselive.cpp)
    target_include_directories(bench_pulselive PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/common)
    target_link_libraries(bench_pulselive PRIVATE Threads::Threads ${JSONCPP_LIBRARIES})
    target_include_directories(bench_pulselive PRIVATE ${JSONCPP_INCLUDE_DIRS})
endif()
