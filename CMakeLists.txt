cmake_minimum_required(VERSION 3.10)
project(HFT_Trading_System)

# Set C++ standard
set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Set compiler flags for high performance
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -march=native -mtune=native")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Wpedantic")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -funroll-loops -ffast-math")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-exceptions -fno-rtti")

# Debug flags
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -g -DDEBUG")
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -DNDEBUG")

# Find required packages
find_package(Threads REQUIRED)

# Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

# Create HFT Server executable
add_executable(hft_server
    hft_server.cpp
)

target_link_libraries(hft_server
    Threads::Threads
)

# Set server-specific compiler flags
target_compile_definitions(hft_server PRIVATE
    HFT_SERVER=1
)

# Create HFT Client executable
add_executable(hft_client
    hft_client.cpp
)

target_link_libraries(hft_client
    Threads::Threads
)

# Set client-specific compiler flags
target_compile_definitions(hft_client PRIVATE
    HFT_CLIENT=1
)

# Note: hft_test removed due to multiple main functions

# Installation rules
install(TARGETS hft_server hft_client
    RUNTIME DESTINATION bin
)

# Create a simple test script
configure_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/run_tests.sh.in
    ${CMAKE_CURRENT_BINARY_DIR}/run_tests.sh
    @ONLY
)

# Enable testing
enable_testing()

# Add custom targets for running the system
add_custom_target(run_server
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/hft_server
    DEPENDS hft_server
    COMMENT "Running HFT Server"
)

add_custom_target(run_client
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/hft_client
    DEPENDS hft_client
    COMMENT "Running HFT Client"
)

# Performance testing target
add_custom_target(perf_test
    COMMAND echo "Starting performance test..."
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/hft_server &
    COMMAND sleep 2
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/hft_client 127.0.0.1 8888 &
    COMMAND sleep 10
    COMMAND pkill -f hft_server
    COMMAND pkill -f hft_client
    COMMENT "Running performance test"
)

# Print build information
message(STATUS "Build type: ${CMAKE_BUILD_TYPE}")
message(STATUS "C++ standard: ${CMAKE_CXX_STANDARD}")
message(STATUS "Compiler flags: ${CMAKE_CXX_FLAGS}")
message(STATUS "Install prefix: ${CMAKE_INSTALL_PREFIX}")

# Add compile commands for IDE support
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
