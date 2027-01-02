cmake_minimum_required(VERSION 3.14)
project(DistributedKVStore VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Compiler warnings
add_compile_options(-Wall -Wextra -Wpedantic -Wshadow)

# Sanitizer options
set(KV_SANITIZE "" CACHE STRING "Sanitizer to enable (address, thread)")
if(KV_SANITIZE STREQUAL "address")
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
    message(STATUS "Enabling AddressSanitizer + UndefinedBehaviorSanitizer")
elseif(KV_SANITIZE STREQUAL "thread")
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
    add_link_options(-fsanitize=thread)
    message(STATUS "Enabling ThreadSanitizer")
endif()

find_package(Threads REQUIRED)

# Common library for key-value store core functionality
add_library(kvcore STATIC
    src/common/crc32.cpp
    src/storage/file_io.cpp
    src/storage/wal.cpp
    src/storage/memtable.cpp
    src/storage/bloom_filter.cpp
    src/storage/sstable.cpp
    src/storage/compaction.cpp
    src/storage/data_directory.cpp
    src/storage/storage_engine.cpp
    src/network/text_protocol.cpp
    src/network/binary_protocol.cpp
    src/network/socket_io.cpp
    src/server/request_handler.cpp
    src/network/server.cpp
)
target_include_directories(kvcore PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(kvcore PUBLIC Threads::Threads)

# Applications
add_executable(kv_server apps/server.cpp)
target_link_libraries(kv_server PRIVATE kvcore)

add_executable(kv_client apps/client.cpp)
target_link_libraries(kv_client PRIVATE kvcore)

add_executable(kv_benchmark apps/benchmark.cpp)
target_link_libraries(kv_benchmark PRIVATE kvcore)

add_executable(kv_storage_benchmark apps/storage_benchmark.cpp)
target_link_libraries(kv_storage_benchmark PRIVATE kvcore)

# Tests
enable_testing()
add_subdirectory(tests)
