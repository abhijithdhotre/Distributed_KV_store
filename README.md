# Distributed Key-Value Store

A production-grade distributed key-value storage system written in modern C++20 on Linux.

## Features (Phase 1)
- **High Concurrency:** Multi-threaded TCP server supporting concurrent read and write operations.
- **Robust Framing:** Resilient stream framing handling packet fragmentation and pipelining.
- **Thread Safety:** Mutex-synchronized storage engine preventing data races.
- **Defensive Networking:** Protection against SIGPIPE, connection flooding, line-length attacks, and port hijacking.
- **Graceful Lifecycle:** Clean shutdown joining all worker threads with zero leaks.
- **Comprehensive Testing:** Automated unit and integration test suites powered by GoogleTest.
- **Benchmarking Suite:** Latency-percentile benchmark measuring p50, p90, p95, p99, and throughput.

## Building the Project

### Prerequisites
- Linux / WSL
- GCC 11+ (C++20 support)
- CMake 3.14+
- Git

### Build Instructions
```bash
# Debug build (with testing enabled)
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug -j

# Release build (optimized for performance)
cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release -j
```

### Running Tests
```bash
ctest --test-dir build/debug --output-on-failure
```

### Running with Sanitizers
```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build/asan -DCMAKE_BUILD_TYPE=Debug -DKV_SANITIZE=address
cmake --build build/asan -j
ctest --test-dir build/asan --output-on-failure

# ThreadSanitizer
cmake -S . -B build/tsan -DCMAKE_BUILD_TYPE=Debug -DKV_SANITIZE=thread
cmake --build build/tsan -j
ctest --test-dir build/tsan --output-on-failure
```

## Running the Applications

### Starting the Server
```bash
./build/release/kv_server --host 127.0.0.1 --port 9000
```

### Using the Interactive Client
```bash
./build/release/kv_client --host 127.0.0.1 --port 9000
```
Interactive commands:
- `SET key value`
- `GET key`
- `DELETE key`
- `exit`

### Running the Benchmark
```bash
./build/release/kv_benchmark --host 127.0.0.1 --port 9000 --clients 8 --requests 100000 --read-ratio 80
```
