# Distributed Key-Value Store

A high-performance, crash-resilient key-value storage system written in modern **C++20** on Linux.

---

## Features (Phases 1–4)

### Phase 1 — Core Engine & Concurrent TCP Server
- **Multi-Threaded Networking:** Concurrent TCP server with per-connection worker threads, active connection tracking (up to 1,024 concurrent clients), and background worker reaping.
- **Thread-Safe Storage Engine:** Mutex-synchronized in-memory key-value store supporting concurrent `SET`, `GET`, and `DELETE` operations without data races.
- **Defensive Socket I/O:** Protection against `SIGPIPE` (`MSG_NOSIGNAL`), partial writes (`send_all`), TCP stream fragmentation, request pipelining, and oversized line attacks.
- **Graceful Lifecycle:** Synchronous `sigwait()` signal handling (`SIGINT` / `SIGTERM`) with `SHUT_RDWR` socket shutdown, cleanly draining and joining all threads with zero memory or descriptor leaks.

### Phase 2 — Dual-Protocol Framing (Binary + Text)
- **Single-Port Protocol Autodetection:** Inspects the first 2 bytes of each connection (`0x4B56` / `"KV"`) to transparently route traffic to either the `BinaryFramer` or `LineReader` without losing a single byte.
- **Custom Binary Wire Protocol:** Fixed 16-byte Big-Endian header (`Magic`, `Version`, `Opcode/Status`, `Request ID`, `Key Length`, `Value/Payload Length`) enabling $O(1)$ length-prefixed framing and 100% binary-safe keys (up to 64 KiB) and values (up to 16 MiB), including embedded null bytes and newlines.
- **Human-Readable Text Protocol:** Line-delimited ASCII protocol (`SET <key> <value>`, `GET <key>`, `DELETE <key>`) compatible with `nc` / `telnet` for interactive debugging.

### Phase 3 — Write-Ahead Log (WAL) & Crash Recovery
- **Durable Write-Ahead Logging:** Every mutation (`SET` / `DELETE`) is serialized and persisted to an append-only WAL before modifying in-memory state, with configurable `SyncPolicy` (`EveryWrite` via `fdatasync()` or `Manual`).
- **CRC32 Checksum Integrity:** Each WAL record is prefixed with a 13-byte header containing an IEEE 802.3 **CRC32 checksum** (`[CRC32: 4B][Type: 1B][KeyLen: 4B][ValLen: 4B][Key][Value]`) to detect silent disk bit-rot and partial writes.
- **Automatic Startup Replay & Self-Healing:** On server startup, the engine replays the WAL from offset `0` to reconstruct state. If a torn or corrupted record is detected at the tail (e.g., from a sudden power cut or `SIGKILL` mid-write), the WAL automatically truncates back to the last valid record boundary.
- **Failed-Write Rollback & Fail-Stop:** Every append starts exactly at the end of the last complete record. If a write fails partway (e.g., disk full), the partial record is truncated away and the client receives an error, so later writes stay reachable by replay. If that rollback fails, or `fdatasync()` fails (leaving the on-disk state unknown), the WAL refuses all further writes until the server is restarted, instead of acknowledging writes that recovery would discard.

### Phase 4 — Sorted MemTable & Tombstones
- **Sorted MemTable:** The in-memory hash map is replaced by a `MemTable` (`std::map` with transparent `std::less<>` lookups) that keeps keys in unsigned byte order (`memcmp` order) — the order on-disk SSTables will use in Phase 5.
- **Tombstones:** `DELETE` records a tombstone instead of erasing the key, so a deleted key stays hidden once older data lives on disk. An empty value remains a real value, distinct from a deletion.
- **Three-Way Lookups:** Lookups report `Found`, `Deleted`, or `Absent`, so a read can stop at a tombstone instead of falling through to older data.
- **Memory Accounting:** The MemTable tracks its approximate footprint (key + value + per-entry overhead), which Phase 5 will use to decide when to flush to disk.
- **WAL and Memory Always Agree:** Each write reaches the MemTable only after its WAL record is written, under one mutex, and the in-memory step cannot fail halfway — so memory always matches what recovery would rebuild.

---

## Project Structure

```text
Distributed_KV_store/
├── apps/
│   ├── server.cpp                  # kv_server entrypoint & CLI parser
│   ├── client.cpp                  # Interactive CLI client (binary & text modes)
│   └── benchmark.cpp               # Multi-threaded latency & throughput benchmark
├── include/
│   ├── common/
│   │   ├── command.hpp             # Normalized Command & Response types
│   │   └── crc32.hpp               # IEEE 802.3 CRC32 checksum interface
│   ├── network/
│   │   ├── binary_protocol.hpp     # 16-byte binary header codec & BinaryFramer
│   │   ├── text_protocol.hpp       # Newline-delimited parser & LineReader
│   │   ├── socket_io.hpp           # RAII UniqueFd, send_all, and TCP helpers
│   │   └── server.hpp              # Multi-threaded TCP server & connection manager
│   ├── server/
│   │   └── request_handler.hpp     # Protocol-agnostic command dispatcher
│   └── storage/
│       ├── memtable.hpp            # Sorted MemTable with tombstones & memory accounting
│       ├── storage_engine.hpp      # Thread-safe KV engine: WAL + MemTable
│       └── wal.hpp                 # Append-only Write-Ahead Log & replay engine
├── src/                            # Core library (kvcore) implementations
├── tests/
│   ├── unit/                       # Unit tests (Text/Binary protocol, Storage, MemTable, Handler, WAL)
│   └── integration/                # End-to-end server & SIGKILL crash recovery tests
├── scripts/
│   └── interactive_demo.py         # Visual hex-dump & protocol comparison walkthrough
└── docs/
    ├── protocols.md                # Binary & Text protocol specifications
    ├── storage.md                  # WAL, MemTable, recovery & Phase 5 design notes
    └── system_workflow.md          # Architecture & lifecycle sequence diagrams
```

---

## Building the Project

### Prerequisites
- Linux or WSL2
- GCC 11+ or Clang 14+ (C++20 support)
- CMake 3.14+
- Git (for fetching GoogleTest)

### Build Instructions
```bash
# Debug build (with unit & integration tests)
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug -j

# Release build (optimized for benchmarking & production)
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

---

## Running the Applications

### 1. Starting the Server (`kv_server`)
```bash
# Start with default WAL persistence (data/kv.wal)
./build/release/kv_server --host 127.0.0.1 --port 9000 --wal data/kv.wal

# Start purely in-memory (disable WAL persistence)
./build/release/kv_server --host 127.0.0.1 --port 9000 --no-wal
```
| Option | Default | Description |
| :--- | :--- | :--- |
| `--host <ip>` | `127.0.0.1` | Bind IPv4 address |
| `--port <port>` | `9000` | Bind TCP port (`1–65535`) |
| `--wal <path>` | `data/kv.wal` | Path to the Write-Ahead Log file |
| `--no-wal` | *off* | Run purely in-memory without disk persistence |

### 2. Interactive Client (`kv_client`)
```bash
# Connect using the binary protocol (default)
./build/release/kv_client --host 127.0.0.1 --port 9000 --protocol binary

# Connect using the text protocol
./build/release/kv_client --host 127.0.0.1 --port 9000 --protocol text
```
Supported interactive commands:
- `SET <key> <value>`
- `GET <key>`
- `DELETE <key>`
- `exit` / `quit`

### 3. Running the Benchmark (`kv_benchmark`)
Measures throughput (`req/sec`) and latency percentiles (`Average`, `p50`, `p90`, `p95`, `p99`, `p99.9`, `Max`) across concurrent client threads:
```bash
./build/release/kv_benchmark \
  --host 127.0.0.1 \
  --port 9000 \
  --protocol binary \
  --clients 8 \
  --requests 100000 \
  --read-ratio 80 \
  --keys 10000 \
  --value-size 64
```

### 4. Interactive Protocol Demo
To inspect raw wire packets (hex dumps), protocol autodetection, and binary-safety comparisons:
```bash
python3 scripts/interactive_demo.py
```

---

## Documentation
- [**Protocol Architecture & Packet Specification**](docs/protocols.md) — Detailed wire layouts, framing state machines, and socket I/O mechanics.
- [**System Architecture & End-to-End Workflow**](docs/system_workflow.md) — Threading model, request execution pipeline, and graceful shutdown sequence.
- [**Storage Engine**](docs/storage.md) — Write and read paths, the MemTable and tombstones, WAL failure handling, recovery, and design notes for Phase 5.
