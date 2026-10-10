# Distributed Key-Value Store Architecture

## System Goals
The goal is to build a high-performance distributed key-value storage system in C++ from scratch on Linux. The system provides `SET`, `GET`, and `DELETE` operations, scaling from a single-node in-memory prototype to a fully persistent, replicated, fault-tolerant cluster using Raft consensus.

## Node Architecture (Layered Design)

```text
       Client (TCP)
           │
           ▼
┌──────────────────────────────────────┐
│  Network Layer (POSIX Sockets)       │
│  - LineReader / Framing              │
│  - Connection lifecycle tracking     │
└──────────────────┬───────────────────┘
                   │ complete line
                   ▼
┌──────────────────────────────────────┐
│  Protocol Parser                     │
│  - Text (Phase 1) / Binary (Phase 2) │
│  - Produces Command{type,key,val}    │
└──────────────────┬───────────────────┘
                   │ Command
                   ▼
┌──────────────────────────────────────┐
│  Request Handler                     │
│  - Routes commands to state machine  │
│  - In Phase 10: routes into Raft     │
└──────────────────┬───────────────────┘
                   │ set / get / del
                   ▼
┌──────────────────────────────────────┐
│  Storage Engine                      │
│  - Phase 1: Thread-safe in-memory map│
│  - Phase 3: WAL                      │
│  - Phase 4/5: MemTable & SSTables    │
└──────────────────┬───────────────────┘
                   ▼
               Disk Storage
```

## Phase 1 Implementation Details

### Concurrency and Thread Safety
- **Threading Model:** Multi-threaded connection-per-client model. The main server thread accepts connections and assigns each to an active worker thread.
- **Worker Management:** All worker threads are tracked in an internal map and properly joined upon shutdown. No detached threads are used, preventing use-after-free conditions.
- **Storage Protection:** The `StorageEngine` protects its internal `std::unordered_map` with a fine-grained `std::mutex` and `std::lock_guard`. Reads and writes are completely thread-safe.

### Network Stream Framing
- TCP delivers streams of bytes without message boundaries. Phase 1 introduces `LineReader`, which buffers partial reads and splits incoming traffic strictly on `\n` boundaries.
- Pipelined requests (multiple commands in one packet) and fragmented requests (commands split across packets) are handled deterministically without data loss.

### Connection Lifecycle & Graceful Shutdown
- Safe shutdown: `stop()` shuts down all active client sockets (`SHUT_RDWR`), wakes the accept thread via listen socket shutdown, waits for workers to finish, and joins all threads.
- Robust signal handling: `SIGPIPE` is ignored globally to prevent server crashes on client disconnects. `SIGINT` and `SIGTERM` are handled via synchronous `sigwait()`.
- Connection limits: Configurable maximum connection cap (default 1024) protects against descriptor exhaustion.
