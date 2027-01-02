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
│  - Protocol Autodetection            │
│  - LineReader (Text)                 │
│  - BinaryFramer (Binary)             │
│  - Thread & Connection lifecycle     │
└──────────────────┬───────────────────┘
                   │
         ┌─────────┴─────────┐
         ▼                   ▼
┌──────────────────┐┌──────────────────┐
│ Text Protocol    ││ Binary Protocol  │
│ - ASCII Grammar  ││ - 16B BE Header  │
└────────┬─────────┘└────────┬─────────┘
         │                   │
         └─────────┬─────────┘
                   ▼ Command{type, key, val}
┌──────────────────────────────────────┐
│  Request Handler                     │
│  - Routes commands to state machine  │
│  - In Phase 10: routes into Raft     │
└──────────────────┬───────────────────┘
                   │ set / get / del
                   ▼
┌──────────────────────────────────────┐
│  Storage Engine                      │
│  - WAL (Write-Ahead Log)             │
│  - Sorted MemTable                   │
│  - SSTables, flushed in background   │
│  - Compaction of SSTables            │
└──────────────────┬───────────────────┘
                   ▼
               Disk Storage
```

## Protocol & Network Framing (Phases 1 & 2)

### Dual Protocol Autodetection
The server listens on a single port (default: 9000) and automatically detects the client's protocol:
- **Binary Connection:** If the first two bytes match `0x4B 0x56` (magic `'K'`, `'V'`), the connection is processed by `BinaryFramer`.
- **Text Connection:** Otherwise, it is processed by `LineReader`.
- Both decoders produce the identical protocol-agnostic `Command` struct (`Set`, `Get`, `Delete`).

### Framing Mechanisms
- **Text (`LineReader`):** Buffers incoming bytes until `\n` is found. Protects against fragmentation and pipelining.
- **Binary (`BinaryFramer`):** Reads the fixed 16-byte header, decodes `Key Length` and `Value Length`, and buffers until the exact payload size is received. Completely immune to delimiter collisions and allows binary payloads (e.g. embedded null bytes `\0`).

### Concurrency & Storage Engine
- **Connection-Per-Thread:** The main thread accepts connections and tracks worker threads in an internal registry.
- **Graceful Shutdown:** `Server::stop()` signals client sockets (`SHUT_RDWR`), wakes the accept thread, waits for workers to finish, and joins all threads with zero memory leaks.
- **Storage Protection:** `StorageEngine` guards its Write-Ahead Log and active `MemTable` with a single `std::mutex`, so the WAL's record order always matches the order the MemTable applied them. SSTables never change, so they are read without the mutex. See [storage.md](storage.md).
- **Background Flushing:** When the MemTable is full, a new one takes over and a dedicated thread writes the old one to an SSTable, so clients keep being served in the meantime.
- **Background Compaction:** Another thread merges SSTables, so that lookups only have to check a few files, and overwritten and deleted data does not take up disk space forever.
