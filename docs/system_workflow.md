# System Architecture & End-to-End Workflow

This document provides a complete explanation of the Distributed Key-Value Store's current architecture and runtime workflow. It illustrates how the system starts up, manages client connections, detects protocols, processes read/write commands, synchronizes data, and executes a clean, leak-free graceful shutdown.

---

## 1. High-Level Layered Architecture

The system is built with a strictly decoupled, layered architecture:

```mermaid
flowchart TD
    subgraph ClientLayer["Clients"]
        ClientBin["Binary Client (CLI / Library)"]
        ClientTxt["Text Client (nc / telnet / CLI)"]
    end

    subgraph NetworkLayer["Network & Framing Layer"]
        Server["TCP Server (Port 9000)"]
        Autodetect{"Protocol Autodetect<br/>(First 2 Bytes)"}
        BinFramer["BinaryFramer<br/>(16B Header + Length Prefix)"]
        TxtReader["LineReader<br/>(Newline Delimited)"]
    end

    subgraph HandlerLayer["Application Layer"]
        Handler["RequestHandler<br/>(Normalizes Commands)"]
    end

    subgraph StorageLayer["Storage Layer"]
        Engine["StorageEngine<br/>(Thread-Safe)"]
        Mutex["std::mutex"]
        WAL["Write-Ahead Log<br/>(append + fdatasync, on disk)"]
        MemTable["Active MemTable<br/>(sorted map + tombstones, in RAM)"]
        Flusher["Flush thread"]
        Compactor["Compaction thread"]
        SSTables["SSTables<br/>(immutable sorted files, on disk)"]
    end

    ClientBin -->|TCP Connection| Server
    ClientTxt -->|TCP Connection| Server
    Server --> Autodetect
    Autodetect -->|0x4B 0x56| BinFramer
    Autodetect -->|Other bytes| TxtReader

    BinFramer -->|Command Object| Handler
    TxtReader -->|Command Object| Handler

    Handler -->|set / get / del| Engine
    Engine --> Mutex
    Mutex -->|first logs the write| WAL
    Mutex -->|then applies / reads| MemTable
    MemTable -->|when full, becomes read-only| Flusher
    Flusher -->|writes| SSTables
    Compactor <-->|merges several into one| SSTables
    Engine -->|reads without the mutex| SSTables
```

---

## 2. Server Startup & Initialization Workflow

Before accepting network traffic, the server configures POSIX signal handling and socket options:

```mermaid
flowchart TD
    Start(["main() Launch"]) --> SigPipe["Ignore SIGPIPE globally<br/>(signal(SIGPIPE, SIG_IGN))"]
    SigPipe --> SigMask["Block SIGINT & SIGTERM<br/>(pthread_sigmask)"]
    SigMask --> ParseArgs["Parse CLI Flags<br/>(--host, --port, --data-dir, --memtable-mb, --no-wal)"]
    ParseArgs --> Recover["Construct StorageEngine<br/>(lock directory, read manifest, open SSTables,<br/>replay remaining WALs, start flush and compaction threads)"]

    Recover --> CreateSocket["socket(AF_INET, SOCK_STREAM, 0)"]
    CreateSocket --> ReuseAddr["setsockopt(SO_REUSEADDR)<br/>(Avoids TIME_WAIT port binding conflicts)"]
    ReuseAddr --> Bind["bind(host, port)"]
    Bind --> Listen["listen(listen_fd, SOMAXCONN)"]
    
    Listen --> SpawnAccept["Spawn accept_thread<br/>(Server::accept_loop)"]
    SpawnAccept --> WaitSignal["Main thread blocks on sigwait()<br/>(Awaiting Ctrl+C / SIGTERM)"]
```

### Key Engineering Safeguards:
1. **`SIGPIPE` Protection:** In multi-threaded network servers, if a client disconnects while the server writes to the socket, the kernel raises `SIGPIPE`. By default, this kills the process. The server ignores `SIGPIPE` and uses `MSG_NOSIGNAL` so errors return gracefully as `EPIPE`.
2. **Synchronous Signal Handling (`sigwait`):** Rather than running asynchronous signal handlers which can deadlock mutexes, the main thread blocks `SIGINT`/`SIGTERM` across all threads and cleanly waits in `sigwait()` until an exit signal arrives.
3. **`SO_REUSEADDR`:** Allows immediate server restart without waiting for previous sockets in `TIME_WAIT` state to expire.

---

## 3. Connection Management & Threading Model

The server uses a **Connection-Per-Thread** model with active lifecycle tracking:

```mermaid
flowchart TD
    subgraph AcceptThread["Accept Thread (accept_loop)"]
        direction TB
        Listen["accept(listen_fd)"] --> NewConn["Client Connected (client_fd)"]
        NewConn --> CheckLimit{"Active connections >=<br/>max_connections (1024)?"}
        
        CheckLimit -- Yes --> Reject["Send 'ERROR: Server busy'<br/>close(client_fd)"]
        CheckLimit -- No --> Register["Assign unique conn_id<br/>active_fds_[conn_id] = client_fd"]
        Register --> SpawnWorker["Spawn Worker Thread<br/>workers_[conn_id] = std::thread(...)"]
        SpawnWorker --> Reap["Reap any finished workers"]
        Reap --> Listen
    end

    subgraph WorkerThread["Worker Thread (handle_client)"]
        direction TB
        Serve["serve_connection(client_fd)"] --> ClientDone["Client disconnects or exits"]
        ClientDone --> Cleanup["Lock Server Mutex"]
        Cleanup --> CloseFd["close(client_fd)"]
        CloseFd --> RemoveActive["active_fds_.erase(conn_id)"]
        RemoveActive --> MarkFinished["finished_.push_back(conn_id)"]
        MarkFinished --> Notify["cv_.notify_all()"]
    end

    SpawnWorker -.-> WorkerThread
```

### Worker Thread Lifecycle & Non-Blocking Reaping:
- **Registry:** Every active connection receives a monotonic `conn_id` and is tracked in `active_fds_` and `workers_`.
- **Thread Reaping (`reap_finished_workers`):** When a client disconnects, joining the thread immediately inside its own callback would cause a deadlock. Instead, the completed `conn_id` is appended to a `finished_` queue, and the accept thread joins and reaps finished threads periodically.

---

## 4. End-to-End Request/Response Workflow

The diagram below traces a single request from the moment bytes leave the client to the storage execution and response:

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Network as Server Worker Thread
    participant Framer as BinaryFramer / LineReader
    participant Handler as RequestHandler
    participant Storage as StorageEngine

    Client->>Network: TCP Data Stream
    Network->>Framer: Buffer incoming bytes via recv()
    
    alt Incomplete Frame
        Note over Framer: Bytes < Full Message Length
        Framer-->>Network: Status::NeedMoreData
        Network->>Client: Await next network packet
    else Complete Frame Received
        Framer->>Framer: Decode message & validate lengths
        Framer-->>Network: Return Command{Type, Key, Value}
        
        Network->>Handler: execute(Command)
        
        alt Command == SET
            Handler->>Storage: set(key, value)
            Note over Storage: Acquire mutex_
            Storage->>Storage: if the MemTable is full, start a new one and wake the flush thread
            Storage->>Storage: append_set(k, v) to the WAL, then fdatasync
            Storage->>Storage: put(k, v) into the MemTable
            Note over Storage: Release mutex_
            Storage-->>Handler: void
            Handler-->>Network: Response{Status::Ok}
        else Command == GET
            Handler->>Storage: get(key)
            Note over Storage: Acquire mutex_
            Storage->>Storage: search the active MemTable: Found, Deleted or Absent
            Note over Storage: Release mutex_
            Storage->>Storage: if Absent, search the read-only MemTable, then SSTables newest first
            Storage-->>Handler: std::optional<string>
            Handler-->>Network: Response{Status::Ok, value} / {Status::NotFound}
        else Command == DELETE
            Handler->>Storage: del(key)
            Storage->>Storage: find out whether the key exists (may read SSTables)
            Note over Storage: Acquire mutex_
            Storage->>Storage: if it exists, append_delete(key) to the WAL, then fdatasync
            Storage->>Storage: record a tombstone in the MemTable
            Note over Storage: Release mutex_
            Storage-->>Handler: bool (existed)
            Handler-->>Network: Response{Status::Ok} / {Status::NotFound}
        end

        Network->>Network: Encode Response (Binary Header or Text Line)
        Network->>Client: send_all(fd, response_bytes)
    end
```

---

## 5. Storage Engine Concurrency & Safety

The storage engine serializes every operation on its Write-Ahead Log and active MemTable with a single mutex. SSTables never change, so they are read without it (details in [storage.md](storage.md)):

```mermaid
flowchart LR
    Worker1["Worker Thread 1 (SET a=10)"] --> Lock["std::lock_guard<std::mutex>"]
    Worker2["Worker Thread 2 (GET a)"] --> Lock
    Worker3["Worker Thread 3 (DELETE b)"] --> Lock

    Lock --> SafeAccess["Serialized Access"]
    SafeAccess --> WAL["Write-Ahead Log (writes only)"]
    SafeAccess --> MemTable["Active MemTable (sorted map + tombstones)"]
    Worker2 -.->|"if not in memory, without the lock"| SSTables["SSTables (immutable files)"]
    Flush["Flush thread"] -.->|"writes, without the lock"| SSTables
    Compact["Compaction thread"] -.->|"merges, without the lock"| SSTables
```

### Concurrency Guarantees:
- **Mutual Exclusion:** A single `std::mutex` guards the WAL and the active MemTable.
- **Immutable Files:** A full MemTable and the SSTables never change, so readers share them without a lock, and slow disk reads do not block other clients.
- **Race Freedom:** Multiple client worker threads can execute concurrent `GET`, `SET`, and `DELETE` commands simultaneously without race conditions or partial read hazards.
- **Exception Safety:** Uses RAII (`std::lock_guard`) so the mutex is automatically released even if an unexpected exception occurs.
- **Consistent Ordering:** The WAL append and the MemTable update happen under the same lock, so the WAL's record order always matches the order the MemTable applied the writes, and recovery rebuilds exactly the state that was being served.
- **Known Limitation:** A write holds the lock while its WAL record is `fdatasync()`ed, so concurrent reads wait behind disk syncs (see [storage.md](storage.md#8-concurrency)).

---

## 6. Graceful Shutdown Workflow

A critical feature of the system is the ability to shut down cleanly without leaving orphaned threads or leaked file descriptors:

```mermaid
flowchart TD
    Signal["Main Thread receives SIGINT / SIGTERM"] --> StopCall["Server::stop() invoked"]
    
    subgraph Phase1["Phase 1: Signal Disconnect"]
        StopCall --> SetRunning["Set running_ = false"]
        SetRunning --> ShutdownClients["Iterate active_fds_:<br/>::shutdown(fd, SHUT_RDWR) on all client sockets"]
        ShutdownClients --> WakeWorkers["Worker threads unblock from recv() immediately with return code 0"]
    end

    subgraph Phase2["Phase 2: Stop Listening"]
        WakeWorkers --> ShutdownListen["::shutdown(listen_fd_, SHUT_RDWR)"]
        ShutdownListen --> JoinAccept["accept_thread_.join() exits cleanly"]
    end

    subgraph Phase3["Phase 3: Drain & Join Workers"]
        JoinAccept --> WaitForWorkers["cv_.wait(lock, active_fds_.empty())<br/>(Waits for all workers to finish handle_client)"]
        WaitForWorkers --> JoinWorkers["Join all remaining worker threads in workers_"]
        JoinWorkers --> CloseListen["::close(listen_fd_)"]
    end

    CloseListen --> StopStorage["~StorageEngine(): finish a flush in progress, abandon a compaction, join both threads<br/>(data still in memory stays in the WAL)"]
    StopStorage --> Complete(["Zero Leaks: Clean Exit"])
```

### Why Socket `SHUT_RDWR` Is Essential:
If a worker thread is blocked waiting for client data in `recv(fd, ...)`, closing the socket descriptor (`close()`) from another thread causes undefined behavior in POSIX and does not reliably unblock the sleeping thread.

By calling `::shutdown(fd, SHUT_RDWR)`:
1. The kernel marks both directions of the socket closed.
2. Any thread currently blocked in `recv()` immediately wakes up with return value `0` (clean EOF).
3. The worker loop exits its serving loop naturally, executes its local cleanup, and terminates.
4. The main thread can then safely join all threads without timeouts or hangs.
