# Benchmark Results & Methodology

## Environment
- **OS:** Linux 6.6.87.2-microsoft-standard-WSL2 (x86_64)
- **Compiler:** GCC 15.2.0 (`-std=c++20 -O3 -DNDEBUG`)
- **CPU:** 12 Virtual Cores
- **Filesystem:** WSL2 VHD / NTFS mount

## Methodology
The benchmark client (`apps/benchmark.cpp`) establishes multiple concurrent TCP connections. Before timing starts, it pre-populates the target keyspace with deterministic keys.
During the timed benchmark run:
- Each worker thread generates pseudo-random requests against the keyspace using a fixed PRNG seed for reproducibility.
- Read vs write distribution is determined by `--read-ratio` (e.g. 80% GET, 20% SET).
- Every single response is parsed and validated (GET hits verified, SET OK verified).
- Individual request latencies are measured using `std::chrono::steady_clock` at microsecond resolution.

---

## Phase 1 In-Memory Baseline Results

### Configuration
- **Clients:** 8 concurrent TCP worker threads
- **Total Requests:** 100,000 (12,500 requests per client)
- **Read / Write Ratio:** 80% GET / 20% SET
- **Keyspace Size:** 10,000 keys
- **Value Size:** 64 bytes

### Performance Summary
| Metric | Value |
|---|---|
| **Total Duration** | 0.9055 seconds |
| **Successful Ops** | 100,000 |
| **Failed Ops** | 0 |
| **Throughput** | **110,439.59 req/sec** |

### Latency Distribution
| Percentile | Latency (microseconds) |
|---|---|
| **Average** | 68.8 µs |
| **p50 (Median)** | 63.0 µs |
| **p90** | 111.2 µs |
| **p95** | 127.0 µs |
| **p99** | 173.7 µs |
| **p99.9** | 325.0 µs |
| **Max** | 2,665.1 µs |

### Observations
1. **Low Tail Latency:** Under an 80/20 mixed read/write workload, 99% of requests complete in under 174 microseconds.
2. **Mutex Contention:** A single coarse-grained `std::mutex` in `StorageEngine` easily sustains >110k req/sec for in-memory operations. In future phases, disk I/O (WAL & SSTable flushes) will dominate latency, making batching and lock-free structures relevant.

---

## Phase 2 Head-to-Head: Text vs Binary Protocol

### Configuration
- **Server:** `./build/release/kv_server --port 9451`
- **Clients:** 8 concurrent TCP worker threads
- **Total Requests:** 100,000 requests per run
- **Read / Write Ratio:** 80% GET / 20% SET
- **Keyspace Size:** 10,000 keys
- **Value Size:** 64 bytes

### Comparative Performance Summary
| Metric | Text Protocol | Binary Protocol | Difference / Improvement |
|---|---|---|---|
| **Total Duration** | 0.9159 s | 0.8857 s | **3.3% faster** |
| **Successful Ops** | 100,000 | 100,000 | 100% success rate |
| **Failed/Error Ops** | 0 | 0 | 0 errors |
| **Throughput** | 109,180.73 req/sec | **112,909.11 req/sec** | **+3.4% higher throughput** |

### Latency Percentiles (Microseconds)
| Percentile | Text Protocol | Binary Protocol | Reduction in Tail Latency |
|---|---|---|---|
| **Average** | 70.0 µs | **68.4 µs** | -2.3% |
| **p50 (Median)** | 59.1 µs | 63.0 µs | Comparable |
| **p90** | 111.2 µs | **110.7 µs** | -0.5% |
| **p95** | 133.7 µs | **126.0 µs** | **-5.8%** |
| **p99** | 227.5 µs | **165.8 µs** | **-27.1% (Significant tail reduction)** |
| **p99.9** | 816.2 µs | **281.5 µs** | **-65.5% (Sub-300µs tail)** |
| **Max** | 17,593.0 µs | **1,666.2 µs** | **10.5x lower max jitter** |

### Key Takeaways
1. **Dramatic Tail Latency Reduction:** While median latency is comparable due to in-memory lookup speeds, the binary protocol drastically eliminates parsing jitter. The p99 tail is reduced by **27%**, p99.9 by **65%**, and worst-case max latency is reduced by more than **10x**.
2. **Fixed Header Parsing:** The 16-byte fixed header layout with explicit length prefixes avoids scanning for delimiter characters (`\r\n` or spaces) and eliminates dynamic string tokenization in the network hot path.
3. **Arbitrary Binary Payloads:** Unlike text lines, the binary protocol safely carries raw binary keys and values (including embedded `\0`, `\r`, `\n`) without escaping overhead.
4. **Zero Penalty for Dual Support:** Protocol autodetection happens only once during the first two bytes of a connection, imposing zero overhead on subsequent requests.


---

## Phase 4: Sorted MemTable vs Phase 3 Hash Map

### Environment
Measured on a different machine from the sections above, so compare numbers only within this section.
- **Machine:** Cloud VM (KVM), 4 vCPUs (Intel Xeon @ 2.10 GHz); the server and the benchmark client share them
- **OS / Filesystem:** Linux 6.18 (x86_64), ext4
- **Compiler:** GCC 13.3 (CMake `Release`: `-O3 -DNDEBUG`)

### Methodology
- **Phase 3** is commit `4a4d2be` (hash map); **Phase 4** is the MemTable version. Same compiler and flags.
- Binary protocol, 80% GET / 20% SET, 64-byte values, keyspace pre-populated.
- Each configuration ran 5 rounds. Within a round the two versions ran back to back, alternating which went first, to cancel drift on the shared VM. Tables show the median of the 5 runs.
- Individual runs on this VM vary by up to ±15%, so the per-round paired change is the more reliable comparison.

### Results
| Configuration | Version | Throughput (req/s) | p50 | p99 | p99.9 |
|---|---|---|---|---|---|
| **A:** 8 clients, 10k keys, no WAL, 1M requests | Phase 3 | 215,193 | 20.8 µs | 110.3 µs | 432.7 µs |
| | Phase 4 | 173,964 | 27.1 µs | 125.8 µs | 523.8 µs |
| **B:** 8 clients, 100k keys, no WAL, 1M requests | Phase 3 | 179,044 | 27.1 µs | 128.5 µs | 641.0 µs |
| | Phase 4 | 169,680 | 33.6 µs | 147.5 µs | 598.2 µs |
| **C:** 8 clients, 10k keys, WAL (`fdatasync` per write), 100k requests | Phase 3 | 21,414 | 335.5 µs | 1,348.0 µs | 3,690.4 µs |
| | Phase 4 | 21,383 | 338.2 µs | 1,337.9 µs | 3,584.4 µs |
| **D:** 1 client, 10k keys, no WAL, 200k requests | Phase 3 | 31,528 | 27.7 µs | 65.9 µs | 385.8 µs |
| | Phase 4 | 31,199 | 28.1 µs | 67.9 µs | 362.7 µs |

**Paired throughput change per round (Phase 4 vs Phase 3):**

| Configuration | Rounds 1–5 | Median |
|---|---|---|
| A: 8 clients, 10k keys | −23%, −11%, −3%, −4%, −20% | **−11%** |
| B: 8 clients, 100k keys | −18%, −14%, −9%, −10%, +35% | **−10%** |
| C: 8 clients, WAL | +0%, +1%, −4%, −4%, −3% | **−3%** |
| D: 1 client | −1%, −4%, −2%, +1%, −1% | **−1%** |

### Lookup Cost Without the Network
Single thread, 2 million random lookups of existing keys, each copying a 64-byte value (GCC `-O3`):

| Keys | Hash map (Phase 3) | MemTable (Phase 4) |
|---|---|---|
| 10,000 | 46 ns | 241 ns |
| 100,000 | 87 ns | 596 ns |
| 1,000,000 | 269 ns | 1,579 ns |

### Observations
1. **A single request is not measurably slower.** With one client (D), Phase 4 matches Phase 3 within a few percent: the extra 0.2–0.5 µs per lookup disappears in a ~28 µs round trip.
2. **With 8 concurrent clients, throughput is about 10% lower.** Since a single request is not slower, the drop most likely comes from lock contention. Every operation holds the engine's single mutex, and the tree lookup keeps it held longer, so more requests find it taken. glibc's default mutex puts a waiting thread to sleep, and waking it costs microseconds, which is why median latency rises by ~6 µs and not by the ~0.2 µs the lookup itself adds.
3. **With the WAL on (C), there is no difference:** each write's `fdatasync()` dominates.
4. **Why accept the cost:** sorted keys are what let Phase 5 write the MemTable to disk as a sorted SSTable in one pass, and tombstones keep deletes correct once older data lives on disk. Reducing lock contention (less work under the lock, a writer-preferring reader-writer lock, or a concurrent skip list) belongs to the optimization phase, measured against these numbers.
5. **Phase 3 WAL baseline:** configuration C also provides Phase 3 numbers with `fdatasync` per write on this machine, which the sections above did not include.

---

## Phase 5: SSTables

### Environment
Measured on a different machine from the sections above, so compare numbers only within this section.
- **Machine:** Intel Core Ultra 7 265KF (20 threads), 15 GB RAM; the server and the benchmark client share it
- **OS / Filesystem:** Linux 6.18 (WSL2), ext4; `fdatasync()` takes about 1.2 ms
- **Compiler:** GCC 13.3 (CMake `Release`: `-O3 -DNDEBUG`)

### Phase 4 vs Phase 5 Through the Server
Binary protocol, 80% GET / 20% SET, 64-byte values. All data fits in the MemTable, so this shows whether the new code slows down what Phase 4 could already do. Medians of 5 rounds; within a round the two versions ran back to back, alternating which went first.

| Configuration | Phase 4 (req/s) | Phase 5 (req/s) | Paired change, median |
|---|---|---|---|
| **A:** 8 clients, 10k keys, no WAL, 400k requests | 186,577 | 184,521 | −0.6% |
| **B:** 8 clients, 100k keys, no WAL, 400k requests | 173,976 | 175,473 | +0.8% |
| **C:** 8 clients, 1k keys, WAL on disk, 8k requests | 4,340 | 4,306 | −0.6% |
| **D:** 1 client, 10k keys, no WAL, 50k requests | 34,083 | 34,830 | +3.7% (single rounds vary from −23% to +11%) |
| **E:** 8 clients, 10k keys, WAL on tmpfs, 400k requests | 180,629 | 180,281 | +0.6% |

There is no measurable difference. E keeps the WAL on a RAM disk, where `fdatasync()` is free, to expose the CPU cost of the persistent write path that disk syncs hide in C.

### Storage Engine Without the Network
`kv_storage_benchmark`, medians of 3 runs. The files were in the OS page cache; a read that has to go to the disk takes longer.

**Lookups:** 1 million keys with 100-byte values in 4 SSTables that all cover the whole key range, plus 100,000 other keys in the MemTable.

| Key is... | 1 thread | 8 threads, total |
|---|---|---|
| in the MemTable | 1.1 µs | 0.49 million/s |
| in an SSTable | 3.2 µs | 2.1 million/s |
| in neither | 0.2 µs | 1.9 million/s |

**Write latency:** one client, 6,000 writes of 4 KiB values, `fdatasync()` on every write.

| | p50 | p99 | p99.9 | Max |
|---|---|---|---|---|
| No flushes | 1.16 ms | 1.91 ms | 2.42 ms | 6.4 ms |
| A flush every 4 MiB | 1.14 ms | 1.95 ms | 3.04 ms | 11.4 ms |

**Restart** after 3 million overwrites of the same 10,000 keys:

| | On disk | Restart |
|---|---|---|
| Phase 4 | 369 MiB | 1,158 ms |
| Phase 5 | 55 MiB | 102 ms |

Phase 4 keeps getting slower with every write. Phase 5 replays at most about two MemTables (128 MiB) of log.

### Observations
1. **Missing keys are cheap.** The Bloom filters answer for all four SSTables without reading any of them.
2. **The checksum dominates a lookup in a cached SSTable.** Computing CRC32 one byte at a time, a lookup took 8.3 µs. Processing eight bytes at a time ("slicing-by-8", same checksums) brought it down to 3.2 µs.
3. **SSTable lookups scale with threads; MemTable lookups do not.** The former run without the engine's mutex. The latter hold it, and with 8 threads they spend most of their time waiting for each other. This is the clearest target for the optimization phase.
4. **Flushes run in the background with little effect on writes:** p50 and p99 are unchanged. The slowest writes are those that share the disk with a flush or start a new WAL.

---

## Phase 6: Compaction

Same machine and settings as in Phase 5.

### Phase 5 vs Phase 6 Through the Server
Binary protocol, 64-byte values. Medians of 5 rounds (D: 12 rounds); within a round the two versions ran back to back, alternating which went first.

| Configuration | Phase 5 (req/s) | Phase 6 (req/s) | Paired change, median |
|---|---|---|---|
| **A:** 8 clients, 10k keys, 80% GET, no WAL | 189,734 | 190,467 | +0.2% |
| **B:** 8 clients, 100k keys, 80% GET, no WAL | 179,649 | 179,344 | −0.2% |
| **C:** 8 clients, 1k keys, 80% GET, WAL on disk | 4,379 | 4,280 | −1.4% (single rounds vary from −9% to +2%) |
| **D:** 1 client, 10k keys, 80% GET, no WAL | 38,800 | 39,000 | +0.3% (single rounds vary from −4% to +14%) |
| **E:** 8 clients, 10k keys, 50% GET, data on tmpfs, 1 MiB MemTable | 166,189 | 167,433 | +0.3% |

There is no measurable difference. In A to D, nothing is ever flushed. In E, flushes and compactions run all the time: at the end, Phase 5 had 18 SSTables and Phase 6 had 3.

### Overwrites and Deletes
`kv_storage_benchmark`, 3 runs: medians, or the range where the number depends on when the last compaction ran. 3 million random writes with 100-byte values and a 4 MiB MemTable: 80% overwrite one of 200,000 keys, and the rest create and delete 200,000 others, which are all deleted in the end. That leaves 22 MiB of live data.

| | Phase 5 | Phase 6 |
|---|---|---|
| SSTables | 171 | 3–4 |
| On disk | 346 MiB | 33–42 MiB |
| Time for all writes | 5.2 s | 3.9 s |
| Lookup of a live key | 3.4 µs | 2.5 µs |
| Lookup of a deleted key | 4.9 µs | 1.5 µs |
| Written by flushes | 346 MiB | 346 MiB |
| Written by compactions | – | 920 MiB |

### Write Latency During Compactions
One client, 8,000 writes of 4 KiB values, `fdatasync()` on every write. Medians of 3 runs.

| | p50 | p99 | p99.9 | Max |
|---|---|---|---|---|
| Phase 5, a flush every 4 MiB | 1.1 ms | 1.9 ms | 2.9 ms | 13.3 ms |
| Phase 6, a flush every 4 MiB, with compactions | 1.1 ms | 1.8 ms | 2.9 ms | 15.7 ms |
| Phase 6, while merging 300 MiB over and over | 1.0 ms | 2.9 ms | 4.5 ms | 8.7 ms |

### Observations
1. **The number of files and the disk use no longer depend on how much was ever written**, only on how much is live.
2. **Writing did not get slower, although compactions write more.** A `DELETE` has to look its key up first, and with fewer files that is faster. Here, this outweighs the work of the compactions, which run on another core.
3. **The price is extra disk writes:** every byte flushed was written another 2.7 times by compactions, within the range of the simulated workloads ([storage.md](storage.md#which-tables-to-merge)).
4. **A large merge slows down only the slowest writes,** which have to share the disk with it. Syncing the merged file every 8 MiB matters here: with a single `fsync()` at the end, the slowest write took 65 and 82 ms (2 runs), compared to 6 to 28 ms (6 runs).
