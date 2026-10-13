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

