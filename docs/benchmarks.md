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
