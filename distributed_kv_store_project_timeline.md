# Distributed Key-Value Store — Project Timeline & Implementation Plan

## 1. Project Goal

Build a distributed key-value storage system from scratch in C++ on Linux.

The project is intended to complement the existing HFT exchange project rather than extend it. The HFT project demonstrates low-latency networking, concurrency, lock-free queues, and an event-driven architecture. This project focuses on distributed systems, storage engines, replication, consensus, fault tolerance, and database internals.

### Final target

```text
                         Client
                           |
                           v
                  +------------------+
                  |   KV API / RPC   |
                  +--------+---------+
                           |
                           v
                  +------------------+
                  |   Cluster Node   |
                  |                  |
                  |  Request Handler |
                  |  Raft Consensus  |
                  |  State Machine   |
                  |  Storage Engine  |
                  +--------+---------+
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
          Node 1         Node 2        Node 3
             \             |             /
              +------------+------------+
                   Replicated Log
```

The final system should support:

- `PUT key value`
- `GET key`
- `DELETE key`
- persistence
- crash recovery
- replication
- leader election
- log replication
- fault handling
- benchmarking
- deterministic tests
- failure-injection experiments

---

# 2. What You Should Learn

The project should deliberately cover concepts that are different from the HFT project.

## Systems

- TCP networking
- request/response protocols
- event-driven I/O
- serialization
- connection management
- backpressure
- concurrency

## Storage

- pages
- records
- WAL
- MemTable
- SSTable
- indexing
- B-trees / LSM trees
- compaction
- checksums
- crash recovery

## Distributed Systems

- replication
- consistency
- leader election
- distributed logs
- quorum
- consensus
- Raft
- network partitions
- node failures
- recovery

## Performance Engineering

- throughput
- latency
- p50/p95/p99/p99.9
- disk I/O
- batching
- memory usage
- CPU utilization
- scalability

---

# 3. Development Philosophy

Do **not** try to build the complete distributed database immediately.

Build the system in layers:

```text
Phase 1
Single-node KV server
        |
        v
Phase 2
Persistent storage
        |
        v
Phase 3
Storage engine
        |
        v
Phase 4
Multiple nodes
        |
        v
Phase 5
Replication
        |
        v
Phase 6
Raft consensus
        |
        v
Phase 7
Failure handling
        |
        v
Phase 8
Optimization + benchmarking
```

Every phase should have:

1. implementation
2. unit tests
3. integration tests
4. benchmark
5. documentation

Do not move to the next phase until the current layer is reliable.

---

# 4. Suggested Repository Structure

Create this as a **separate repository** from the HFT project.

```text
distributed-kv-store/
│
├── CMakeLists.txt
├── README.md
├── LICENSE
│
├── include/
│   ├── common/
│   │   ├── types.hpp
│   │   ├── status.hpp
│   │   └── config.hpp
│   │
│   ├── network/
│   │   ├── server.hpp
│   │   ├── connection.hpp
│   │   ├── protocol.hpp
│   │   └── serializer.hpp
│   │
│   ├── storage/
│   │   ├── wal.hpp
│   │   ├── memtable.hpp
│   │   ├── sstable.hpp
│   │   ├── storage_engine.hpp
│   │   └── compaction.hpp
│   │
│   ├── raft/
│   │   ├── raft.hpp
│   │   ├── log.hpp
│   │   ├── state_machine.hpp
│   │   └── messages.hpp
│   │
│   └── cluster/
│       ├── node.hpp
│       ├── cluster.hpp
│       └── membership.hpp
│
├── src/
│   ├── network/
│   ├── storage/
│   ├── raft/
│   └── cluster/
│
├── apps/
│   ├── server.cpp
│   ├── client.cpp
│   └── benchmark.cpp
│
├── tests/
│   ├── unit/
│   ├── integration/
│   ├── raft/
│   └── failure/
│
├── benchmarks/
│
├── configs/
│   ├── node1.conf
│   ├── node2.conf
│   └── node3.conf
│
├── data/
│
└── docs/
    ├── architecture.md
    ├── protocol.md
    ├── storage.md
    ├── raft.md
    └── benchmarks.md
```

The structure can change as the project grows. Avoid creating abstractions before they are needed.

---

# 5. Overall Timeline

A realistic implementation timeline is approximately **12–16 weeks** if this is done alongside coursework.

```text
Weeks 1–2    Foundations + single-node server
Weeks 3–4    Protocol + KV engine
Weeks 5–6    WAL + persistence
Weeks 7–8    MemTable + SSTable + recovery
Weeks 9–10   Multi-node architecture
Weeks 11–13  Raft consensus
Weeks 14–15  Failure handling + testing
Week 16      Benchmarking + optimization + documentation
```

The timeline is flexible. Understanding the mechanisms is more important than finishing according to a calendar.

---

# 6. Phase 0 — Foundations

## Time

~3–5 days

## Learn

Before implementation, study:

- distributed system terminology
- client/server architecture
- RPC
- serialization
- failure models
- replication
- consistency
- quorum
- distributed logs
- leader/follower architecture

Recommended learning:

- Cloud Computing Concepts, Part 1 — UIUC
- Cloud Computing Concepts, Part 2 — UIUC

Do not wait until the course is completely finished before coding.

## Deliverable

Write:

```text
docs/architecture.md
```

containing:

- system goals
- node architecture
- request lifecycle
- data flow
- failure assumptions
- consistency model

---


# 6A. Coursera Courses — Study in Parallel

Do **not** finish all the courses first and then start coding.

The recommended approach is:

```text
Course concept
      ↓
Learn the relevant mechanism
      ↓
Implement that mechanism in the project
      ↓
Test it
      ↓
Experiment / benchmark
```

The courses are therefore mapped to the project phases below.

## Course 1 — Cloud Computing Concepts, Part 1 — UIUC

**Use during: Phase 0 → Phase 2**

[Coursera: Cloud Computing Concepts, Part 1](https://www.coursera.org/learn/cloud-computing)

### Start this first

This is the main distributed-systems foundation course for the project. Its current Coursera page includes a programming assignment on a **Gossip Protocol** and covers distributed-computing concepts. citeturn0search3

### Study it while implementing

| Course topic | Project connection |
|---|---|
| Distributed systems fundamentals | Phase 0 architecture |
| Communication between machines | Phase 1 networking |
| Distributed algorithms | Later cluster design |
| Gossip / distributed communication | Multi-node thinking |
| Faults and distributed failures | Later failure testing |

### Do not wait for course completion

Start:

```text
Course 1
   ↓
Understand distributed-system basics
   ↓
Phase 1: Single-node KV server
```

The course gives the conceptual foundation; the project gives you the implementation experience.

---

# Course 2 — Cloud Computing Concepts: Part 2 — UIUC

**Use during: Phase 3 → Phase 10**

[Coursera: Cloud Computing Concepts: Part 2](https://www.coursera.org/learn/cloud-computing-2)

This is the **most directly aligned course with the distributed portion of the project**.

Coursera currently lists topics including leader election, distributed mutual exclusion, RPC, transactions/concurrency control, replication, and a programming assignment implementing a **fault-tolerant key-value store**. The assignments use C++. citeturn0search2

### Study this while building:

```text
WAL / Storage
      ↓
Multi-node cluster
      ↓
Replication
      ↓
Raft / leader election
      ↓
Fault tolerance
```

### Especially important topics

| Course concept | Project phase |
|---|---|
| RPC | Phase 2 / Phase 6 |
| Leader election | Phase 9 |
| Replication | Phase 8–9 |
| Distributed concurrency | Phase 8–10 |
| Fault tolerance | Phase 11 |
| Distributed failures | Phase 11 |

### Important

Do **not** simply copy the course's KV-store implementation.

Use it to understand the concepts and then build your own architecture.

Your project should eventually be substantially different and include your own storage engine, benchmarking, failure injection, and design decisions.

---

# Course 3 — Foundations of Distributed Database Systems — Johns Hopkins

**Use during: Phase 4 → Phase 6**

[Coursera: Foundations of Distributed Database Systems](https://www.coursera.org/learn/foundations-of-distributed-database-systems)

This is part of Coursera's **Large-Scale Database Systems Specialization**. The current course focuses on distributed database architectures and partitioning strategies for scalability and performance. citeturn0search0turn0search1

### Use it mainly for database/storage thinking

```text
MemTable
   ↓
SSTable
   ↓
Partitioning
   ↓
Multiple nodes
```

Relevant concepts:

- distributed database architecture
- horizontal partitioning
- vertical partitioning
- scalability
- data placement
- distributed query considerations

### When to take it

Do **not** put this before the basic distributed-systems courses.

Take it when you reach:

```text
Phase 4 — MemTable
Phase 5 — SSTable
Phase 6 — Compaction
```

At this point you will have enough implementation context for the database concepts to be meaningful.

---

# Course 4 — Large-Scale Database Systems: Remaining Courses

**Use selectively during: Phase 5 → Phase 13**

The current specialization contains three courses:

1. **Foundations of Distributed Database Systems**
2. **Distributed Query Optimization and Security**
3. **Reliability, Cloud Computing and Machine Learning**

The specialization currently emphasizes distributed database architecture, transaction management, concurrency control, query optimization, reliability, and recovery. citeturn0search1

For this particular project, **do not feel obligated to complete every module**.

## Most relevant

### Reliability, Cloud Computing and Machine Learning

Use the database/reliability portions during:

```text
Phase 3 — WAL
Phase 6 — Compaction
Phase 11 — Failure handling
```

The current course covers transaction management, concurrency control, deadlocks, reliability protocols and recovery algorithms. citeturn0search5

### Distributed Query Optimization and Security

This is **lower priority for the KV-store project**.

It becomes much more relevant if you later extend the project into a database with:

```text
SQL
 ↓
Query Parser
 ↓
Query Optimizer
 ↓
Distributed Query Execution
```

The current course focuses on query optimization, cost evaluation, distributed query optimization, Hadoop/HDFS, and database security. citeturn0search6

Therefore:

```text
For KV Store:
        Optional

For future Database project:
        Highly useful
```

---

# 6B. Exact Course ↔ Project Timeline

Here is the recommended mapping.

```text
WEEK       PROJECT                          COURSE

Week 1     Phase 0                         Course 1
           Foundations                     Distributed basics

Week 2     Phase 1                         Course 1
           Single-node KV                  Networking/distributed concepts

Week 3     Phase 2                         Course 1 → Course 2
           Binary protocol                RPC / distributed communication

Week 4     Phase 3                         Course 2
           WAL                             Transactions / reliability

Week 5     Phase 4                         Course 2 + Course 3
           MemTable                        Distributed data/storage

Week 6     Phase 5                         Course 3
           SSTable                         Database architecture

Week 7     Phase 6                         Course 3
           Compaction                      Reliability / storage

Week 8     Phase 7                         Course 2
           Multi-node cluster              Distributed communication

Week 9     Phase 8                         Course 2
           Replication                     Replication / consistency

Week 10    Phase 9                         Course 2
           Raft: elections                 Leader election

Week 11    Phase 9                         Course 2
           Raft: log replication           Distributed algorithms

Week 12    Phase 10                        Course 2
           Raft + KV state machine         Fault-tolerant KV

Week 13    Phase 11                        Course 2 + Course 3
           Failure injection               Reliability / recovery

Week 14    Phase 12                        Review
           Testing                         All relevant concepts

Week 15    Phase 13                        No new course
           Benchmarking                    Apply what you learned

Week 16    Phase 14–15                     No new course
           Optimization + portfolio        Project completion
```

---

# 6C. Recommended Learning Load

Do not let the courses consume all your project time.

A good weekly split is:

```text
                 10 hours/week
                       |
          +------------+------------+
          |                         |
     Project: 6–7 h             Courses: 3–4 h
          |                         |
          v                         v
      Coding/tests             Lectures/notes
      experiments              assignments
      debugging
```

If you have more time, increase the project rather than taking many courses simultaneously.

The goal is:

> **Course → understand → implement → experiment**

not:

> **Course → certificate → next course**

---

# 6D. Course Priority

For this specific project:

| Priority | Course | Why |
|---|---|---|
| **1** | Cloud Computing Concepts, Part 1 | Distributed-systems foundation |
| **2** | Cloud Computing Concepts: Part 2 | Replication, elections, fault tolerance, distributed KV |
| **3** | Foundations of Distributed Database Systems | Distributed database/storage concepts |
| **4** | Reliability, Cloud Computing and Machine Learning | Recovery, transactions, reliability |
| **5** | Distributed Query Optimization and Security | Useful mainly if the project evolves into a SQL/distributed DB |

### The critical path

If you want to minimize coursework while maximizing project relevance:

```text
Course 1: Part 1
       ↓
Course 2: Part 2
       ↓
Foundations of Distributed DB
       ↓
Project
```

The other database courses are supplementary.

---

# 6E. How to Use Course Assignments

Use the course assignments as **conceptual exercises**, not as your project implementation.

For example:

```text
Course assignment:
Gossip Protocol
       ↓
Understand:
distributed communication
       ↓
Your project:
design node-to-node communication
```

Similarly:

```text
Course:
Fault-tolerant KV store
       ↓
Understand:
replication + failure handling
       ↓
Your project:
implement your own
replication + Raft + storage engine
```

This distinction is important for both learning and portfolio quality.


# 7. Phase 1 — Single-Node KV Server

## Time

~1–2 weeks

Start with the simplest useful system.

```text
Client
  |
  | TCP
  v
+----------------+
| KV Server      |
|                |
| Request Parser |
|      |         |
|      v         |
|  Hash Map      |
+----------------+
```

## Commands

Implement:

```text
SET key value
GET key
DELETE key
```

Example:

```text
SET name Abhijith
OK

GET name
Abhijith

DELETE name
OK
```

## Components

### TCP server

Implement:

- socket creation
- bind
- listen
- accept
- recv
- send
- connection handling

### Request parser

Convert:

```text
SET apple 100
```

into:

```cpp
Command {
    type = SET,
    key = "apple",
    value = "100"
}
```

### KV engine

Initially:

```cpp
std::unordered_map<std::string, std::string>
```

## Tests

Test:

- valid commands
- invalid commands
- missing keys
- empty values
- multiple clients
- concurrent requests
- connection termination

## Benchmark

Measure:

- requests/sec
- average latency
- p50
- p95
- p99

---

# 8. Phase 2 — Binary Protocol

## Time

~3–5 days

Once the text protocol works, replace it with a binary request/response protocol.

Example:

```text
+--------+--------+--------+----------+
| Magic  | Type   | Length | Payload  |
+--------+--------+--------+----------+
```

Example request:

```text
PUT
key = "apple"
value = "100"
```

becomes a serialized byte sequence.

Learn:

- message framing
- endianness
- fixed-width integers
- serialization
- partial TCP reads
- partial TCP writes

The server must correctly handle:

```text
recv() → half message
recv() → remaining message
```

and:

```text
recv() → multiple messages
```

---

# 9. Phase 3 — Write-Ahead Log

## Time

~1 week

The in-memory hash table disappears when the process crashes.

Introduce a WAL:

```text
Client
  |
  v
PUT
  |
  +------> WAL ------> Disk
  |
  v
MemTable
```

## WAL record

A record can conceptually contain:

```text
+----------+--------+-------+---------+
| checksum | type   | key   | value   |
+----------+--------+-------+---------+
```

Implement:

- append
- flush
- record framing
- checksums
- replay

## Recovery

On startup:

```text
Open WAL
   |
Read records
   |
Validate checksum
   |
Replay operations
   |
Reconstruct state
```

Test:

```text
PUT A 10
PUT B 20
PUT C 30

kill server

restart server

GET A → 10
GET B → 20
GET C → 30
```

Also test corrupted/incomplete records.

---

# 10. Phase 4 — MemTable

## Time

~1 week

Replace the basic hash table with a more storage-oriented structure.

Conceptually:

```text
             PUT
              |
              v
            WAL
              |
              v
          MemTable
              |
        size threshold
              |
              v
          Flush disk
```

Possible initial implementation:

```text
std::map
```

Later experiment with:

- skip list
- sorted vector
- custom balanced tree

The important property is that keys are maintained in sorted order so that they can be flushed into an ordered on-disk structure.

---

# 11. Phase 5 — SSTable

## Time

~1–2 weeks

When the MemTable reaches a threshold:

```text
MemTable
   |
   | flush
   v
SSTable
```

An SSTable is an immutable sorted file.

Example:

```text
SSTable:

apple   -> 10
banana  -> 25
cat     -> 30
dog     -> 50
```

Design:

```text
+----------------+
| File Header    |
+----------------+
| Data Blocks    |
+----------------+
| Index          |
+----------------+
| Footer         |
+----------------+
```

Implement:

- sorted records
- block structure
- index
- binary search
- file checksums
- SSTable loading

Reads now become:

```text
GET key
  |
  +--> MemTable
  |
  +--> SSTable 1
  |
  +--> SSTable 2
  |
  +--> SSTable 3
```

---

# 12. Phase 6 — Compaction

## Time

~1 week

Without compaction, SSTables grow indefinitely.

```text
SSTable 1
SSTable 2
SSTable 3
SSTable 4
     |
     | compaction
     v
SSTable N
```

Implement:

- merge of sorted files
- removal of obsolete versions
- deletion markers
- atomic replacement
- background compaction

Measure:

- write amplification
- read amplification
- disk usage
- compaction latency

At this point you have a small persistent storage engine.

---

# 13. Phase 7 — Multi-Node Cluster

## Time

~1 week

Now run:

```text
Node 1 : 9001
Node 2 : 9002
Node 3 : 9003
```

Each node has:

```text
Network
   |
   v
KV Engine
   |
   v
Storage Engine
```

Introduce node configuration:

```text
node_id
address
port
peers
data_directory
```

The cluster should allow nodes to communicate with each other.

---

# 14. Phase 8 — Replication

## Time

~1 week

Initially implement a simple replication mechanism before Raft.

For example:

```text
Client
  |
  v
Node 1
  |
  +------> Node 2
  |
  +------> Node 3
```

Understand the problems this creates:

- What if Node 2 is down?
- What if Node 1 crashes after writing locally but before Node 2?
- What if messages arrive out of order?
- What if a message is duplicated?
- Which copy is authoritative?

This is deliberately temporary.

It gives you the motivation for consensus.

---

# 15. Phase 9 — Raft Consensus

## Time

~2–3 weeks

This is the most important distributed-systems component.

Implement the Raft roles:

```text
Follower
Candidate
Leader
```

## Leader election

```text
Follower
   |
   | election timeout
   v
Candidate
   |
   | majority votes
   v
Leader
```

Implement:

- term
- election timeout
- RequestVote RPC
- vote counting
- leader transition
- heartbeat
- follower transition

## Log replication

```text
Client
  |
  v
Leader
  |
  +---------> Follower 1
  |
  +---------> Follower 2
```

Implement:

- log entries
- AppendEntries RPC
- previous log index
- previous log term
- commit index
- applied index
- majority acknowledgement

---

# 16. Phase 10 — Connect Raft to the KV State Machine

The architecture becomes:

```text
                  Client
                    |
                    v
               KV Request
                    |
                    v
                  Raft
                    |
              replicated log
                    |
                    v
             State Machine
                    |
                    v
              Storage Engine
```

A `PUT` should not simply modify the local database.

Instead:

```text
PUT A 100
   |
   v
Leader
   |
   v
Raft log
   |
   +------> follower
   |
   +------> follower
   |
majority
   |
   v
commit
   |
   v
apply to KV state machine
```

This is the point where the system becomes a real replicated state machine.

---

# 17. Phase 11 — Failure Testing

## Time

~1 week

This phase is extremely important for the project quality.

Do not only test successful execution.

Deliberately introduce failures.

## Leader failure

```text
       Leader
       /    \
      /      \
 Node 2     Node 3

       X
    Leader dies
```

Expected:

```text
Node 2/3 elect new leader
```

## Follower failure

Kill one follower.

The cluster should continue operating if a majority remains available.

## Network partition

Create:

```text
Node 1 --- Node 2

      X network partition X

          Node 3
```

Test whether the system prevents conflicting committed histories.

## Restart

```text
kill Node 2
restart Node 2
```

Node 2 should recover from persistent state and catch up.

## Crash during write

Kill the process at different points:

```text
before WAL write
after WAL write
after log replication
after commit
during SSTable flush
during compaction
```

Check recovery correctness.

---

# 18. Phase 12 — Testing Framework

Create separate test categories.

## Unit tests

```text
WAL
MemTable
SSTable
Raft log
Protocol
Parser
```

## Integration tests

```text
Client → Server
Server → Storage
Raft → State Machine
```

## Cluster tests

```text
3-node cluster
5-node cluster
leader election
replication
restart
```

## Failure tests

```text
kill leader
kill follower
partition network
delay packets
drop packets
duplicate packets
corrupt WAL
```

Automate these tests.

---

# 19. Phase 13 — Benchmarking

Build a dedicated benchmark executable.

Example:

```text
./benchmark \
    --nodes 3 \
    --clients 32 \
    --requests 1000000 \
    --read-ratio 80
```

Measure:

### Throughput

```text
requests / second
```

### Latency

```text
p50
p90
p95
p99
p99.9
max
```

### Workloads

```text
100% GET
100% PUT
50/50 GET/PUT
80/20 GET/PUT
95/5 GET/PUT
```

### Cluster sizes

```text
1 node
3 nodes
5 nodes
```

### Replication

Compare:

```text
local only
replication factor 3
```

---

# 20. Phase 14 — Performance Optimization

Only optimize after measuring.

Possible areas:

## Networking

- epoll
- batching
- connection reuse
- buffer management

## Storage

- WAL batching
- sequential writes
- block size
- indexing
- compaction strategy

## Memory

- allocations
- buffer reuse
- object pools

## Concurrency

- worker threads
- background compaction
- lock contention

## CPU

- profiling
- cache behavior
- serialization cost

Do not blindly introduce lock-free structures just because they were useful in the HFT project.

---

# 21. Phase 15 — Final Architecture

The intended final architecture is approximately:

```text
                           CLIENTS
                              |
                              v
                    +------------------+
                    | Network Layer    |
                    | TCP / Protocol   |
                    +--------+---------+
                             |
                             v
                    +------------------+
                    | Request Handler  |
                    +--------+---------+
                             |
                             v
                    +------------------+
                    |      Raft        |
                    |                  |
                    | Leader Election  |
                    | Log Replication  |
                    | Commit Tracking  |
                    +--------+---------+
                             |
                             v
                    +------------------+
                    |  KV State        |
                    |  Machine         |
                    +--------+---------+
                             |
                             v
                    +------------------+
                    | Storage Engine   |
                    |                  |
                    | WAL              |
                    | MemTable         |
                    | SSTables         |
                    | Compaction       |
                    +------------------+
                             |
                             v
                           DISK
```

With a cluster:

```text
                         Client
                           |
                           v
                      +---------+
                      | Leader  |
                      +----+----+
                           |
              +------------+------------+
              |                         |
              v                         v
        +-----------+             +-----------+
        | Follower  |             | Follower  |
        |  Node 2   |             |  Node 3   |
        +-----------+             +-----------+
              |                         |
              +------------+------------+
                           |
                      replicated log
```

---

# 22. Documentation Requirements

Maintain documentation throughout the project.

## `README.md`

Include:

- project motivation
- features
- architecture
- build instructions
- usage
- benchmark results
- failure tests

## `docs/architecture.md`

Explain:

- components
- threads
- request flow
- node communication

## `docs/storage.md`

Explain:

- WAL
- MemTable
- SSTable
- compaction
- recovery

## `docs/raft.md`

Explain:

- Raft states
- elections
- replication
- commitment
- failure recovery

## `docs/benchmarks.md`

Record:

- hardware
- compiler
- OS
- workload
- configuration
- results
- observations

---

# 23. Milestone Checklist

## Milestone 1 — Basic KV

- [ ] TCP server
- [ ] Client
- [ ] SET
- [ ] GET
- [ ] DELETE
- [ ] Unit tests

## Milestone 2 — Protocol

- [ ] Binary framing
- [ ] Serialization
- [ ] Partial reads
- [ ] Partial writes
- [ ] Protocol tests

## Milestone 3 — Persistence

- [ ] WAL
- [ ] Checksums
- [ ] WAL replay
- [ ] Crash recovery

## Milestone 4 — Storage Engine

- [ ] MemTable
- [ ] SSTable
- [ ] Index
- [ ] Compaction
- [ ] Tombstones

## Milestone 5 — Cluster

- [ ] Multiple nodes
- [ ] Node configuration
- [ ] Node-to-node communication
- [ ] Cluster startup/shutdown

## Milestone 6 — Raft

- [ ] Follower
- [ ] Candidate
- [ ] Leader
- [ ] Elections
- [ ] Heartbeats
- [ ] Log replication
- [ ] Commit index

## Milestone 7 — Fault Tolerance

- [ ] Leader failure
- [ ] Follower failure
- [ ] Network partition
- [ ] Node restart
- [ ] Log recovery
- [ ] State synchronization

## Milestone 8 — Performance

- [ ] Benchmark client
- [ ] Throughput measurements
- [ ] Latency percentiles
- [ ] CPU profiling
- [ ] Storage profiling
- [ ] Scaling experiments

## Milestone 9 — Portfolio

- [ ] Clean README
- [ ] Architecture diagrams
- [ ] Design documentation
- [ ] Benchmark graphs
- [ ] Failure demonstrations
- [ ] Final technical report

---

# 24. What the Finished Project Should Demonstrate

By the end, you should be able to explain, implement, and defend:

### Networking

> How does a request travel from a client to a distributed database?

### Concurrency

> Which operations can execute concurrently and which must be serialized?

### Storage

> How does a key-value pair become persistent on disk?

### Recovery

> What happens if the machine crashes halfway through a write?

### Replication

> How do multiple nodes maintain the same state?

### Consensus

> How do nodes agree on which operations are committed?

### Fault tolerance

> What happens when the leader dies?

### Consistency

> When is a write considered successful?

### Performance

> Where is the bottleneck and how did you measure it?

These questions should become the core of the project's final technical documentation and interview preparation.

---

# 25. Recommended Learning/Implementation Order

Do not follow a "finish all courses → start project" model.

Use this loop:

```text
LEARN
  ↓
UNDERSTAND
  ↓
IMPLEMENT
  ↓
TEST
  ↓
BREAK IT
  ↓
MEASURE
  ↓
OPTIMIZE
  ↓
DOCUMENT
  ↓
NEXT CONCEPT
```

Recommended sequence:

```text
Distributed Systems Basics
          ↓
Single-node KV Server
          ↓
Networking Protocol
          ↓
WAL
          ↓
MemTable
          ↓
SSTable
          ↓
Compaction
          ↓
Multi-node Communication
          ↓
Replication
          ↓
Raft
          ↓
State Machine
          ↓
Failure Injection
          ↓
Benchmarking
          ↓
Optimization
```

---

# 26. Final Project Goal

The final repository should not look like a tutorial implementation.

It should look like an engineering/research project:

```text
distributed-kv-store/
│
├── working implementation
├── automated tests
├── failure-injection tests
├── benchmark suite
├── performance measurements
├── architecture documentation
├── Raft explanation
├── storage-engine explanation
└── experimental results
```

The strongest part of the project will not be the number of features.

It will be your ability to answer:

> **Why was this design chosen?**

> **What alternatives were considered?**

> **What happens when components fail?**

> **How do we know the system is correct?**

> **How does performance change under different workloads?**

> **What did the experiments reveal?**

That is what turns the project into a strong systems/distributed-systems portfolio project.
