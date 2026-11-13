# Storage Engine

How the key-value data is stored and recovered: the Write-Ahead Log (Phase 3), the sorted
MemTable (Phase 4), and the design decisions Phase 5 (SSTables) must keep.

Code: `include/storage/` (`storage_engine.hpp`, `memtable.hpp`, `wal.hpp`) and `src/storage/`.

---

## 1. Where the Data Lives

| Component | Where | What it holds |
|---|---|---|
| **MemTable** | RAM | The current value — or a tombstone — of every key ever written |
| **WAL** (`data/kv.wal` by default) | Disk | Every `SET` / `DELETE` ever applied, in order |

- **All data is in RAM.** `GET` never touches the disk, and the dataset must fit in memory.
- **The WAL is a list of operations, not a snapshot.** Overwrites and deletes append new records, so
  the file only grows, and a restart replays all of it.
- Phase 5 changes both: a full MemTable is flushed to an on-disk SSTable and its WAL is discarded
  (see [Section 9](#9-design-notes-for-phase-5)).

```text
      SET / DELETE                                   GET
           │                                          │
           ▼                                          ▼
 ┌─────────────────────── StorageEngine (one std::mutex) ───────────────────────┐
 │  1. append record to WAL, fdatasync()          lookup in MemTable            │
 │  2. apply the same change to the MemTable      → Found / Deleted / Absent    │
 └──────────┬──────────────────────────┬──────────────────────────────────────────┘
            ▼                          ▼
     WAL file (disk)            MemTable (RAM)
```

---

## 2. Write Path

For `SET key value` and `DELETE key` (`StorageEngine::set` / `StorageEngine::del`):

1. Copy the key (and value) — before anything is written, so an allocation failure changes nothing.
2. Take the engine's mutex.
3. `DELETE` only: if the key is not live in the MemTable, reply `NOT_FOUND` and log nothing.
4. Append the record to the WAL. With `SyncPolicy::EveryWrite` (the server default) it is
   `fdatasync()`ed before continuing. If this fails, the client gets an error and the MemTable is
   untouched.
5. Apply the same change to the MemTable (`put`, or a tombstone for `DELETE`). This step cannot fail
   halfway: its only possible failure is running out of memory, which terminates the process
   (`noexcept`). The restart replays the WAL, so memory and disk agree again.
6. Release the mutex and reply `OK`.

**Why one mutex covers both the WAL and the MemTable:** the WAL's record order must equal the order
the MemTable applied the writes. If two writes to the same key could reach the WAL and the MemTable in
different orders, a restart would rebuild a different value than the server had been serving.

---

## 3. Read Path

`GET key` takes the mutex and asks the MemTable, which answers one of three ways:

| Lookup result | Meaning | Reply |
|---|---|---|
| `Found` | The key has a value | the value |
| `Deleted` | The key has a tombstone | `NOT_FOUND` |
| `Absent` | The MemTable knows nothing about the key | `NOT_FOUND` |

In Phase 4, `Deleted` and `Absent` look the same to clients. The distinction exists for Phase 5: a
read must **stop** at `Deleted`, and only `Absent` may continue to older data on disk.

---

## 4. MemTable

### Data Structure
`std::map<std::string, std::optional<std::string>, std::less<>>` — a value of `std::nullopt` is a
tombstone.

- **Sorted**, so Phase 5 can write it to disk as a sorted file in a single pass.
- **`std::less<>`** (a transparent comparator) lets lookups use `std::string_view` without building
  a `std::string`.

| Alternative | Why not (yet) |
|---|---|
| Hash map (Phases 1–3) | No key order: flushing would need a full sort |
| Skip list (LevelDB's choice) | Lets readers avoid the lock, but far harder to get right. Revisit in the optimization phase if the lock is measured to be the bottleneck |
| Sorted vector | O(n) inserts |

### Key Order
Keys are ordered by **unsigned byte value, like `memcmp()`** — `std::string`'s own ordering:

```text
""  <  "a"  <  "a\0"  <  "ab"  <  "b"  <  "\x80"  <  "\xff"
```

SSTables (Phase 5) must compare keys exactly the same way. A signed-char comparison would sort bytes
`>= 0x80` before `"a"`, and binary searches over the file would miss those keys. The order is pinned
by `MemTableTest.IteratesInUnsignedByteOrderIncludingTombstones`.

### Tombstones
`DELETE` stores the key **without a value** instead of erasing it.

- Once older values live in SSTables (Phase 5), the tombstone is what hides them. Erasing the key
  from the MemTable would make the deleted value reappear.
- `remove()` records a tombstone even for a key the MemTable has never held, since in Phase 5 that
  key may exist on disk.
- **An empty value is a real value.** The binary protocol allows `SET key ""`, and it must not be
  confused with a deletion — which is why a tombstone is `std::nullopt`, not `""`.

### Memory Accounting
`approximate_bytes()` = sum over all entries of `key bytes + value bytes + 128`.

- The 128-byte per-entry overhead approximates a `std::map` node (104 bytes with libstdc++) plus
  allocator overhead. Tombstones count as `key bytes + 128`.
- Phase 5 will flush the MemTable to disk when this crosses a configured size.
- The counters change only after an insertion has succeeded, so they cannot drift.
  `MemTableTest.RandomOperationsMatchReferenceModel` recomputes them from scratch after each of
  20,000 random operations.

### Exception Safety
If `put()` or `remove()` throws (only `std::bad_alloc` is possible), the table and its counters are
unchanged.

---

## 5. Write-Ahead Log

Record layout (all integers big-endian; the CRC32 covers every byte after the CRC field):

```text
+--------------+-----------+----------------+----------------+-------+---------+
| CRC32 (4 B)  | Type (1B) | KeyLen (4 B)   | ValLen (4 B)   | Key   | Value   |
+--------------+-----------+----------------+----------------+-------+---------+
  Type: 0x01 = SET, 0x02 = DELETE (ValLen must be 0)
```

Failure handling (details in `include/storage/wal.hpp`):

| Situation | What happens |
|---|---|
| Torn or corrupt record at startup | Replay stops at the first invalid record and truncates the file there |
| An append fails partway (e.g. disk full) | The partial record is truncated away; the client gets an error; later writes are unaffected |
| That rollback fails, or `fdatasync()` fails | The WAL refuses all further writes until restart (reads still work) |
| A WAL that already has data | Must be replayed before anything is appended to it |

After a failed `fdatasync()`, the outcome of that one write is unknown: the client got an error, but
the record may still reappear after a restart. Clients should treat an error on a write like a
timeout.

---

## 6. Recovery

On startup, `StorageEngine` opens the WAL and replays every valid record, in order, into an empty
MemTable: `SET` → `put`, `DELETE` → tombstone. The result is exactly the state the server was
serving when it stopped (or crashed), minus any torn record at the tail.

Restart time and WAL size grow with the number of **writes**, not the number of keys.

---

## 7. Concurrency

- One `std::mutex` guards the WAL and the MemTable for every operation.
- With `SyncPolicy::EveryWrite`, a write holds the mutex during `fdatasync()` — from tens of
  microseconds to several milliseconds depending on the disk — and concurrent `GET`s wait behind it.
- **Measured cost of the sorted map:** with one client, Phase 4 performs the same as Phase 3. With 8
  concurrent clients, throughput is about 10% lower, most likely because the slower tree lookup
  lengthens the time the mutex is held, and threads that find it taken are put to sleep. See
  [benchmarks.md](benchmarks.md#phase-4-sorted-memtable-vs-phase-3-hash-map).
- **Why not `std::shared_mutex` now:** on Linux, libstdc++'s `std::shared_mutex` uses glibc's default
  reader-preferring rwlock, so under a constant read-heavy load writers can wait indefinitely. A safe
  improvement (a writer-preferring lock, group commit, or a lock-free MemTable) belongs in the
  optimization phase, measured first.

---

## 8. Known Limitations (Phase 4)

- The whole dataset must fit in RAM.
- The WAL grows without bound, and a restart replays all of it.
- Tombstones are never removed (replay recreates them): each deleted key keeps using
  `key bytes + 128` bytes until Phase 5 flushes the MemTable.
- A corrupted record in the **middle** of the WAL (e.g. disk bit rot) is handled like a torn tail:
  replay stops there, and the valid records after it are truncated away.

---

## 9. Design Notes for Phase 5

Decided now, so Phase 4 does not need to be redone:

1. **One WAL file per MemTable.** When the MemTable is full, it becomes read-only, and a new MemTable
   with a new WAL file takes new writes. The old WAL is deleted only after its SSTable is safely on
   disk. Do **not** use `Wal::clear()` for this: truncating a single shared WAL would lose writes that
   arrive during the flush, and truncating before the SSTable is durable loses data on a crash.
2. **Flush commit order:** write the SSTable to a temporary file → `fsync` → `rename` into place →
   `fsync` the directory → record the new table → only then delete the old WAL.
3. **Read order:** active MemTable → read-only MemTable being flushed → SSTables, newest first. Stop at
   the first `Found` **or** `Deleted`.
4. **Key order:** SSTables compare keys as unsigned bytes (`memcmp`), exactly like the MemTable.
5. **`DELETE` replying `NOT_FOUND`** will require checking every level, including disk reads. Decide
   then whether to keep that reply.
6. **`StorageEngine::size()`** can no longer be exact without merging every level; it becomes
   approximate or test-only.
7. **Compaction (Phase 6)** drops a tombstone once no older table can still hold that key.
