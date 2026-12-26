# Storage Engine

How key-value data is stored, flushed and recovered: the Write-Ahead Log (Phase 3), the sorted
MemTable (Phase 4), SSTables with background flushing (Phase 5), and what compaction (Phase 6) must
keep in mind.

Code: `include/storage/` and `src/storage/`.

| File | Contents |
|---|---|
| `storage_engine` | Ties everything together: writes, reads, rotation, flush thread, recovery |
| `memtable` | Sorted in-memory table with tombstones |
| `wal` | Write-ahead log |
| `sstable`, `bloom_filter` | Immutable sorted files and their filters |
| `data_directory` | File names, directory lock, manifest |
| `file_io` | File reads, writes, `fsync` and atomic replacement |

---

## 1. Where the Data Lives

| Component | Where | What it holds |
|---|---|---|
| **Active MemTable** | RAM | The newest writes |
| **Read-only MemTable** | RAM | A full MemTable while it is being flushed; usually absent |
| **WAL**, one per MemTable | Disk | Every write in that MemTable, in order, to rebuild it after a crash |
| **SSTables** | Disk | Older data: one immutable, sorted file per flushed MemTable |

```text
data/
  LOCK            held by the running server, so two servers can't share the directory
  MANIFEST        which SSTables are valid, and which WALs are still needed
  wal-000007.log
  sst-000005.sst
  sst-000003.sst
```

- WALs and SSTables share one sequence of numbers. A new file always gets a higher number than every
  existing one.
- The dataset can be larger than RAM. Memory holds at most about two MemTables, plus each SSTable's
  index and Bloom filter.
- With `--no-wal` there is no directory at all: everything stays in one MemTable and is lost on exit.

**A key can be in several places at once.** The split is by age, not by key: each newer entry hides
the older ones.

---

## 2. Write Path

For `SET key value` and `DELETE key` (`StorageEngine::set` / `StorageEngine::del`):

1. Copy the key and value before anything is written, so an allocation failure changes nothing.
2. Take the engine's mutex.
3. `DELETE` only: if the key does not exist, reply `NOT_FOUND` and log nothing (see [Section 3](#3-read-path)).
4. If the active MemTable is full, [rotate](#rotation).
5. Append the record to the WAL. With `SyncPolicy::EveryWrite` (the server default) it is
   `fdatasync()`ed before continuing. If this fails, the client gets an error and the MemTable is
   untouched.
6. Apply the same change to the MemTable. The only possible failure is running out of memory, which
   terminates the process (`noexcept`). The restart replays the WAL, so memory and disk agree again.
7. Release the mutex and reply `OK`.

**Why one mutex covers both the WAL and the MemTable:** the WAL's record order must equal the order
the MemTable applied the writes. Otherwise a restart could rebuild a different value than the server
had been serving.

### Rotation
The active MemTable is full when **it or its WAL** reaches `memtable_bytes` (`--memtable-mb`, 64 MiB
by default). The WAL counts too because overwriting a key adds to the WAL but not to the MemTable: a
workload that keeps updating the same keys would otherwise never flush.

- Sync the WAL and create a new one. The full MemTable becomes read-only, and an empty one takes over.
- If the previous MemTable is still being flushed, the write **waits**. Writes are arriving faster
  than the disk can take them, and the alternative is unbounded memory use.
- If rotation fails, the write returns an error and nothing changes.

---

## 3. Read Path

`GET key` searches from newest to oldest and stops at the first answer:

```text
active MemTable  →  read-only MemTable  →  SSTables, newest first
```

| Lookup result | Meaning | What happens |
|---|---|---|
| `Found` | The key has a value | Return it |
| `Deleted` | The key has a tombstone | **Stop** and reply `NOT_FOUND` |
| `Absent` | This level knows nothing about the key | Go on to the next level |

Stopping at a tombstone is what keeps a deleted key deleted: an older SSTable may still hold its value.

**`DELETE`** has to know whether the key exists, which may take a disk read. It searches the SSTables
without the mutex, then takes the mutex and checks that memory still says nothing about the key and
that the set of SSTables is still the same. If not, it tries again. So the reply is always correct, and
only one of several concurrent deletes of a key returns `OK`.

---

## 4. MemTable

`std::map<std::string, std::optional<std::string>, std::less<>>`, where `std::nullopt` is a tombstone.

- **Sorted**, so it can be written to an SSTable in a single pass.
- **`std::less<>`** lets lookups use `std::string_view` without building a `std::string`.

### Key Order
Keys are ordered by **unsigned byte value, like `memcmp()`**, in the MemTable and in SSTables:

```text
""  <  "a"  <  "a\0"  <  "ab"  <  "b"  <  "\x80"  <  "\xff"
```

A signed-char comparison would sort bytes `>= 0x80` before `"a"`, and binary searches over a file would
miss those keys.

### Tombstones
`DELETE` stores the key **without a value** instead of erasing it, to hide values in older SSTables.
An empty value is a real value: the binary protocol allows `SET key ""`, and it must not be confused
with a deletion.

### Memory Accounting
`approximate_bytes()` = sum over all entries of `key bytes + value bytes + 128`. The 128 bytes
approximate a `std::map` node plus allocator overhead. They are not written to disk, so with small
values an SSTable is much smaller than the MemTable it came from.

---

## 5. Write-Ahead Log

```text
+--------------+-----------+----------------+----------------+-------+---------+
| CRC32 (4 B)  | Type (1B) | KeyLen (4 B)   | ValLen (4 B)   | Key   | Value   |
+--------------+-----------+----------------+----------------+-------+---------+
  Type: 0x01 = SET, 0x02 = DELETE (ValLen must be 0)
  Integers are big-endian; the CRC32 covers every byte after the CRC field.
```

| Situation | What happens |
|---|---|
| Torn or corrupt record in the newest WAL at startup | Replay stops there and truncates the file |
| Invalid record in an older WAL at startup | The server refuses to start (see [Section 8](#8-recovery)) |
| An append fails partway (e.g. disk full) | The partial record is truncated away; the client gets an error; later writes are unaffected |
| That rollback fails, or `fdatasync()` fails | The WAL refuses all further writes until restart (reads still work) |

After a failed `fdatasync()`, the outcome of that one write is unknown: the client got an error, but
the record may still reappear after a restart. Clients should treat an error on a write like a timeout.

---

## 6. SSTables and Flushing

### File Format
```text
+----------------+     +----------------+--------------+--------+--------+
| Data block 1   | ... | Data block N   | Bloom filter | Index  | Footer |
+----------------+     +----------------+--------------+--------+--------+
  Every part except the footer is followed by the CRC32 of its bytes. Integers are big-endian.

  Entry:   type (1) | key_len (4) | value_len (4) | key | value     type: 0x01 value, 0x02 tombstone
  Index:   per block: key_len (4) | offset (8) | size (4) | last key in the block
  Footer:  filter_offset (8) | filter_size (8) | index_offset (8) | index_size (8) |
           entry_count (8) | version (4) | CRC32 (4) | magic (8)
```

- Entries are sorted, with one entry per key. A block is closed once it holds 4 KiB, so a larger entry
  gets a block of its own.
- The **index** and **Bloom filter** are loaded when the file is opened and stay in RAM.

A lookup asks the filter, binary-searches the index, reads one block, verifies its CRC32 and scans it.

### Bloom Filter
Answers "definitely not in this file" or "maybe". It uses 10 bits per key and 7 probes, so about 1% of
missing keys cost an unnecessary read.

- **Tombstones are in the filter too.** If it hid them, a read would skip this file and find the deleted
  value in an older one.
- The hash (64-bit FNV-1a plus a finalizer) is part of the file format and must never change.
  `std::hash` makes no such promise.

### Corruption
Every byte of an SSTable is covered by a checksum or by the magic number, and damage is **always an
error**. Skipping a damaged file would let an older one answer with a stale value. A damaged footer,
filter or index stops the server from starting; a damaged data block fails the reads that need it.

### Flush
A background thread writes the read-only MemTable to disk, without holding the mutex:

| Step | If the process dies right after it |
|---|---|
| 1. Write the SSTable, `fsync()` it and its directory, reopen it | The file is not in the manifest: a restart deletes it and replays the WAL |
| 2. Replace the manifest: add the SSTable, mark the WAL as no longer needed | **Committed.** A restart uses the SSTable and deletes the WAL |
| 3. Publish the SSTable to readers and drop the MemTable | Same |
| 4. Delete the old WAL | Done |

The WAL goes last, so at every moment the data is on disk in at least one place.

**The manifest** is small and always replaced as a whole: write a temporary file, `fsync()`, `rename()`,
`fsync()` the directory. A crash leaves either the old or the new one. It holds the SSTable numbers,
newest first, and `log_number`: WALs with a smaller number are already in SSTables.

Recording `log_number` matters even though old WALs are deleted anyway. If one survived until newer
SSTables existed, replaying it would put old values on top of newer ones.

| Failure | Response |
|---|---|
| Before the manifest's `rename()`, e.g. disk full | Delete the partial SSTable and try again after a second. Reads and writes go on until the second MemTable is full; then writes get an error. Nothing is lost |
| At or after the `rename()` | Which manifest is on disk is unknown, so keep both the SSTable and the WAL, and stop flushing until a restart. Either manifest works then |

---

## 7. Concurrency

- One `std::mutex` guards the WAL, the active MemTable and the pointers to everything else.
- The read-only MemTable and the SSTables never change. A reader copies their `shared_ptr`s under the
  mutex and uses them without it, so **disk reads never block other clients**, and a flush can finish
  while a reader is still using the old MemTable.
- With `SyncPolicy::EveryWrite`, a write holds the mutex during `fdatasync()`, from tens of microseconds
  to several milliseconds depending on the disk, and concurrent `GET`s wait behind it.
- **The mutex limits lookups in memory.** With 8 threads, they are slower than lookups in SSTables (see
  [benchmarks.md](benchmarks.md#phase-5-sstables)). Possible improvements for the optimization phase:
  group commit, so that the mutex is not held during `fdatasync()`, and a MemTable that readers can
  search without a lock.

---

## 8. Recovery

1. Lock the directory. If another server has it, refuse to start.
2. Read the manifest.
3. Delete SSTables it does not list and WALs below `log_number`: leftovers of an interrupted flush.
4. Open every listed SSTable.
5. Replay the remaining WALs. The newest one with any records becomes the active MemTable. An older one,
   left by an unfinished flush, becomes the read-only MemTable and is flushed in the background.

The result is every acknowledged write. A write that was in progress during the crash is there
completely or not at all.

A restart replays at most about two MemTables of log (2 × 64 MiB by default), however many writes there
have been in total.

**The server refuses to start** instead of silently dropping data when:
- the manifest is damaged, or missing although there are SSTables;
- a listed SSTable is missing or damaged;
- an older WAL has an invalid record. It was synced before the next WAL was used, so this can't be a
  torn write, and later writes have survived.

**Upgrading from Phase 4:** a `kv.wal` in a directory without a manifest is renamed to `wal-000001.log`.
The record format is the same.

---

## 9. Testing

- Every data structure is checked against a simple reference model with thousands of random operations,
  including an engine with a tiny MemTable, so that it flushes and restarts constantly.
- `test_flush_crash.cpp` kills the process with `SIGKILL` at each step of a flush, and kills a server at
  random moments under load, then checks every acknowledged write.
- **Not covered:** power cuts. After `SIGKILL` the kernel still writes out everything the process handed
  to it, so these tests check the order of operations, but can't detect a missing `fsync()`.

---

## 10. Known Limitations (Phase 5)

- **No compaction.** SSTables accumulate, along with overwritten values and tombstones. A lookup may
  have to check the filter of every file, and each file keeps a descriptor open.
- `size()` reads every SSTable. It is only for tests and diagnostics.
- A corrupted record in the **middle** of the newest WAL (e.g. bit rot) is handled like a torn tail:
  replay stops there, and the valid records after it are lost.
- The WAL is replayed into memory as a whole, so the first start after upgrading from a very large
  `kv.wal` needs as much memory as before.

---

## 11. Design Notes for Phase 6 (Compaction)

1. **Drop a tombstone only if no older SSTable can hold the key**, i.e. when the merge includes the
   oldest one that might. Otherwise the deleted value comes back.
2. **Merge only neighbours in age**, and put the result in their place in the manifest's list. From then
   on a higher number no longer means newer data: the manifest's order is what counts.
3. **Commit like a flush:** write the new file, `fsync()`, replace the manifest, publish, and only then
   delete the inputs. Readers that still use them hold a `shared_ptr` and thus an open descriptor, so
   deleting the files is safe.
4. **The manifest has one writer today**, the flush thread. Compaction must take turns with it.
5. `StorageEngine::del()` relies on the `sstables_` pointer changing whenever the set of SSTables does.
   Compaction keeps that true, and only causes an extra search.
