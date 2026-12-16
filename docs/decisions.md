# Architecture & Engineering Decisions

## 1. Single-Threaded Event Loop (`epoll`) vs. Thread-Per-Connection
- **Decision:** Single-threaded non-blocking I/O using Linux `epoll` + `TCP_NODELAY`.
- **Why:** In-memory hash table operations take nanoseconds. Spawning a thread per client introduces mutex contention, cache-line bouncing, and context-switch overhead that costs more than the lookup itself.
- **Trade-off:** CPU-heavy commands block the event loop; all storage operations must remain O(1).

## 2. O(1) LRU via `std::unordered_map` + `std::list::splice`
- **Decision:** Store nodes in `std::list` (front = MRU, back = LRU) and index keys to list iterators in `std::unordered_map`.
- **Why:** `std::list` guarantees iterator stability across insertions, deletions of other nodes, and `splice()` moves. Reordering on `GET`/`SET` rewires 4 pointers with zero heap allocations.
- **Trade-off:** Higher per-node memory overhead than an intrusive list or open-addressed table.

## 3. Lazy TTL Expiration with `std::chrono::steady_clock`
- **Decision:** Check expiration on key access (`GET`, `TTL`, `EXPIRE`) using monotonic `steady_clock`.
- **Why:** `steady_clock` is immune to NTP/wall-clock jumps. Lazy expiration keeps the main loop simple without background timer threads.
- **Limitation:** Unaccessed expired keys remain in RAM until evicted or read (future work: periodic random sampling like Redis).

## 4. RESP2-Formatted AOF Persistence
- **Decision:** Log mutating commands (`SET`, `DEL`, `EXPIRE`, `FLUSHDB`) in length-prefixed RESP2 format.
- **Why:** Binary-safe (spaces and newlines inside values cannot corrupt the log) and reuses the wire protocol format for crash recovery.
- **Trade-off:** Flushing on every write prioritizes durability over peak write throughput; AOF compaction/rewriting is left for `v1.1`.
