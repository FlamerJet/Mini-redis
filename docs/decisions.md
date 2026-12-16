# Architecture & Engineering Decisions

## 1. Single-Threaded Event Loop (`epoll`) vs. Thread-Per-Connection
- **Decision:** Single-threaded non-blocking I/O using Linux `epoll` + `TCP_NODELAY`.
- **Why:** In-memory hash table operations take nanoseconds. Spawning a thread per client introduces mutex contention, cache-line bouncing, and context-switch overhead that costs more than the lookup itself.
- **Trade-off:** CPU-heavy commands block the event loop; all storage operations must remain O(1).

## 2. O(1) LRU via `std::unordered_map` + `std::list::splice`
- **Decision:** Store nodes in `std::list` (front = MRU, back = LRU) and index keys to list iterators in `std::unordered_map`.
- **Why:** `std::list` guarantees iterator stability across insertions, deletions of other nodes, and `splice()` moves. Reordering on `GET`/`SET` rewires 4 pointers with zero heap allocations.
- **Trade-off:** Higher per-node memory overhead than an intrusive list or open-addressed table.

## 3. Hybrid Lazy + 10 Hz Active TTL Expiration (`steady_clock`)
- **Decision:** Combine lazy expiration on key access with a 10 Hz adaptive sampling cycle inside the `epoll` loop, backed by an O(1) swap-and-pop vector of volatile keys and monotonic `steady_clock`.
- **Why:** `steady_clock` is immune to NTP/wall-clock jumps. Adaptive sampling (20 random keys, repeating while >25% are expired) reclaims RAM from unread expired keys without background threads or mutexes.

## 4. RESP2 AOF Persistence & `BGREWRITEAOF` via Linux `fork()`
- **Decision:** Log mutating commands in binary-safe RESP2 format, and compact the log asynchronously via `fork()` (Copy-on-Write) + parent write buffering + `fsync()` + atomic POSIX `rename()`.
- **Why:** `fork()` lets the child snapshot live keys while the parent keeps serving clients without locks. Buffering concurrent writes and swapping with `rename()` guarantees zero lost writes and crash safety.

## 5. Primary–Replica Replication (`REPLICAOF` / `PSYNC`)
- **Decision:** Single-threaded asynchronous replication over RESP2. Replicas request a full `PSYNC` snapshot, receive a live write stream (`MSG_NOSIGNAL`), enforce `-READONLY` on client writes, and support instant promotion via `REPLICAOF NO ONE`.
- **Trade-off:** Asynchronous streaming maximizes primary throughput with eventual consistency; partial resync offsets (`psync2`) are left for future work.
