# Mini-Redis (C++20)

![C++20 Build & Test](https://github.com/FlamerJet/Mini-redis/actions/workflows/ci.yml/badge.svg)

A single-threaded, event-driven, in-memory key-value database server written from scratch in **C++20** for Linux. Compatible with official `redis-cli` and `redis-benchmark` over the RESP2 wire protocol.

## Architecture

```text
[redis-cli / Clients]                           [Replica Node (:6380)]
         │  TCP + RESP2 Wire Protocol                     ▲
         ▼                                                │ PSYNC + Live Write Stream
┌──────────────────────────────┐                          │
│  Network Layer (src/net/)    │  Non-blocking sockets + Linux epoll + TCP_NODELAY
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│  Protocol Layer (protocol/)  │  Stream-safe RESP2 parser & encoder (pipelining)
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐     ┌──────────────────────────────┐
│  Storage Engine (storage/)   │────▶│  Persistence (storage/aof)   │
│  O(1) Hash Map + LRU + TTL   │     │  RESP2 AOF + fork() Rewrite  │
└──────────────────────────────┘     └──────────────────────────────┘
```

See [docs/decisions.md](docs/decisions.md) for the engineering trade-offs behind each layer.

## Core Features (`v2.0.0`)
- **O(1) Storage & LRU Eviction:** `std::unordered_map` indexed directly into `std::list` iterators with zero-allocation `std::list::splice()` promotion.
- **Hybrid Lazy + 10 Hz Active TTL:** Monotonic `std::chrono::steady_clock` expiration with an O(1) swap-and-pop volatile key tracker and Redis-style adaptive sampling.
- **Crash Recovery & `BGREWRITEAOF`:** Binary-safe RESP2 Append-Only File with non-blocking log compaction using Linux `fork()` (Copy-on-Write), concurrent write buffering, `fsync()`, and atomic `rename()`.
- **Primary–Replica Replication:** Live `REPLICAOF` / `PSYNC` full snapshotting, real-time write propagation, `-READONLY` replica enforcement, and `REPLICAOF NO ONE` failover.
- **Non-Blocking Event Loop:** Single-threaded Linux `epoll` TCP server supporting concurrent connections and command pipelining.
- **Supported Commands:** `PING`, `ECHO`, `SET` (with `EX`), `GET`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `DBSIZE`, `FLUSHDB`, `BGREWRITEAOF`, `REPLICAOF`, `PSYNC`, `INFO`, `COMMAND`, `QUIT`.

## Benchmarks (`redis-benchmark`)
Measured locally on Linux loopback (`127.0.0.1:6379`) with 50 concurrent clients:

| Workload | Command | Throughput (req/sec) | Median Latency (`p50`) |
| :--- | :--- | ---: | ---: |
| Standard (`-n 50000 -c 50`) | `SET` | 236,966 | 0.103 ms |
| Standard (`-n 50000 -c 50`) | `GET` | 242,718 | 0.111 ms |
| Pipelined (`-n 100000 -c 50 -P 16`) | `SET` | 1,000,000 | 0.791 ms |
| Pipelined (`-n 100000 -c 50 -P 16`) | `GET` | 3,333,333 | 0.127 ms |

## Build & Run

```bash
# Configure and build (C++20, -O2)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel

# Run unit & integration tests
./build/test_kv_store
./build/test_aof
./build/test_resp
./build/test_replication

# Start primary & replica locally
./build/mini_redis --port 6379 --aof primary.aof
./build/mini_redis --port 6380 --aof replica.aof
# Then run: redis-cli -p 6380 REPLICAOF 127.0.0.1 6379
```

### Docker
```bash
docker build -t mini-redis .
docker run -p 6379:6379 mini-redis
```
