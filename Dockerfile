FROM gcc:14-trixie AS builder
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY CMakeLists.txt .
COPY src/ src/
COPY tests/ tests/
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build --parallel

FROM debian:trixie-slim
WORKDIR /app
COPY --from=builder /app/build/mini_redis /usr/local/bin/mini_redis
EXPOSE 6379
ENTRYPOINT ["mini_redis", "--port", "6379", "--aof", "/tmp/appendonly.aof"]
