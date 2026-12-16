cmake_minimum_required(VERSION 3.16)
project(mini_redis LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_compile_options(-Wall -Wextra -Wpedantic -O2)

add_library(kv_core
    src/storage/kv_store.cpp
    src/storage/aof.cpp
    src/protocol/resp.cpp
    src/net/server.cpp
)
target_include_directories(kv_core PUBLIC src)

add_executable(mini_redis src/main.cpp)
target_link_libraries(mini_redis PRIVATE kv_core)

add_executable(test_kv_store tests/test_kv_store.cpp)
target_link_libraries(test_kv_store PRIVATE kv_core)

add_executable(test_aof tests/test_aof.cpp)
target_link_libraries(test_aof PRIVATE kv_core)

add_executable(test_resp tests/test_resp.cpp)
target_link_libraries(test_resp PRIVATE kv_core)

find_package(Threads REQUIRED)
add_executable(test_replication tests/test_replication.cpp)
target_link_libraries(test_replication PRIVATE kv_core Threads::Threads)
