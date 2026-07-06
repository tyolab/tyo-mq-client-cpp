cmake_minimum_required(VERSION 3.16)
project(tyo-mq-client-cpp VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(FetchContent)

# Lean build of IXWebSocket: no TLS/zlib needed for plain ws:// brokers.
# Enable IXWEBSOCKET_USE_TLS for wss:// endpoints.
option(TYOMQ_USE_TLS "Build IXWebSocket with TLS (for wss:// servers)" OFF)
set(USE_TLS ${TYOMQ_USE_TLS} CACHE BOOL "" FORCE)
set(USE_ZLIB OFF CACHE BOOL "" FORCE)

FetchContent_Declare(ixwebsocket
    GIT_REPOSITORY https://github.com/machinezone/IXWebSocket.git
    GIT_TAG v11.4.5
    GIT_SHALLOW TRUE)
FetchContent_Declare(nlohmann_json
    URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz)
FetchContent_MakeAvailable(ixwebsocket nlohmann_json)

add_library(tyomq STATIC src/client.cpp)
target_include_directories(tyomq PUBLIC include)
target_link_libraries(tyomq PUBLIC ixwebsocket::ixwebsocket nlohmann_json::nlohmann_json)

option(TYOMQ_BUILD_EXAMPLES "Build examples" ON)
if(TYOMQ_BUILD_EXAMPLES)
    add_executable(pubsub examples/pubsub.cpp)
    target_link_libraries(pubsub PRIVATE tyomq)
endif()
