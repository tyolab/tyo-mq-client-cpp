# tyo-mq-client-cpp

A C++17 client for **[tyo-mq](https://github.com/tyolab/tyo-mq)** — the
distributed pub/sub messaging service with durable delivery (ACK / retry /
dead-letter queue), MQTT-style topic wildcards, consumer groups, and
multi-tenant auth realms.

The client implements the Socket.IO v4 protocol directly on
[IXWebSocket](https://github.com/machinezone/IXWebSocket) (with
[nlohmann/json](https://github.com/nlohmann/json)) — no Socket.IO library
dependency, and both dependencies are pulled automatically via CMake
`FetchContent`.

## Build

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

Or consume it from your own CMake project:

```cmake
FetchContent_Declare(tyomq
    GIT_REPOSITORY https://github.com/tyolab/tyo-mq-client-cpp.git
    GIT_TAG master)
FetchContent_MakeAvailable(tyomq)
target_link_libraries(your_target PRIVATE tyomq)
```

Enable `-DTYOMQ_USE_TLS=ON` for `wss://` servers. You'll need a running
tyo-mq server — see the [server repo](https://github.com/tyolab/tyo-mq).

## Quick start

```cpp
#include <tyomq/client.hpp>

tyomq::Client client("http://localhost:17352");
client.connect();
// with auth enabled on the server:
// client.authenticate("my-token");

// produce
client.register_producer("order-service");
client.produce("order-service", "order-placed", {{"orderId", 1001}});

// subscribe (durable + auto-ACK, on another connection)
tyomq::Client consumer("http://localhost:17352");
consumer.connect();
consumer.register_consumer("email-service");

tyomq::SubscribeOptions opts;
opts.durable = true;
opts.ack = true;
opts.retry_max_attempts = 3;
opts.retry_delay = "5s";
opts.retry_backoff = "exponential";

consumer.subscribe("order-service", "order-placed", "email-service", opts,
    [](const tyomq::json& message, const std::string& from,
       const std::function<void()>& ack, const tyomq::json& raw) {
        std::cout << "order event: " << message.dump() << "\n";
    });
```

A handler that throws is **not** acknowledged — the server re-delivers on the
retry schedule and dead-letters the message when attempts run out. For full
control set `opts.manual_ack = true` (plus `opts.ack_timeout = "30s"`) and
call the handler's `ack` argument once the work truly succeeded.

## Topics, groups, broadcast

```cpp
// MQTT-style wildcards: + is one level, # is the rest
tyomq::SubscribeOptions topic;
topic.mode = "topic";
consumer.subscribe("", "orders/+/status", "dashboard", topic, handler);

// consumer groups load-balance across workers
tyomq::SubscribeOptions grouped;
grouped.group = "workers";
consumer.subscribe("dispatcher", "jobs", "worker-1", grouped, handler);

// broadcast one copy to every realm member, or every group member
client.broadcast("control", "announcement", {{"notice", "maintenance"}});
client.broadcast("control", "reload", data, "group", "workers");
```

Large messages are chunked automatically in both directions (256 KB frames),
matching the Node.js client. Anything the helpers don't cover is one
`emit(event, payload)` / `on(event, handler)` away — the wire protocol is
documented in the [server repo](https://github.com/tyolab/tyo-mq).

## Example

```bash
./build/pubsub http://localhost:17352
```

`examples/pubsub.cpp` is a complete round trip (durable + auto-ACK).

## Other clients

Node.js (and browsers) ships with the [server package](https://github.com/tyolab/tyo-mq);
see also [Python](https://github.com/tyolab/tyo-mq-client-python),
[Go](https://github.com/tyolab/tyo-mq-client-go),
[Rust](https://github.com/tyolab/tyo-mq-client-rust),
[Ruby](https://github.com/tyolab/tyo-mq-client-ruby),
[Java](https://github.com/tyolab/tyo-mq-client-java), and
[C#](https://github.com/tyolab/tyo-mq-client-csharp).

All clients are exercised together by the cross-language
[conformance suite](https://github.com/tyolab/tyo-mq-conformance), which runs
the same pub/sub, durable-delivery, topic, group, and auth scenarios against
every client (and every producer/consumer language pair) and publishes the
resulting matrix.

## License

Apache-2.0. Built by [TYO Lab](https://tyo.com.au).
