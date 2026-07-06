// tyomq::Client — a C++17 client for the tyo-mq messaging service.
//
// Transport: Engine.IO v4 over WebSocket, then Socket.IO v4 events
// (wire format: 42["event_name",{...payload...}]), implemented directly on
// IXWebSocket — no Socket.IO library dependency.
//
// See https://github.com/tyolab/tyo-mq for the server.

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

namespace ix { class WebSocket; }

namespace tyomq {

using json = nlohmann::json;

/// Called when a matching Socket.IO event is received.
using Handler = std::function<void(const json& payload)>;

/// Well-known protocol constants.
constexpr int kDefaultPort = 17352;
constexpr const char* kAllProducers = "TYO-MQ-ALL";
constexpr size_t kChunkSize = 256 * 1024;  // matches the JS client/server

/// The Socket.IO event on which deliveries for a subscription arrive.
///   scope "" (default) → "CONSUME-<lower(producer-event)>"
///   scope "all"        → "CONSUME-<lower(producer)>-TM-ALL"
std::string consume_event_name(const std::string& producer,
                               const std::string& event,
                               const std::string& scope = "");

/// Optional delivery semantics for a subscription. Defaults give plain
/// fire-and-forget delivery; durable + ack turn on guaranteed delivery with
/// server-side queuing, retries, and dead-lettering.
struct SubscribeOptions {
    bool durable = false;
    bool ack = false;          ///< auto-ACK after the handler returns
    bool manual_ack = false;   ///< the handler must call ack() itself
    std::string ack_timeout;   ///< e.g. "30s"
    int retry_max_attempts = 0;
    std::string retry_delay;   ///< e.g. "5s"
    std::string retry_backoff; ///< "exponential"
    std::string mode;          ///< "topic" for MQTT-style patterns (+, #)
    std::string group;         ///< consumer group name
};

/// Receives one delivered message. `ack` is a no-op unless the subscription
/// enabled ACK; with auto-ACK it is called for you after the handler returns.
using ConsumeHandler = std::function<void(const json& message,
                                          const std::string& from,
                                          const std::function<void()>& ack,
                                          const json& raw)>;

class Client {
public:
    /// server_url e.g. "http://localhost:17352". The client speaks
    /// ws:// (or wss:// for https URLs).
    explicit Client(std::string server_url);
    ~Client();

    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    /// Connects and blocks until the Socket.IO namespace is joined (or the
    /// timeout passes). Returns false on timeout. A background thread then
    /// services the connection until close().
    bool connect(std::chrono::milliseconds timeout = std::chrono::seconds(10));

    /// Sends AUTHENTICATION and waits for AUTH_OK / AUTH_FAIL. Required
    /// before registering when the server runs with auth enabled.
    bool authenticate(const std::string& token,
                      std::chrono::milliseconds timeout = std::chrono::seconds(5));

    /// Registers a handler for a raw Socket.IO event name.
    void on(const std::string& event, Handler handler);

    /// Emits a raw Socket.IO event.
    void emit(const std::string& event, const json& payload);

    // ── high-level helpers ──────────────────────────────────────────────

    void register_producer(const std::string& name);
    void register_consumer(const std::string& name);

    /// Fire-and-forget publish. Large payloads are split into
    /// PRODUCE_CHUNK frames automatically.
    void produce(const std::string& from, const std::string& event,
                 const json& message);

    /// Broadcast one copy to every realm member ("realm") or every member
    /// of a consumer group ("group").
    void broadcast(const std::string& from, const std::string& event,
                   const json& message, const std::string& kind = "realm",
                   const std::string& group = "");

    /// Acknowledges one ACK-enabled delivery.
    void ack(const std::string& msg_id);

    /// Subscribes `consumer` to `event` from `producer` and dispatches
    /// deliveries to `handler`. With opts.mode == "topic" and an empty
    /// producer, the pattern matches events from any producer.
    void subscribe(const std::string& producer, const std::string& event,
                   const std::string& consumer, const SubscribeOptions& opts,
                   ConsumeHandler handler);

    void close();
    bool connected() const { return connected_; }

private:
    void handle_frame(const std::string& frame);
    void dispatch(const std::string& data);
    void deliver(const std::string& name, const json& payload);
    void send_text(const std::string& text);

    std::string server_url_;
    std::unique_ptr<ix::WebSocket> ws_;

    std::mutex handlers_mu_;
    std::map<std::string, std::vector<Handler>> handlers_;

    std::atomic<bool> connected_{false};
    std::mutex ready_mu_;
    std::condition_variable ready_cv_;

    // CONSUME_CHUNK reassembly: transferId → (event, parts, received)
    struct ChunkTransfer {
        std::string event;
        std::vector<std::string> parts;
        size_t received = 0;
    };
    std::mutex chunks_mu_;
    std::map<std::string, ChunkTransfer> chunks_;
};

}  // namespace tyomq
