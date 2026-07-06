#include "tyomq/client.hpp"

#include <ixwebsocket/IXWebSocket.h>

#include <algorithm>
#include <iostream>

namespace tyomq {

namespace {

std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return s;
}

std::string ws_url_from(const std::string& server_url) {
    std::string url = server_url;
    if (url.rfind("https://", 0) == 0)
        url = "wss://" + url.substr(8);
    else if (url.rfind("http://", 0) == 0)
        url = "ws://" + url.substr(7);
    else if (url.rfind("ws", 0) != 0)
        url = "ws://" + url;
    while (!url.empty() && url.back() == '/')
        url.pop_back();
    return url + "/socket.io/?EIO=4&transport=websocket";
}

}  // namespace

std::string consume_event_name(const std::string& producer,
                               const std::string& event,
                               const std::string& scope) {
    if (scope == "all")
        return "CONSUME-" + to_lower(producer) + "-TM-ALL";
    return "CONSUME-" + to_lower(producer + "-" + event);
}

Client::Client(std::string server_url) : server_url_(std::move(server_url)) {}

Client::~Client() { close(); }

bool Client::connect(std::chrono::milliseconds timeout) {
    ws_ = std::make_unique<ix::WebSocket>();
    ws_->setUrl(ws_url_from(server_url_));
    ws_->enableAutomaticReconnection();

    ws_->setOnMessageCallback([this](const ix::WebSocketMessagePtr& msg) {
        switch (msg->type) {
            case ix::WebSocketMessageType::Message:
                handle_frame(msg->str);
                break;
            case ix::WebSocketMessageType::Close:
            case ix::WebSocketMessageType::Error:
                connected_ = false;
                break;
            default:
                break;
        }
    });

    ws_->start();

    std::unique_lock<std::mutex> lock(ready_mu_);
    return ready_cv_.wait_for(lock, timeout, [this] { return connected_.load(); });
}

void Client::handle_frame(const std::string& frame) {
    if (frame.empty())
        return;

    switch (frame[0]) {
        case '0':  // Engine.IO OPEN — reply with Socket.IO CONNECT
            send_text("40");
            break;
        case '2':  // Engine.IO PING → PONG
            send_text("3");
            break;
        case '4':  // Engine.IO MESSAGE → Socket.IO packet
            if (frame.size() < 2)
                return;
            if (frame[1] == '0') {  // Socket.IO CONNECTED
                {
                    std::lock_guard<std::mutex> lock(ready_mu_);
                    connected_ = true;
                }
                ready_cv_.notify_all();
            } else if (frame[1] == '2') {  // Socket.IO EVENT
                dispatch(frame.substr(2));
            }
            break;
        default:
            break;
    }
}

void Client::dispatch(const std::string& data) {
    json arr = json::parse(data, nullptr, false);
    if (arr.is_discarded() || !arr.is_array() || arr.empty() || !arr[0].is_string())
        return;

    const std::string name = arr[0].get<std::string>();
    const json payload = arr.size() > 1 ? arr[1] : json();

    // Reassemble large messages before normal dispatch.
    if (name == "CONSUME_CHUNK" && payload.is_object()) {
        std::string handler_event;
        json assembled;
        {
            std::lock_guard<std::mutex> lock(chunks_mu_);
            const std::string id = payload.value("transferId", "");
            const size_t total = payload.value("total", 0);
            const size_t index = payload.value("index", 0);
            if (id.empty() || total == 0 || index >= total)
                return;

            auto& transfer = chunks_[id];
            if (transfer.parts.empty()) {
                transfer.parts.resize(total);
                transfer.event = payload.value("event", "");
            }
            transfer.parts[index] = payload.value("data", "");
            if (++transfer.received < total)
                return;

            std::string full;
            for (const auto& part : transfer.parts)
                full += part;
            handler_event = transfer.event;
            chunks_.erase(id);
            assembled = json::parse(full, nullptr, false);
        }
        if (!assembled.is_discarded())
            deliver(handler_event, assembled);
        return;
    }

    deliver(name, payload);
}

void Client::deliver(const std::string& name, const json& payload) {
    std::vector<Handler> handlers;
    {
        std::lock_guard<std::mutex> lock(handlers_mu_);
        auto it = handlers_.find(name);
        if (it != handlers_.end())
            handlers = it->second;
    }
    for (auto& handler : handlers)
        handler(payload);
}

void Client::on(const std::string& event, Handler handler) {
    std::lock_guard<std::mutex> lock(handlers_mu_);
    handlers_[event].push_back(std::move(handler));
}

void Client::emit(const std::string& event, const json& payload) {
    send_text("42" + json::array({event, payload}).dump());
}

void Client::send_text(const std::string& text) {
    if (ws_)
        ws_->sendText(text);
}

bool Client::authenticate(const std::string& token,
                          std::chrono::milliseconds timeout) {
    auto ok = std::make_shared<std::tuple<std::mutex, std::condition_variable, int>>();
    on("AUTH_OK", [ok](const json&) {
        { std::lock_guard<std::mutex> l(std::get<0>(*ok)); std::get<2>(*ok) = 1; }
        std::get<1>(*ok).notify_all();
    });
    on("AUTH_FAIL", [ok](const json&) {
        { std::lock_guard<std::mutex> l(std::get<0>(*ok)); std::get<2>(*ok) = -1; }
        std::get<1>(*ok).notify_all();
    });
    emit("AUTHENTICATION", json{{"token", token}});
    std::unique_lock<std::mutex> lock(std::get<0>(*ok));
    std::get<1>(*ok).wait_for(lock, timeout, [&] { return std::get<2>(*ok) != 0; });
    return std::get<2>(*ok) == 1;
}

void Client::register_producer(const std::string& name) {
    emit("PRODUCER", json{{"name", name}});
}

void Client::register_consumer(const std::string& name) {
    emit("CONSUMER", json{{"name", name}, {"id", name}, {"consumer_id", name}});
}

void Client::produce(const std::string& from, const std::string& event,
                     const json& message) {
    json payload{{"event", event}, {"message", message}, {"from", from}};
    const std::string full = payload.dump();
    if (full.size() <= kChunkSize) {
        emit("PRODUCE", payload);
        return;
    }
    const size_t total = (full.size() + kChunkSize - 1) / kChunkSize;
    const std::string transfer_id =
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    for (size_t i = 0; i < total; i++) {
        emit("PRODUCE_CHUNK",
             json{{"transferId", transfer_id},
                  {"index", i},
                  {"total", total},
                  {"data", full.substr(i * kChunkSize, kChunkSize)}});
    }
}

void Client::broadcast(const std::string& from, const std::string& event,
                       const json& message, const std::string& kind,
                       const std::string& group) {
    json payload{{"event", event}, {"message", message}, {"from", from},
                 {"method", "broadcast"},
                 {"broadcast", kind == "group" ? "group" : "realm"}};
    if (!group.empty())
        payload["group"] = group;
    emit("PRODUCE", payload);
}

void Client::ack(const std::string& msg_id) {
    emit("ACK", json{{"msgId", msg_id}});
}

void Client::subscribe(const std::string& producer, const std::string& event,
                       const std::string& consumer, const SubscribeOptions& opts,
                       ConsumeHandler handler) {
    std::string who = producer;
    if (opts.mode == "topic" && who.empty())
        who = kAllProducers;

    json payload{{"event", event},
                 {"producer", who},
                 {"consumer", consumer},
                 {"scope", "default"},
                 {"consumer_id", consumer}};
    if (opts.durable) payload["durable"] = true;
    if (opts.ack || opts.manual_ack) payload["ack"] = true;
    if (opts.manual_ack) payload["manual_ack"] = true;
    if (!opts.ack_timeout.empty()) payload["ack_timeout"] = opts.ack_timeout;
    if (opts.retry_max_attempts > 0) {
        json retry{{"max_attempts", opts.retry_max_attempts}};
        if (!opts.retry_delay.empty()) retry["delay"] = opts.retry_delay;
        if (!opts.retry_backoff.empty()) retry["backoff"] = opts.retry_backoff;
        payload["retry"] = retry;
    }
    if (!opts.mode.empty()) payload["mode"] = opts.mode;
    if (!opts.group.empty()) payload["group"] = opts.group;

    const bool auto_ack = (opts.ack || opts.manual_ack) && !opts.manual_ack;

    on(consume_event_name(who, event), [this, handler, auto_ack](const json& obj) {
        const json message = obj.value("message", json());
        const std::string from = obj.value("from", "");
        std::string msg_id = obj.value("msgId", "");
        if (msg_id.empty())
            msg_id = obj.value("msg_id", "");

        auto acked = std::make_shared<std::atomic<bool>>(false);
        const std::string id_copy = msg_id;
        auto ack_fn = [this, acked, id_copy]() {
            if (!id_copy.empty() && !acked->exchange(true))
                ack(id_copy);
        };

        try {
            handler(message, from, ack_fn, obj);
        } catch (const std::exception& e) {
            // No auto-ACK on a failed handler: the server retries on its
            // schedule and dead-letters when attempts are exhausted.
            std::cerr << "tyomq: consume handler failed: " << e.what() << "\n";
            return;
        }
        if (auto_ack)
            ack_fn();
    });

    emit("SUBSCRIBE", payload);
}

void Client::close() {
    if (ws_) {
        ws_->stop();
        ws_.reset();
    }
    connected_ = false;
}

}  // namespace tyomq
