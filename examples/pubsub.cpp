// A minimal tyo-mq round trip: one connection produces, another subscribes
// with ACK-enabled durable delivery.
//
// Start a server first (see https://github.com/tyolab/tyo-mq), then:
//
//   ./pubsub http://localhost:17352

#include <tyomq/client.hpp>

#include <condition_variable>
#include <iostream>
#include <mutex>
#include <thread>

int main(int argc, char** argv) {
    const std::string server = argc > 1 ? argv[1] : "http://localhost:17352";

    tyomq::Client consumer(server);
    tyomq::Client producer(server);
    if (!consumer.connect() || !producer.connect()) {
        std::cerr << "could not connect to " << server << "\n";
        return 1;
    }
    // With auth enabled on the server:
    // consumer.authenticate("my-token"); producer.authenticate("my-token");

    consumer.register_consumer("cpp-listener");
    producer.register_producer("cpp-example");

    std::mutex mu;
    std::condition_variable cv;
    bool received = false;

    tyomq::SubscribeOptions opts;
    opts.durable = true;
    opts.ack = true;  // auto-ACKed after the handler returns
    opts.retry_max_attempts = 3;
    opts.retry_delay = "5s";
    opts.retry_backoff = "exponential";

    consumer.subscribe("cpp-example", "order-placed", "cpp-listener", opts,
        [&](const tyomq::json& message, const std::string& from,
            const std::function<void()>&, const tyomq::json& raw) {
            std::cout << "received from " << from << ": " << message.dump()
                      << " (msgId: " << raw.value("msgId", "-") << ")\n";
            {
                std::lock_guard<std::mutex> lock(mu);
                received = true;
            }
            cv.notify_all();
        });

    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    producer.produce("cpp-example", "order-placed",
                     {{"orderId", 1001}, {"total", 129.0}});

    std::unique_lock<std::mutex> lock(mu);
    bool ok = cv.wait_for(lock, std::chrono::seconds(10), [&] { return received; });

    consumer.close();
    producer.close();

    std::cout << (ok ? "round trip OK" : "no message received before timeout")
              << "\n";
    return ok ? 0 : 1;
}
