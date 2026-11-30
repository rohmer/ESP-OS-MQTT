#pragma once
#include <mqtt/Mqtt.h>
#include <string_view>
namespace example {
// Call from a normal application task after the network has an IP and the
// wall clock is valid for X.509 checks. The CA PEM is borrowed until return.
// Connects with verified TLS, subscribes, publishes, polls for one second and
// disconnects. No Wi-Fi setup, DNS lookup, worker or boot hook is created.
[[nodiscard]] mqtt::Result mqtt_pubsub(std::string_view brokerAddress,
    std::string_view certificateName,std::string_view caPem,
    std::string_view username={},std::string_view password={}) noexcept;
}
