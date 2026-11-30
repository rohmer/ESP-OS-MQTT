#pragma once
#include "Mqtt.h"
#include <array>
namespace mqtt {
struct ResolvedAddress {
    std::array<char,64> text{}; // NUL-terminated numeric IPv4 or IPv6 on success.
};
// Bounded ESP-IDF DNS lookup, IPv4-first when both families are available.
// Call from an application task after esp_netif initialization/IP acquisition,
// never the lwIP TCPIP task, an ISR or a message callback. Output is cleared on
// failure. Timeout does not cancel lwIP; permanent bounded slots retain late
// callback ownership safely. Four concurrent/pending lookups are supported.
// Numeric literals bypass DNS. Desktop names return Unsupported; the native
// validation harness exercises the ESP-IDF callback path with controlled DNS.
[[nodiscard]] Result resolveBrokerAddress(std::string_view host,ResolvedAddress& output,
                                        std::uint32_t timeoutMs=5000) noexcept;
}
