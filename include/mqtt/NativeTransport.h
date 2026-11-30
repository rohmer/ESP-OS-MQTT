#pragma once
#include "Mqtt.h"
namespace mqtt {
enum class Security { Tls, Plaintext };
struct NativeTransportOptions {
    std::string_view address; // Numeric IPv4/IPv6 literal: no unbounded resolver lookup.
    std::uint16_t port{8883};
    Security security{Security::Tls};
    std::string_view serverName{}; // Required TLS verification name/SNI.
    std::string_view caCertificatePem{}; // Required trust anchor, copied by open().
    std::uint32_t connectTimeoutMs{5000};
};
struct NativeTransportImpl;
// ESP-IDF verified ESP-TLS or native TCP; desktop supports TCP only. Each
// instance has one owner, and must outlive any Client/Agent borrowing it.
class NativeTransport final:public Transport {
    NativeTransportImpl* impl_{};
public:
    NativeTransport()noexcept=default;
    ~NativeTransport()noexcept override;
    NativeTransport(const NativeTransport&)=delete;
    NativeTransport& operator=(const NativeTransport&)=delete;
    [[nodiscard]] Result open(const NativeTransportOptions&)noexcept;
    std::int32_t send(Bytes)noexcept override;
    std::int32_t receive(std::span<std::uint8_t>)noexcept override;
    [[nodiscard]] bool secure()const noexcept override;
    void close()noexcept override;
};
}
