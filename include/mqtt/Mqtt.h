#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace mqtt {
enum class Error { None, InvalidArgument, NotConnected, AlreadyConnected, NoMemory,
    Transport, Timeout, Protocol, BrokerRefused, Reentrant, InsecureCredentials, Unsupported };
struct Result {
    Error error{Error::None};
    int backendCode{};
    std::uint16_t packetId{};
    [[nodiscard]] explicit operator bool() const noexcept { return error==Error::None; }
};
[[nodiscard]] std::string_view errorName(Error) noexcept;
enum class QoS : std::uint8_t { AtMostOnce=0, AtLeastOnce=1 };
using Bytes=std::span<const std::uint8_t>;
struct Message {std::string_view topic;Bytes payload;QoS qos{};bool retain{},duplicate{};std::uint16_t packetId{};};
// Views expire when the callback returns. Never call Client operations, close
// its transport, or destroy it in a callback. Agent enqueue/requestStop is safe.
using MessageCallback=void(*)(void*,const Message&) noexcept;
class Transport {
public:
    virtual ~Transport()=default;
    // Nonblocking: positive=bytes transferred, 0=would-block, negative=closed/error.
    virtual std::int32_t send(Bytes) noexcept=0;
    virtual std::int32_t receive(std::span<std::uint8_t>) noexcept=0;
    [[nodiscard]] virtual bool secure()const noexcept=0; // Verified, authenticated TLS.
    virtual void close()noexcept=0;
};
struct ConnectOptions {
    std::string_view clientId;
    std::string_view username{},password{};
    std::uint16_t keepAliveSeconds{60};
    std::uint32_t timeoutMs{3000};
    bool allowPlaintextCredentials{false};
};
struct ClientOptions {
    std::size_t networkBufferBytes{4096}; // 256..65536; bounds incoming packets.
    bool preferExternalBuffer{true};
};
struct ClientImpl;
// MQTT 3.1.1, clean sessions, QoS0/1. One owner serializes every operation.
// A command waits for its matching broker ACK while delivering incoming messages.
// Failure/ACK timeout closes the transport; reconnect starts a new clean session.
class Client final {
    ClientImpl* impl_{};
public:
    Client() noexcept=default;
    ~Client() noexcept;
    Client(const Client&)=delete;
    Client& operator=(const Client&)=delete;
    // Borrow an already-open transport; it must outlive the Client/Agent.
    [[nodiscard]] Result connect(Transport&,const ConnectOptions&,MessageCallback callback=nullptr,
                                 void* callbackContext=nullptr,const ClientOptions& options={}) noexcept;
    [[nodiscard]] Result publish(std::string_view topic,Bytes payload,QoS qos=QoS::AtMostOnce,
                                 bool retain=false,std::uint32_t timeoutMs=3000) noexcept;
    [[nodiscard]] Result subscribe(std::string_view filter,QoS qos=QoS::AtMostOnce,std::uint32_t timeoutMs=3000) noexcept;
    [[nodiscard]] Result unsubscribe(std::string_view filter,std::uint32_t timeoutMs=3000) noexcept;
    // One receive/process iteration when maxWaitMs==0 (at most one RTOS tick
    // when idle). Keep polling regularly for messages and keepalive.
    [[nodiscard]] Result poll(std::uint32_t maxWaitMs=0) noexcept;
    [[nodiscard]] Result disconnect(std::uint32_t timeoutMs=1000) noexcept;
    [[nodiscard]] bool connected()const noexcept;
};
} // namespace mqtt
