# MQTT: publish and subscribe

The optional `mqtt` component is ESP-OS's native ESP-IDF C++20 MQTT 3.1.1 client.
It supports clean sessions, QoS 0/1 publish and subscriptions, retained messages,
unsubscribe, incoming callbacks, keepalive and disconnect. The wire state machine
and serializer are the private, unmodified MIT-licensed coreMQTT v2.3.1 backend.
The library alone creates no task or automatic boot connection. Project Creator
can separately configure the automatic MQTT Agent connection service. Wi-Fi, Ethernet and
other IP interfaces can be used after they have an address.

## Enable and connect

For a configured Wi-Fi connection managed at boot, use the
[automatic MQTT Agent setup](mqtt-startup.md). The caller-owned APIs below
remain available in library-only mode and for other network interfaces.

Select **MQTT** in Project Creator or add `mqtt` to your application's component
`REQUIRES`. MQTT uses `grasp`, `esp-tls`, `lwip` and `esp_timer` privately. The
public headers do not expose the backend. Selecting MQTT Agent also includes
MQTT. Project Creator migrates old GUI, remembered-settings and CLI selections
to the ESP-OS MQTT option. The new C++ API is separate from the old raw C API.
Explicit `libraries.core_mqtt` / `libraries.core_mqtt_agent` YAML selections
remain available for applications that still use that legacy API; they do not
silently switch protocols or headers.

```cpp
#include <mqtt/Mqtt.h>
#include <mqtt/NativeTransport.h>

// Keep transport alive longer than client. Both belong to one application task.
static mqtt::NativeTransport transport;
static mqtt::Client client;

void incoming(void*, const mqtt::Message& message) noexcept {
    // Topic/payload are views valid only during this callback. Copy data you
    // need later into application-owned bounded storage. Do not call Client
    // operations or close/destroy client/transport from inside this callback.
}

mqtt::Result connect_broker(std::string_view rootCaPem) {
    mqtt::NativeTransportOptions network;
    network.address = "192.0.2.10"; // Replace with the broker's numeric IP.
    network.serverName = "broker.example.test"; // Certificate name and SNI.
    network.caCertificatePem = rootCaPem;
    // TLS and port 8883 are defaults. No insecure fallback.
    auto result = transport.open(network);
    if (!result) return result;

    mqtt::ConnectOptions session;
    session.clientId = "esp-os-panel-001"; // Unique among connected clients.
    session.username = "panel";
    session.password = "replace-from-secure-storage";
    return client.connect(transport, session, incoming);
}
```

The native transport accepts a numeric IPv4/IPv6 broker address. Supply a separate
TLS certificate name and trusted CA PEM; both are copied into transport-owned
storage. ESP-TLS verifies the certificate chain and name and uses that name for
SNI. Synchronize the device clock before certificate validation. It never enables
`skip_common_name`, disables verification, or retries over plaintext. Its default
connection/handshake timeout is 5000 ms; configurable timeouts must be 1..120000 ms.
The transport deliberately does not resolve hostnames itself. For a broker name,
use the bounded helper before opening it:

```cpp
#include <mqtt/Resolver.h>

mqtt::ResolvedAddress resolved;
auto lookup = mqtt::resolveBrokerAddress("broker.example.test", resolved, 5000);
if (!lookup) return lookup;
network.address = resolved.text.data();
// Keep the certificate name as the original expected broker name.
network.serverName = "broker.example.test";
auto opened = transport.open(network);
```

`resolveBrokerAddress` accepts numeric literals immediately and performs SDK DNS
for ASCII hostnames (1..253 bytes, labels up to 63 bytes). A trailing root dot is
accepted. IP-family support follows lwIP configuration; dual-stack builds try
IPv4 first. The helper uses the device's configured DNS servers after network
initialization and IP acquisition. Run it from an ordinary application task,
not the lwIP TCPIP thread or an interrupt. Hostnames return `Unsupported` if SDK
DNS is disabled; desktop builds support numeric literals only.

The helper's caller timeout is 1..120000 ms. It queues DNS work without waiting
for a TCPIP mailbox slot, then waits on permanent bounded state. Four slots hold
the caller and pending SDK callback references; after timeout a late callback
cannot access a dead stack variable or a reused request. lwIP cannot cancel an
individual query, so the slot remains occupied until its callback retires.
If all four slots are still pending, another lookup returns `NoMemory`; retry
with backoff instead of starting more threads. A DNS failure returns `Transport`,
and failure always clears the output address. Link-local IPv6 scope identifiers
are not supported by this numeric transport.

TLS uses nonblocking ESP-TLS handshake steps and one absolute connection deadline,
so repeated peer handshake records cannot restart a socket timeout indefinitely.
Task scheduling and certificate/cryptographic computation can extend wall-clock
completion beyond the nominal deadline; no peer I/O step intentionally waits
beyond its remaining budget.

For a deliberately trusted plaintext test network:

```cpp
mqtt::NativeTransportOptions network;
network.address = "192.0.2.10";
network.port = 1883;
network.security = mqtt::Security::Plaintext;
```

Username/password CONNECT is rejected over a transport whose `secure()` is false.
The caller may explicitly opt in with `ConnectOptions::allowPlaintextCredentials`;
this exposes the credentials on that network. A custom `Transport` must only
return `secure() == true` for authenticated, verified TLS.

## Publish, receive and maintain the connection

```cpp
#include <array>

constexpr std::array<std::uint8_t,2> value{'2','3'};
auto sent = client.publish("panel/temperature", value,
                           mqtt::QoS::AtLeastOnce, false, 3000);
auto subscribed = client.subscribe("panel/+/command", mqtt::QoS::AtLeastOnce);
// Run regularly from the same owner. Delivers callbacks and handles keepalive.
auto processed = client.poll(20);
auto removed = client.unsubscribe("panel/+/command");
auto closed = client.disconnect();
```

Check each `Result` before proceeding. `errorName(result.error)` provides a stable
name; `backendCode` preserves a backend status for diagnostics. A successful QoS 1
publish waits for its matching PUBACK and reports its nonzero `packetId`.
Subscribe/unsubscribe wait for matching SUBACK/UNSUBACK; a refused subscription
returns `BrokerRefused` and keeps the session connected. An ACK proves the
broker accepted that protocol step, not that another application processed it.
QoS 1 permits duplicate delivery; incoming `Message::duplicate` exposes the DUP
flag. The client sends required PUBACKs for valid received QoS 1 publications.

Operations process incoming traffic while waiting for ACKs, so callbacks may
run inside `publish`, `subscribe`, `unsubscribe` and `poll`. Every operation must
be serialized by one owner. The class is not a general thread-safe client.
`connected()` reads an atomic status but does not grant ownership. Callback
reentry into operations returns `Reentrant`; destroying the active client in a
callback is invalid and aborts. Close, destroy and reconfigure only after calls
and callbacks have finished. The transport is borrowed and must outlive the
client; the client closes it on disconnect, transport/protocol failure or ACK
timeout. Reopen the transport before reconnecting.

`poll(0)` runs one receive/process iteration; on an idle transport it yields for
one RTOS tick (1 ms on the native test platform). Fragmented packets can need
several calls. `poll(n)` continues for approximately `n` ms, including messages
and idle waits. Ordinary expiry returns success. ACK waits and transport errors
instead return a failure and close the session. Scheduling and callback time can
extend a deadline; callbacks and custom transport functions must return promptly.
Default command timeouts are 3000 ms, disconnect 1000 ms; bounds are 1..120000 ms.
The keepalive default is 60 seconds; zero disables it. Poll often enough to service
keepalive and receive PINGRESPs, or the connection will eventually be closed.

For multiple application producers use [MQTT Agent](mqtt-agent.md), which owns
client operations on a worker and copies queued request data. Agent enqueue and
request-stop APIs may be called from the incoming callback; direct client calls
remain forbidden there.

## Bounds, memory and supported scope

The default network buffer is 4096 bytes. `ClientOptions` selects 256..65536 bytes
and optionally internal-only placement; default bulk placement is Grasp
`PreferExternal`, falling back to internal RAM when PSRAM is unavailable. Control
objects and two fixed 16-record QoS tracking arrays stay in internal RAM. New
wrapper-owned allocation uses Grasp. ESP-TLS/socket-owned resources retain their
SDK allocation and release contracts. No global allocator is replaced.

Outgoing packets must fit the selected network buffer (the wrapper reserves a
conservative fixed-header allowance). Oversized incoming frames fail closed as
soon as their header is decoded; no unbounded allocation or payload drain occurs.
Client IDs and usernames are limited to 128 UTF-8 bytes, passwords to 1024 bytes,
and all MQTT strings to protocol length limits. Topics/filters reject invalid
UTF-8, NUL, control characters and malformed wildcards. Passwords are binary
length-delimited data. PUBLISH topics cannot contain `+`/`#`; filter wildcards
must occupy a whole level, and `#` must be last.

This version does not expose MQTT 5, QoS 2, Will messages, persistent sessions,
offline spooling, application-level deduplication, automatic reconnect or broker discovery. DNS lookup is a separate bounded helper. Each connection requests a clean session; a
broker reporting a retained session for it is rejected. Reconnect and resubscribe
explicitly, with application backoff. A lost QoS 1 ACK closes the connection;
it may already have reached the broker, so decide retry semantics at application
level. TLS is implemented by the ESP-IDF transport; desktop native builds offer
plain TCP for local protocol tests and return `Unsupported` for TLS.

## Validation and upstream references

[Native tests](../tests/mqtt) exercise the real pinned state machine through
fragmented broker traffic, malformed/refused/wrong ACKs, callbacks/reentry,
keepalive, packet bounds, timeout failures and a real TCP loopback transaction.
[The example](../examples/mqtt) compiles as ordinary application source.

Protocol authority: [OASIS MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html).
Backend: [FreeRTOS coreMQTT v2.3.1](https://github.com/FreeRTOS/coreMQTT/tree/v2.3.1),
commit `2beef04725328923e05e576b884212d53ec97af7`; source hashes and the retained
MIT license are under `components/mqtt/vendor/coreMQTT`. Backend symbols receive
an ESP-OS-private prefix at compile time so a legacy raw `core_mqtt` component can
coexist without symbol/type leakage.

At the November 2026 integration check, the upstream README still selects v2.3.1
for MQTT 3.1.1 (v5.x implements MQTT 5). The published
[deserialization advisory GHSA-6qh9-r6jp-2wxc](https://github.com/FreeRTOS/coreMQTT/security/advisories/GHSA-6qh9-r6jp-2wxc)
affects v5.0.0 and identifies v5.0.1 as patched; it does not list v2.3.1 as
affected. This is a version/provenance check, not a claim that all future
vulnerabilities are excluded. Monitor upstream advisories when updating firmware.
