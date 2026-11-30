# MQTT native validation

These tests compile the real ESP-OS C++ wrapper and private coreMQTT v2.3.1 C
backend. They do not replace the MQTT engine with a fake. `ScriptedBroker.h` is
an independent broker-side wire fixture that fragments sends/receives; MQTT Agent
tests reuse it. `tcp` additionally uses `NativeTransport` over a real localhost
TCP listener with bounded accept/read waits. No external broker, Wi-Fi device,
network credentials or downloads are required.

From a compiler-enabled terminal (MSVC x64 developer terminal on Windows):

```text
cmake -S ESPOS/tests/mqtt -B build/mqtt-native -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/mqtt-native
ctest --test-dir build/mqtt-native --output-on-failure
```

Python 3 is used only by the provenance test. C++20 and a C compiler are required.
On Windows with incompatible installed PDB servers, use `-DCMAKE_POLICY_DEFAULT_CMP0141=NEW
-DCMAKE_MSVC_DEBUG_INFORMATION_FORMAT=Embedded` at configure time. Source examples
are also compiled as an object target. Optional JUnit output should use an
absolute path inside the build directory.

- `client`: CONNECT MQTT protocol level 4, fragmented QoS0/1 binary publish,
  SUBSCRIBE/UNSUBSCRIBE and matching ACKs, incoming QoS1 + PUBACK, callbacks and
  reentry rejection, wildcards, refusal and disconnect.
- `failure`: rejected plaintext credentials, explicit opt-in, refused CONNECT,
  illegal session flag, missing/wrong ACKs, invalid SUBACK grant, malformed packet,
  oversized input, bounded timeouts and PINGREQ/PINGRESP keepalive.
- `bounds`: buffer/time/string boundaries, malformed UTF-8/control/NUL and valid
  non-ASCII topics, excessive payload/QoS, giant claimed frame length, invalid
  incoming topic, send/transport failure, incoming callback while awaiting ACK
  and reconnecting to a fresh transport.
- `tcp`: a complete real native TCP CONNECT, QoS1 publish, subscribe and disconnect;
  numeric-host validation and desktop TLS returning `Unsupported`.
- `UpstreamProvenance`: all retained upstream hashes and the private prefix for
  every public backend function.

The three `MQTT_SDK_*` tests compile the production resolver and native transport
against controlled SDK boundaries: dual stack, IPv4-only and DNS-disabled. They
cover numeric bypass, hostname validation, cache/missing/queued DNS results,
queue refusal, four-slot exhaustion, timeout before a queued callback runs,
timeout after DNS starts, late callback retirement, and 100 cross-thread result
transfers. Fake TLS verifies CA/name/nonblocking policy, successful/failing
handshake steps, no-memory cleanup, WANT_READ/WRITE and total deadline failure.
No external DNS or broker is contacted by these tests.

The native suite does not claim an actual encrypted TLS handshake or hardware performance coverage.
The ESP-IDF transport and example are separately compile/linked for ESP32-S3
using ESP-IDF 6.1.1. Trusted CA, wrong certificate, time synchronization and broker
permissions must be validated against the application's real TLS broker.
