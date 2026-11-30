# ESP-OS MQTT client example

Enable **MQTT** in Project Creator. Add `PubSub.cpp` to your application sources
and `mqtt` to its component `REQUIRES`, then call from an application task after
IP acquisition and time synchronization:

```cpp
#include "PubSub.h"

auto result = example::mqtt_pubsub("192.0.2.10", "broker.example.test",
                                     root_ca_pem, "device-user", password);
if (!result) {
    // Report mqtt::errorName(result.error); never log the password or CA key.
}
```

Replace the documentation address and hostname with your broker's numeric
address and certificate name. Supply its trusted CA certificate PEM; this example
uses verified TLS on port 8883 and refuses insecure fallback. The IP must match
the broker reachable on your network. `certificateName` determines both SNI and
certificate name verification. The native transport deliberately does not perform
an unbounded DNS lookup.

The example opens a clean MQTT 3.1.1 session, subscribes to commands, publishes a
retained QoS 1 status, polls for one second, then disconnects. For a permanent
connection keep the objects alive and call `poll` regularly from one owning
task, or use [MQTT Agent](../../docs/mqtt-agent.md). Receiving requires a callback;
see [the full MQTT guide](../docs/mqtt.md). Networking, credentials and automatic
reconnection remain application decisions. There is no boot-time broker connection.
