# ESP-OS MQTT

Optional native ESP-IDF C++20 MQTT 3.1.1 client with verified TLS or explicit
plain TCP, bounded buffers and Grasp ownership. `mqtt/Resolver.h` adds bounded
SDK DNS lookup for broker names while the transport continues to dial numeric
addresses with a separate expected TLS certificate name. See [the guide](docs/mqtt.md),
[example](../../examples/mqtt) and [native protocol tests](../../tests/mqtt).

The private backend is unmodified MIT-licensed coreMQTT v2.3.1, commit
`2beef04725328923e05e576b884212d53ec97af7`. `vendor/coreMQTT/UPSTREAM.json`
records upstream provenance and file hashes. Compiler-only private symbol names
keep this backend separate from legacy `core_mqtt`. No old library checkbox is
required.
