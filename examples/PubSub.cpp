#include "PubSub.h"
#include <mqtt/NativeTransport.h>
#include <array>
namespace example {
mqtt::Result mqtt_pubsub(std::string_view address,std::string_view name,
    std::string_view caPem,std::string_view username,std::string_view password) noexcept {
    // Declaration order keeps the borrowed transport alive until Client dies.
    mqtt::NativeTransport transport;
    mqtt::NativeTransportOptions network;
    network.address=address;network.serverName=name;network.caCertificatePem=caPem;
    auto result=transport.open(network);
    if(!result)return result;
    mqtt::Client client;
    mqtt::ConnectOptions options;
    options.clientId="esp-os-panel";options.username=username;options.password=password;
    result=client.connect(transport,options);
    if(!result)return result;
    result=client.subscribe("esp-os/panel/command",mqtt::QoS::AtLeastOnce);
    if(!result)return result;
    constexpr std::array<std::uint8_t,6> online{'o','n','l','i','n','e'};
    result=client.publish("esp-os/panel/status",online,mqtt::QoS::AtLeastOnce,true);
    if(!result)return result;
    result=client.poll(1000);
    if(!result)return result;
    return client.disconnect();
}
}
