#include "ScriptedBroker.h"
#include <mqtt/NativeTransport.h>
#include <array>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <thread>
#ifdef _WIN32
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
using Socket=SOCKET;using Length=int;constexpr Socket invalid=INVALID_SOCKET;void release(Socket s){closesocket(s);}
#else
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <unistd.h>
using Socket=int;using Length=socklen_t;constexpr Socket invalid=-1;void release(Socket s){::close(s);}
#endif
namespace {
unsigned checks{};
#define CHECK(x) do{++checks;if(!(x))throw std::runtime_error(std::string("line ")+std::to_string(__LINE__)+": "+#x);}while(false)
auto options(){mqtt::ConnectOptions o;o.clientId="esp-os-test";o.timeoutMs=100;return o;}
struct CallbackState{mqtt::Client* client{};unsigned calls{};std::string topic;std::vector<std::uint8_t> bytes;mqtt::Result recursive;};
void message(void* data,const mqtt::Message& message)noexcept{auto& s=*static_cast<CallbackState*>(data);++s.calls;s.topic=message.topic;s.bytes.assign(message.payload.begin(),message.payload.end());s.recursive=s.client->publish("recursive",{});}
void clientTests(){ScriptedBroker broker;mqtt::Client client;CallbackState state{&client};CHECK(client.connect(broker,options(),message,&state));CHECK(client.connected()&&broker.valid&&broker.connects==1);CHECK(client.connect(broker,options()).error==mqtt::Error::AlreadyConnected);
    std::array<std::uint8_t,4> binary{0,1,2,255};CHECK(client.publish("device/temperature",binary));CHECK(broker.publishes==1&&broker.lastTopic=="device/temperature"&&broker.lastPayload==std::vector<std::uint8_t>(binary.begin(),binary.end()));
    auto publish=client.publish("device/qos1",binary,mqtt::QoS::AtLeastOnce,false,100);CHECK(publish&&publish.packetId!=0);
    CHECK(client.subscribe("device/+/value",mqtt::QoS::AtLeastOnce,100));CHECK(client.unsubscribe("device/+/value",100));
    broker.message("device/value",binary,0x1234);CHECK(client.poll(20));CHECK(state.calls==1&&state.topic=="device/value"&&state.bytes==std::vector<std::uint8_t>(binary.begin(),binary.end()));CHECK(state.recursive.error==mqtt::Error::Reentrant);CHECK(broker.incomingAcks==1&&broker.lastAck==0x1234);
    for(const auto* bad:{"","a/#","a/+","a\n"})CHECK(client.publish(bad,{}).error==mqtt::Error::InvalidArgument);
    for(const auto* bad:{"a#","a/+b","a/#/c","a/b+"})CHECK(client.subscribe(bad).error==mqtt::Error::InvalidArgument);
    CHECK(client.subscribe("#"));CHECK(client.subscribe("+/value"));CHECK(client.publish(std::string_view("bad\0name",8),{}).error==mqtt::Error::InvalidArgument);
    broker.suback=0x80;CHECK(client.subscribe("denied").error==mqtt::Error::BrokerRefused);CHECK(client.connected());
    CHECK(client.disconnect());CHECK(!client.connected()&&broker.closed&&broker.disconnects==1);CHECK(client.poll().error==mqtt::Error::NotConnected);
}
void failureTests(){
    {ScriptedBroker b;b.verified=false;mqtt::Client c;auto o=options();o.username="user";o.password="secret";CHECK(c.connect(b,o).error==mqtt::Error::InsecureCredentials);CHECK(b.connects==0&&!b.closed);o.allowPlaintextCredentials=true;CHECK(c.connect(b,o));CHECK(c.disconnect());}
    {ScriptedBroker b;mqtt::Client c;auto o=options();o.password="secret";CHECK(c.connect(b,o).error==mqtt::Error::InvalidArgument);CHECK(b.connects==0);}
    {ScriptedBroker b;b.connack=5;mqtt::Client c;CHECK(c.connect(b,options()).error==mqtt::Error::BrokerRefused);CHECK(!c.connected()&&b.closed);}
    {ScriptedBroker b;b.sessionPresent=true;mqtt::Client c;CHECK(!c.connect(b,options()));CHECK(!c.connected()&&b.closed);}
    {ScriptedBroker b;b.dropAcks=true;mqtt::Client c;auto o=options();o.timeoutMs=10;auto r=c.connect(b,o);CHECK(!r&&b.closed);}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));b.dropAcks=true;auto start=std::chrono::steady_clock::now();auto r=c.publish("ack/timeout",{},mqtt::QoS::AtLeastOnce,false,15);CHECK(r.error==mqtt::Error::Timeout&&!c.connected()&&b.closed);CHECK(std::chrono::steady_clock::now()-start<std::chrono::seconds(1));}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));b.wrongAck=true;CHECK(!c.publish("wrong/id",{},mqtt::QoS::AtLeastOnce,false,20));CHECK(!c.connected());}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));b.suback=2;CHECK(c.subscribe("invalid/grant",mqtt::QoS::AtMostOnce,100).error==mqtt::Error::Protocol);CHECK(!c.connected());}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));const std::array<std::uint8_t,2> malformed{0xff,0};b.inject(malformed);CHECK(!c.poll());CHECK(!c.connected());}
    {ScriptedBroker b;mqtt::Client c;mqtt::ClientOptions size;size.networkBufferBytes=256;CHECK(c.connect(b,options(),nullptr,nullptr,size));std::vector<std::uint8_t> body(300,1);b.message("oversized",body);CHECK(!c.poll(100));CHECK(!c.connected());}
    {ScriptedBroker b;mqtt::Client c;auto o=options();o.keepAliveSeconds=1;CHECK(c.connect(b,o));std::this_thread::sleep_for(std::chrono::milliseconds(1100));CHECK(c.poll(20));CHECK(b.pings>=1);CHECK(c.disconnect());}
}
void boundaryTests(){
    {ScriptedBroker b;mqtt::Client c;auto o=options();mqtt::ClientOptions limits;
        for(auto size:{std::size_t{0},std::size_t{255},std::size_t{65537}}){limits.networkBufferBytes=size;CHECK(c.connect(b,o,nullptr,nullptr,limits).error==mqtt::Error::InvalidArgument);}
        for(auto time:{0u,120001u}){o.timeoutMs=time;CHECK(c.connect(b,o).error==mqtt::Error::InvalidArgument);}o=options();
        std::string longId(129,'x');o.clientId=longId;CHECK(c.connect(b,o).error==mqtt::Error::InvalidArgument);o=options();
        std::string bigPassword(1025,'x');o.username="u";o.password=bigPassword;CHECK(c.connect(b,o).error==mqtt::Error::InvalidArgument);
        o.password=std::string_view(bigPassword.data(),200);o.clientId=std::string_view(longId.data(),100);limits.networkBufferBytes=256;CHECK(c.connect(b,o,nullptr,nullptr,limits).error==mqtt::Error::InvalidArgument);CHECK(b.connects==0);
    }
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));
        const std::array<std::string_view,10> invalidNames{std::string_view("a\0b",3),std::string_view("\xc0\x80",2),std::string_view("\xe0\x80\x80",3),std::string_view("\xed\xa0\x80",3),std::string_view("\xf4\x90\x80\x80",4),std::string_view("\x80",1),std::string_view("\xe2\x82",2),std::string_view("\xef\xbf\xbf",3),std::string_view("\x7f",1),std::string_view("\xef\xb7\x90",3)};
        for(auto name:invalidNames){CHECK(c.publish(name,{}).error==mqtt::Error::InvalidArgument);CHECK(c.subscribe(name).error==mqtt::Error::InvalidArgument);}
        CHECK(c.publish("caf\xc3\xa9/\xce\xb1",{}));CHECK(c.subscribe("/+/\xc3\x9f/#"));
        std::vector<std::uint8_t> payload(4096,7);CHECK(c.publish("too/big",payload).error==mqtt::Error::InvalidArgument);CHECK(c.publish("qos",{},static_cast<mqtt::QoS>(2)).error==mqtt::Error::InvalidArgument);
        CHECK(c.poll(120001).error==mqtt::Error::InvalidArgument);CHECK(c.disconnect(0).error==mqtt::Error::InvalidArgument);CHECK(c.connected());CHECK(c.disconnect());
    }
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));const std::array<std::uint8_t,5> huge{0x30,0xff,0xff,0xff,0x7f};b.inject(huge);auto start=std::chrono::steady_clock::now();CHECK(c.poll(100).error==mqtt::Error::Protocol);CHECK(std::chrono::steady_clock::now()-start<std::chrono::seconds(1));CHECK(b.closed);}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));b.message(std::string_view("bad\0name",8),{});CHECK(c.poll(100).error==mqtt::Error::Protocol);CHECK(b.closed);}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));b.closed=true;CHECK(c.publish("closed",{}).error==mqtt::Error::Transport);CHECK(!c.connected());}
    {ScriptedBroker b;b.sendFragment=0;mqtt::Client c;auto o=options();o.timeoutMs=10;CHECK(c.connect(b,o).error==mqtt::Error::Timeout);CHECK(b.closed);}
    {ScriptedBroker b;mqtt::Client c;CallbackState state{&c};CHECK(c.connect(b,options(),message,&state));
        b.message("while/waiting",{},77);auto r=c.publish("qos1",{},mqtt::QoS::AtLeastOnce);CHECK(r);CHECK(state.calls==1&&state.recursive.error==mqtt::Error::Reentrant);CHECK(b.incomingAcks==1);CHECK(c.disconnect());}
    {ScriptedBroker b;mqtt::Client c;CHECK(c.connect(b,options()));CHECK(c.disconnect());ScriptedBroker next;CHECK(c.connect(next,options()));CHECK(c.publish("reconnected",{}));CHECK(c.disconnect());}
}
struct BrokerSocket {
    Socket socket{invalid};std::uint16_t port{};std::thread worker;bool valid{};
    BrokerSocket(){socket=::socket(AF_INET,SOCK_STREAM,0);CHECK(socket!=invalid);sockaddr_in local{};local.sin_family=AF_INET;local.sin_addr.s_addr=htonl(INADDR_LOOPBACK);CHECK(bind(socket,reinterpret_cast<sockaddr*>(&local),sizeof(local))==0);Length length=sizeof(local);CHECK(getsockname(socket,reinterpret_cast<sockaddr*>(&local),&length)==0);port=ntohs(local.sin_port);CHECK(listen(socket,1)==0);
        worker=std::thread([this]{fd_set readers;FD_ZERO(&readers);FD_SET(socket,&readers);timeval wait{5,0};if(select(static_cast<int>(socket+1),&readers,nullptr,nullptr,&wait)<=0)return;auto peer=accept(socket,nullptr,nullptr);if(peer==invalid)return;
#ifdef _WIN32
            const DWORD timeout=5000;setsockopt(peer,SOL_SOCKET,SO_RCVTIMEO,reinterpret_cast<const char*>(&timeout),sizeof(timeout));
#else
            const timeval timeout{5,0};setsockopt(peer,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout));
#endif
            ScriptedBroker broker;std::array<std::uint8_t,256> bytes{};while(true){auto n=recv(peer,reinterpret_cast<char*>(bytes.data()),static_cast<int>(bytes.size()),0);if(n<=0)break;std::size_t offset=0;while(offset<static_cast<std::size_t>(n)){auto sent=broker.send({bytes.data()+offset,static_cast<std::size_t>(n)-offset});if(sent<=0)break;offset+=static_cast<std::size_t>(sent);}while(true){auto count=broker.receive(bytes);if(count<=0)break;if(::send(peer,reinterpret_cast<const char*>(bytes.data()),count,0)!=count)break;}}
            valid=broker.valid&&broker.connects==1&&broker.publishes==1&&broker.subscriptions==1;release(peer);});
    }
    ~BrokerSocket(){if(worker.joinable())worker.join();if(socket!=invalid)release(socket);}
};
void nativeTests(){BrokerSocket broker;mqtt::NativeTransport transport;mqtt::NativeTransportOptions config;config.address="127.0.0.1";config.port=broker.port;config.security=mqtt::Security::Plaintext;CHECK(transport.open(config));CHECK(!transport.secure());mqtt::Client client;auto o=options();o.timeoutMs=1000;CHECK(client.connect(transport,o));CHECK(client.publish("real/qos1",{},mqtt::QoS::AtLeastOnce,false,1000));CHECK(client.subscribe("real/#",mqtt::QoS::AtLeastOnce,1000));CHECK(client.disconnect());broker.worker.join();CHECK(broker.valid);
    mqtt::NativeTransport invalidTransport;config.address="not-a-numeric-host";CHECK(invalidTransport.open(config).error==mqtt::Error::InvalidArgument);config.security=mqtt::Security::Tls;config.serverName="mqtt.example.test";config.caCertificatePem="not a cert";CHECK(invalidTransport.open(config).error==mqtt::Error::Unsupported);
}
}
int main(int argc,char** argv){
#ifdef _WIN32
WSADATA data{};if(WSAStartup(MAKEWORD(2,2),&data))return 2;
#endif
try{const std::string_view selection=argc>1?argv[1]:"all";
if(selection=="all"||selection=="client")clientTests();
if(selection=="all"||selection=="failure")failureTests();
if(selection=="all"||selection=="bounds")boundaryTests();
if(selection=="all"||selection=="tcp")nativeTests();
CHECK(selection=="all"||selection=="client"||selection=="failure"||selection=="bounds"||selection=="tcp");
std::printf("MQTT: %u checks passed (real coreMQTT3.1.1 backend + TCP loopback)\n",checks);}catch(const std::exception& e){std::fprintf(stderr,"MQTT: %s\n",e.what());return 1;}
#ifdef _WIN32
WSACleanup();
#endif
}
