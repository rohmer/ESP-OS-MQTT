#include <mqtt/Resolver.h>
#include <mqtt/NativeTransport.h>
#include <lwip/dns.h>
#include <lwip/tcpip.h>
#include <esp_tls.h>
#include <esp_tls_errors.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
using Socket=SOCKET;constexpr Socket badSocket=INVALID_SOCKET;
void closeSocket(Socket s){closesocket(s);}
#else
#include <sys/socket.h>
#include <unistd.h>
using Socket=int;constexpr Socket badSocket=-1;
void closeSocket(Socket s){::close(s);}
#endif
namespace {
unsigned checks{};
#define CHECK(x) do{++checks;if(!(x))throw std::runtime_error(std::string("line ")+std::to_string(__LINE__)+": "+#x);}while(false)
enum class DnsMode {Cache,Pending,Failed,NullAnswer,DelayedQueue,QueueFailure};
DnsMode dnsMode{DnsMode::Cache};
std::mutex mutex;
struct Pending {dns_found_callback callback;void* argument;};
std::deque<Pending> pending;
struct Queued {tcpip_callback_fn callback;void* argument;};
std::deque<Queued> queued;
unsigned dnsRequests{};unsigned char requestedFamily{};
[[maybe_unused]] void answer(bool success=true){Pending item{};{std::lock_guard lock(mutex);if(pending.empty())throw std::runtime_error("no pending DNS");item=pending.front();pending.pop_front();}ip_addr_t address{};std::memcpy(address.text,"127.0.0.2",sizeof("127.0.0.2"));item.callback("broker.example.test",success?&address:nullptr,item.argument);}
[[maybe_unused]] void pump(){for(;;){Queued item{};{std::lock_guard lock(mutex);if(queued.empty())return;item=queued.front();queued.pop_front();}item.callback(item.argument);}}
[[maybe_unused]] void waitPending(){for(unsigned attempt=0;attempt<1000;++attempt){{std::lock_guard lock(mutex);if(!pending.empty())return;}std::this_thread::sleep_for(std::chrono::milliseconds(1));}throw std::runtime_error("DNS submission missing");}
unsigned tlsInit{},tlsDestroy{},tlsSteps{};int tlsSuccessStep=3;bool tlsValid{},tlsReject{},tlsNoMemory{};
std::vector<int> tlsTimeouts;
void resolverTests(){
    mqtt::ResolvedAddress address;
    CHECK(mqtt::resolveBrokerAddress("127.0.0.1",address));CHECK(std::string_view(address.text.data())=="127.0.0.1");CHECK(dnsRequests==0);
#if MQTT_TEST_IPV6
    CHECK(mqtt::resolveBrokerAddress("::1",address));CHECK(std::string_view(address.text.data())=="::1");
#endif
    for(auto host:{"","-broker.test","broker-.test","bad..test","a/b","host:1883","host name"})CHECK(mqtt::resolveBrokerAddress(host,address).error==mqtt::Error::InvalidArgument);
    CHECK(mqtt::resolveBrokerAddress(std::string_view("broker\0.test",12),address).error==mqtt::Error::InvalidArgument);
    CHECK(mqtt::resolveBrokerAddress("host",address,0).error==mqtt::Error::InvalidArgument);
    CHECK(mqtt::resolveBrokerAddress(std::string(254,'x'),address).error==mqtt::Error::InvalidArgument);
    CHECK(mqtt::resolveBrokerAddress(std::string(64,'x')+".test",address).error==mqtt::Error::InvalidArgument);
#if MQTT_TEST_DNS
    dnsMode=DnsMode::Cache;CHECK(mqtt::resolveBrokerAddress("broker.example.test",address));CHECK(std::string_view(address.text.data())=="127.0.0.2");
#if MQTT_TEST_IPV6
    CHECK(requestedFamily==LWIP_DNS_ADDRTYPE_IPV4_IPV6);
#else
    CHECK(requestedFamily==LWIP_DNS_ADDRTYPE_IPV4);
#endif
    dnsMode=DnsMode::Failed;CHECK(mqtt::resolveBrokerAddress("failed.test",address).error==mqtt::Error::Transport);CHECK(address.text[0]=='\0');
    dnsMode=DnsMode::QueueFailure;CHECK(mqtt::resolveBrokerAddress("queue.test",address).error==mqtt::Error::Transport);
    dnsMode=DnsMode::DelayedQueue;
    for(unsigned i=0;i<4;++i)CHECK(mqtt::resolveBrokerAddress("queued.test",address,2).error==mqtt::Error::Timeout);
    CHECK(mqtt::resolveBrokerAddress("full.test",address,2).error==mqtt::Error::NoMemory);const auto before=dnsRequests;pump();CHECK(dnsRequests==before);
    dnsMode=DnsMode::Pending;
    for(unsigned i=0;i<4;++i)CHECK(mqtt::resolveBrokerAddress("late.test",address,2).error==mqtt::Error::Timeout);
    CHECK(mqtt::resolveBrokerAddress("full.test",address,2).error==mqtt::Error::NoMemory);
    for(unsigned i=0;i<4;++i)answer();
    dnsMode=DnsMode::Cache;CHECK(mqtt::resolveBrokerAddress("released.test.",address));
    // A waiting task owns its result until copied; callbacks may finish on a
    // different thread and retire either before or after the caller's timeout.
    for(unsigned i=0;i<100;++i){dnsMode=DnsMode::Pending;mqtt::Result result;
        std::thread waiter([&]{result=mqtt::resolveBrokerAddress("concurrent.test",address,500);});
        waitPending();answer(i%2==0);waiter.join();CHECK(result.error==(i%2==0?mqtt::Error::None:mqtt::Error::Transport));
        CHECK((address.text[0]!='\0')==(i%2==0));
    }
#else
    CHECK(mqtt::resolveBrokerAddress("broker.example.test",address).error==mqtt::Error::Unsupported);
#endif
}
void tlsTests(){
    mqtt::NativeTransport transport;mqtt::NativeTransportOptions options;
    options.address="127.0.0.1";options.serverName="broker.example.test";options.caCertificatePem="test CA";options.connectTimeoutMs=200;
    tlsSteps=0;tlsValid=true;tlsReject=false;tlsNoMemory=false;tlsSuccessStep=3;tlsTimeouts.clear();CHECK(transport.open(options));CHECK(transport.secure());CHECK(tlsValid&&tlsSteps==3);CHECK(tlsTimeouts.size()==3);
    CHECK(tlsTimeouts[0]>0&&tlsTimeouts[0]<=200&&tlsTimeouts[2]<=tlsTimeouts[0]);
    const std::uint8_t byte=0;std::uint8_t out{};CHECK(transport.send({&byte,1})==0);CHECK(transport.receive({&out,1})==0);transport.close();CHECK(!transport.secure());CHECK(tlsInit==tlsDestroy);
    tlsReject=true;CHECK(transport.open(options).error==mqtt::Error::Transport);CHECK(!transport.secure());CHECK(tlsInit==tlsDestroy);tlsReject=false;
    tlsNoMemory=true;CHECK(transport.open(options).error==mqtt::Error::NoMemory);tlsNoMemory=false;
    tlsSuccessStep=0;options.connectTimeoutMs=5;const auto start=std::chrono::steady_clock::now();CHECK(transport.open(options).error==mqtt::Error::Timeout);CHECK(!transport.secure());CHECK(tlsInit==tlsDestroy);CHECK(std::chrono::steady_clock::now()-start<std::chrono::seconds(1));
    options.serverName="";CHECK(transport.open(options).error==mqtt::Error::InvalidArgument);options.serverName="broker.example.test";options.caCertificatePem="";CHECK(transport.open(options).error==mqtt::Error::InvalidArgument);
}
}
char* ipaddr_ntoa_r(const ip_addr_t* address,char* output,int size){const auto length=std::strlen(address->text);if(size<=static_cast<int>(length))return nullptr;std::memcpy(output,address->text,length+1);return output;}
err_t tcpip_try_callback(tcpip_callback_fn callback,void* argument){if(dnsMode==DnsMode::QueueFailure)return ERR_MEM;if(dnsMode==DnsMode::DelayedQueue){std::lock_guard lock(mutex);queued.push_back({callback,argument});return ERR_OK;}callback(argument);return ERR_OK;}
err_t dns_gethostbyname_addrtype(const char*,ip_addr_t* address,dns_found_callback callback,void* argument,unsigned char family){++dnsRequests;requestedFamily=family;
    if(dnsMode==DnsMode::Cache){std::memcpy(address->text,"127.0.0.2",sizeof("127.0.0.2"));return ERR_OK;}
    if(dnsMode==DnsMode::Failed)return ERR_ARG;
    std::lock_guard lock(mutex);pending.push_back({callback,argument});return ERR_INPROGRESS;
}
esp_tls_t* esp_tls_init(){if(tlsNoMemory)return nullptr;auto socket=::socket(AF_INET,SOCK_STREAM,0);if(socket==badSocket)return nullptr;auto* tls=new esp_tls_t;tls->socket=static_cast<std::uintptr_t>(socket);++tlsInit;return tls;}
int esp_tls_conn_destroy(esp_tls_t* tls){closeSocket(static_cast<Socket>(tls->socket));delete tls;++tlsDestroy;return 0;}
int esp_tls_conn_new_async(const char* address,int size,int port,const esp_tls_cfg_t* config,esp_tls_t*){++tlsSteps;tlsValid=tlsValid&&std::string_view(address,size)=="127.0.0.1"&&port==8883&&config->non_block&&!config->skip_common_name&&!config->is_plain_tcp&&std::string_view(config->common_name)=="broker.example.test"&&config->cacert_bytes==8&&std::string_view(reinterpret_cast<const char*>(config->cacert_buf))=="test CA";tlsTimeouts.push_back(config->timeout_ms);if(tlsReject)return -1;return tlsSuccessStep&&tlsSteps>=static_cast<unsigned>(tlsSuccessStep)?1:0;}
int esp_tls_get_conn_sockfd(esp_tls_t* tls,void* output){*static_cast<Socket*>(output)=static_cast<Socket>(tls->socket);return ESP_OK;}
std::ptrdiff_t esp_tls_conn_write(esp_tls_t*,const void*,std::size_t){return ESP_TLS_ERR_SSL_WANT_WRITE;}
std::ptrdiff_t esp_tls_conn_read(esp_tls_t*,void*,std::size_t){return ESP_TLS_ERR_SSL_WANT_READ;}
int main(){
#ifdef _WIN32
    WSADATA data{};if(WSAStartup(MAKEWORD(2,2),&data))return 2;
#endif
    try{resolverTests();tlsTests();std::printf("MQTT SDK adapter: %u checks (DNS=%d IPv6=%d), all callback resources retired\n",checks,MQTT_TEST_DNS,MQTT_TEST_IPV6);}
    catch(const std::exception& error){std::fprintf(stderr,"MQTT SDK adapter: %s\n",error.what());return 1;}
#ifdef _WIN32
    WSACleanup();
#endif
}
