#include <mqtt/Resolver.h>
#include <atomic>
#include <chrono>
#include <cstring>
#ifdef ESP_PLATFORM
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <lwip/opt.h>
#include <lwip/dns.h>
#include <lwip/ip_addr.h>
#include <lwip/sockets.h>
#include <lwip/tcpip.h>
#define MQTT_RESOLVER_IPV4 LWIP_IPV4
#define MQTT_RESOLVER_IPV6 LWIP_IPV6
#else
#define MQTT_RESOLVER_IPV4 1
#define MQTT_RESOLVER_IPV6 1
#endif
#ifndef ESP_PLATFORM
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#endif
#endif

namespace mqtt {
namespace {
bool hostname(std::string_view value) noexcept {
    if(value.empty()||value.size()>253)return false;
    if(value.back()=='.')value.remove_suffix(1);
    if(value.empty())return false;
    std::size_t length=0;char previous{};
    for(char c:value){
        const bool alphanumeric=(c>='a'&&c<='z')||(c>='A'&&c<='Z')||(c>='0'&&c<='9');
        if(c=='.'){
            if(!length||previous=='-')return false;
            length=0;
        }else{
            if(!alphanumeric&&(c!='-'||length==0))return false;
            if(++length>63)return false;
        }
        previous=c;
    }
    return length!=0&&previous!='-';
}
bool literal(const char* text,ResolvedAddress& output) noexcept {
#if MQTT_RESOLVER_IPV4
    in_addr ipv4{};
    if(inet_pton(AF_INET,text,&ipv4)==1)
        return inet_ntop(AF_INET,&ipv4,output.text.data(),64)!=nullptr;
#endif
#if MQTT_RESOLVER_IPV6
    in6_addr ipv6{};
    if(inet_pton(AF_INET6,text,&ipv6)==1)
        return inet_ntop(AF_INET6,&ipv6,output.text.data(),64)!=nullptr;
#endif
    return false;
}
#if defined(ESP_PLATFORM) && LWIP_DNS
std::uint64_t milliseconds() noexcept {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
// Static lifetime is deliberate: an SDK DNS request cannot be cancelled and its
// callback may arrive after the waiting task returns or its netif is removed.
// A slot is reusable only after both caller and queued TCPIP/DNS callback retire.
struct Lookup {
    std::atomic_bool occupied{false},complete{false},cancelled{false};
    std::atomic_uint references{0};
    std::array<char,254> host{};
    ResolvedAddress address{};
    Error error{Error::Transport};
};
std::array<Lookup,4> lookups;
void release(Lookup& lookup) noexcept {
    if(lookup.references.fetch_sub(1,std::memory_order_acq_rel)==1)
        lookup.occupied.store(false,std::memory_order_release);
}
void finish(Lookup& lookup,const ip_addr_t* address,Error error) noexcept {
    lookup.error=error;
    if(address&&!ipaddr_ntoa_r(address,lookup.address.text.data(),static_cast<int>(lookup.address.text.size())))
        lookup.error=Error::Transport;
    lookup.complete.store(true,std::memory_order_release);
    release(lookup);
}
void found(const char*,const ip_addr_t* address,void* argument) noexcept {
    finish(*static_cast<Lookup*>(argument),address,address?Error::None:Error::Transport);
}
void begin(void* argument) noexcept {
    auto& lookup=*static_cast<Lookup*>(argument);
    if(lookup.cancelled.load(std::memory_order_acquire)){release(lookup);return;}
    ip_addr_t address{};
#if LWIP_IPV4 && LWIP_IPV6
    constexpr auto type=LWIP_DNS_ADDRTYPE_IPV4_IPV6;
#elif LWIP_IPV4
    constexpr auto type=LWIP_DNS_ADDRTYPE_IPV4;
#else
    constexpr auto type=LWIP_DNS_ADDRTYPE_IPV6;
#endif
    const auto status=dns_gethostbyname_addrtype(lookup.host.data(),&address,found,&lookup,type);
    if(status==ERR_OK)finish(lookup,&address,Error::None);
    else if(status!=ERR_INPROGRESS)finish(lookup,nullptr,Error::Transport);
}
#endif
} // namespace
Result resolveBrokerAddress(std::string_view host,ResolvedAddress& output,std::uint32_t timeoutMs) noexcept {
    output={};
    if(host.empty()||host.size()>253||host.find('\0')!=host.npos||!timeoutMs||timeoutMs>120000)
        return {Error::InvalidArgument};
    std::array<char,254> name{};
    std::memcpy(name.data(),host.data(),host.size());
    if(literal(name.data(),output))return {};
    if(!hostname(host))return {Error::InvalidArgument};
#if defined(ESP_PLATFORM) && LWIP_DNS
    Lookup* lookup{};
    for(auto& candidate:lookups){bool expected=false;
        if(candidate.occupied.compare_exchange_strong(expected,true,std::memory_order_acquire)){
            lookup=&candidate;break;
        }
    }
    if(!lookup)return {Error::NoMemory};
    lookup->host=name;lookup->address={};lookup->error=Error::Transport;
    lookup->complete.store(false,std::memory_order_relaxed);
    lookup->cancelled.store(false,std::memory_order_relaxed);
    lookup->references.store(2,std::memory_order_release);
    // Nonblocking enqueue: no TCPIP core lock or full-mailbox wait in the caller.
    const auto queued=tcpip_try_callback(begin,lookup);
    if(queued!=ERR_OK){release(*lookup);release(*lookup);return {Error::Transport,static_cast<int>(queued)};}
    const auto start=milliseconds();
    while(!lookup->complete.load(std::memory_order_acquire)){
        if(milliseconds()-start>=timeoutMs){
            lookup->cancelled.store(true,std::memory_order_release);
            release(*lookup);return {Error::Timeout};
        }
        vTaskDelay(1);
    }
    const auto error=lookup->error;
    if(error==Error::None)output=lookup->address;
    release(*lookup);
    return {error};
#else
    return {Error::Unsupported};
#endif
}
} // namespace mqtt
