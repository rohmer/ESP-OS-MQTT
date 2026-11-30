#include <mqtt/NativeTransport.h>
#include <Grasp.h>
#include <array>
#include <chrono>
#include <climits>
#include <cstring>
#ifdef ESP_PLATFORM
#include <esp_tls.h>
#include <esp_tls_errors.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <lwip/opt.h>
#define MQTT_SOCKET_IPV4 LWIP_IPV4
#define MQTT_SOCKET_IPV6 LWIP_IPV6
#else
#define MQTT_SOCKET_IPV4 1
#define MQTT_SOCKET_IPV6 1
#endif
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#endif
namespace mqtt {
namespace {
#ifdef _WIN32
using Socket=SOCKET;using Length=int;constexpr Socket invalid=INVALID_SOCKET;
int error()noexcept{return WSAGetLastError();}
bool pending(int e)noexcept{return e==WSAEWOULDBLOCK||e==WSAEINPROGRESS||e==WSAEINTR;}
void release(Socket s)noexcept{closesocket(s);}
bool nonblocking(Socket s)noexcept{u_long one=1;return ioctlsocket(s,FIONBIO,&one)==0;}
#else
using Socket=int;using Length=socklen_t;constexpr Socket invalid=-1;
int error()noexcept{return errno;}
bool pending(int e)noexcept{return e==EAGAIN||e==EWOULDBLOCK||e==EINPROGRESS||e==EINTR;}
void release(Socket s)noexcept{::close(s);}
bool nonblocking(Socket s)noexcept{auto f=fcntl(s,F_GETFL,0);return f>=0&&fcntl(s,F_SETFL,f|O_NONBLOCK)==0;}
#endif
std::uint64_t now()noexcept{return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());}
bool waitConnected(Socket socket,std::uint64_t deadline)noexcept{
#ifndef _WIN32
    if(socket<0||socket>=FD_SETSIZE)return false;
#endif
    for(;;){const auto t=now();if(t>=deadline)return false;const auto left=deadline-t;
        timeval timeout{static_cast<long>(left/1000),static_cast<long>((left%1000)*1000)};fd_set write;FD_ZERO(&write);FD_SET(socket,&write);
        const auto count=select(
#ifdef _WIN32
            0,
#else
            socket+1,
#endif
            nullptr,&write,nullptr,&timeout);
        if(count>0){int status{};Length size=sizeof(status);return getsockopt(socket,SOL_SOCKET,SO_ERROR,reinterpret_cast<char*>(&status),&size)==0&&!status;}
        if(count<0&&!pending(error()))return false;
    }
}
bool simpleText(std::string_view value,std::size_t maximum)noexcept{return !value.empty()&&value.size()<=maximum&&value.find('\0')==value.npos;}
}
struct NativeTransportImpl {
    Socket socket{invalid};bool verified{},startup{};
    std::array<char,64> address{};std::array<char,254> serverName{};
    grasp::Buffer ca;
#ifdef ESP_PLATFORM
    esp_tls_t* tls{};
#endif
    ~NativeTransportImpl()noexcept{
#ifdef ESP_PLATFORM
        if(tls){esp_tls_conn_destroy(tls);tls=nullptr;socket=invalid;}
#endif
        if(socket!=invalid)release(socket);
#ifdef _WIN32
        if(startup)WSACleanup();
#endif
    }
};
NativeTransport::~NativeTransport()noexcept{close();}
void NativeTransport::close()noexcept{if(impl_){grasp::destroy(impl_);impl_=nullptr;}}
bool NativeTransport::secure()const noexcept{return impl_&&impl_->verified;}
Result NativeTransport::open(const NativeTransportOptions& options)noexcept{
    close();
    if(!simpleText(options.address,63)||!options.port||!options.connectTimeoutMs||options.connectTimeoutMs>120000||
       (options.security!=Security::Plaintext&&options.security!=Security::Tls))return {Error::InvalidArgument};
    if(options.security==Security::Tls&&(!simpleText(options.serverName,253)||!simpleText(options.caCertificatePem,16384)))return {Error::InvalidArgument};
#ifndef ESP_PLATFORM
    if(options.security==Security::Tls)return {Error::Unsupported};
#endif
    auto state=grasp::makeUnique<NativeTransportImpl>(grasp::Placement::Internal);
    if(!state)return {Error::NoMemory};
#ifdef _WIN32
    WSADATA data{};if(WSAStartup(MAKEWORD(2,2),&data))return {Error::Transport};state->startup=true;
#endif
    std::memcpy(state->address.data(),options.address.data(),options.address.size());
    sockaddr_storage address{};Length length{};
#if MQTT_SOCKET_IPV4
    auto& ipv4=reinterpret_cast<sockaddr_in&>(address);
    if(inet_pton(AF_INET,state->address.data(),&ipv4.sin_addr)==1){ipv4.sin_family=AF_INET;ipv4.sin_port=htons(options.port);length=sizeof(ipv4);}
#endif
#if MQTT_SOCKET_IPV6
    if(!length){auto& ipv6=reinterpret_cast<sockaddr_in6&>(address);
        if(inet_pton(AF_INET6,state->address.data(),&ipv6.sin6_addr)==1){ipv6.sin6_family=AF_INET6;ipv6.sin6_port=htons(options.port);length=sizeof(ipv6);}}
#endif
    if(!length)return {Error::InvalidArgument};
    const auto deadline=now()+options.connectTimeoutMs;
#ifdef ESP_PLATFORM
    if(options.security==Security::Tls){
        std::memcpy(state->serverName.data(),options.serverName.data(),options.serverName.size());
        state->ca=grasp::Buffer(options.caCertificatePem.size()+1,grasp::Placement::PreferExternal);
        if(state->ca.empty())return {Error::NoMemory};
        std::memcpy(state->ca.data(),options.caCertificatePem.data(),options.caCertificatePem.size());
        static_cast<char*>(state->ca.data())[options.caCertificatePem.size()]='\0';
        state->tls=esp_tls_init();if(!state->tls)return {Error::NoMemory};
        esp_tls_cfg_t config{};config.cacert_buf=static_cast<const unsigned char*>(state->ca.data());config.cacert_bytes=state->ca.size();
        config.common_name=state->serverName.data();config.non_block=true;
        // A blocking mbedTLS handshake can keep reading peer records beyond a
        // socket timeout. Nonblocking SDK steps share this absolute deadline.
        for(;;){
            const auto current=now();
            if(current>=deadline)return {Error::Timeout};
            config.timeout_ms=static_cast<int>(deadline-current);
            const auto progress=esp_tls_conn_new_async(state->address.data(),static_cast<int>(options.address.size()),options.port,&config,state->tls);
            if(progress<0)return {Error::Transport};
            if(progress==1){if(now()>=deadline)return {Error::Timeout};break;}
            vTaskDelay(1);
        }
        if(esp_tls_get_conn_sockfd(state->tls,&state->socket)!=ESP_OK||!nonblocking(state->socket))return {Error::Transport};
        state->verified=true;impl_=state.release();return {};
    }
#endif
    state->socket=::socket(address.ss_family,SOCK_STREAM,0);
    if(state->socket==invalid||!nonblocking(state->socket))return {Error::Transport};
#ifdef SO_NOSIGPIPE
    const int noSignal=1;if(setsockopt(state->socket,SOL_SOCKET,SO_NOSIGPIPE,reinterpret_cast<const char*>(&noSignal),sizeof(noSignal)))return {Error::Transport};
#endif
    if(::connect(state->socket,reinterpret_cast<const sockaddr*>(&address),length)!=0){if(!pending(error()))return {Error::Transport};if(!waitConnected(state->socket,deadline))return {now()>=deadline?Error::Timeout:Error::Transport};}
    impl_=state.release();return {};
}
std::int32_t NativeTransport::send(Bytes bytes)noexcept{
    if(!impl_||bytes.empty()||bytes.size()>INT_MAX)return -1;
#ifdef ESP_PLATFORM
    if(impl_->tls){const auto n=esp_tls_conn_write(impl_->tls,bytes.data(),bytes.size());if(n==ESP_TLS_ERR_SSL_WANT_READ||n==ESP_TLS_ERR_SSL_WANT_WRITE)return 0;return n>0?static_cast<std::int32_t>(n):-1;}
#endif
    const auto n=::send(impl_->socket,reinterpret_cast<const char*>(bytes.data()),static_cast<int>(bytes.size()),
#ifdef MSG_NOSIGNAL
        MSG_NOSIGNAL
#else
        0
#endif
    );
    if(n<0&&pending(error()))return 0;
    return n>0?static_cast<std::int32_t>(n):-1;
}
std::int32_t NativeTransport::receive(std::span<std::uint8_t> bytes)noexcept{
    if(!impl_||bytes.empty()||bytes.size()>INT_MAX)return -1;
#ifdef ESP_PLATFORM
    if(impl_->tls){const auto n=esp_tls_conn_read(impl_->tls,bytes.data(),bytes.size());if(n==ESP_TLS_ERR_SSL_WANT_READ||n==ESP_TLS_ERR_SSL_WANT_WRITE)return 0;return n>0?static_cast<std::int32_t>(n):-1;}
#endif
    const auto n=recv(impl_->socket,reinterpret_cast<char*>(bytes.data()),static_cast<int>(bytes.size()),0);
    if(n<0&&pending(error()))return 0;
    return n>0?static_cast<std::int32_t>(n):-1;
}
} // namespace mqtt
