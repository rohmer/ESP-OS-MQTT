#pragma once
#include <cstddef>
#include <cstdint>
struct esp_tls {std::uintptr_t socket{};};
using esp_tls_t=esp_tls;
struct esp_tls_cfg_t {
    const unsigned char* cacert_buf{};
    std::size_t cacert_bytes{};
    const char* common_name{};
    int timeout_ms{};
    bool non_block{},skip_common_name{},is_plain_tcp{};
};
inline constexpr int ESP_OK=0;
esp_tls_t* esp_tls_init();
int esp_tls_conn_destroy(esp_tls_t*);
int esp_tls_conn_new_async(const char*,int,int,const esp_tls_cfg_t*,esp_tls_t*);
int esp_tls_get_conn_sockfd(esp_tls_t*,void*);
std::ptrdiff_t esp_tls_conn_write(esp_tls_t*,const void*,std::size_t);
std::ptrdiff_t esp_tls_conn_read(esp_tls_t*,void*,std::size_t);
