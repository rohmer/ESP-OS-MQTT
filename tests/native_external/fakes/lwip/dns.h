#pragma once
#include "ip_addr.h"
using err_t=int;
inline constexpr err_t ERR_OK=0,ERR_INPROGRESS=-5,ERR_MEM=-1,ERR_ARG=-16;
inline constexpr unsigned char LWIP_DNS_ADDRTYPE_IPV4=0,LWIP_DNS_ADDRTYPE_IPV6=1,LWIP_DNS_ADDRTYPE_IPV4_IPV6=2;
using dns_found_callback=void(*)(const char*,const ip_addr_t*,void*);
err_t dns_gethostbyname_addrtype(const char*,ip_addr_t*,dns_found_callback,void*,unsigned char);
