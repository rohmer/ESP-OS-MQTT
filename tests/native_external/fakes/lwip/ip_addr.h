#pragma once
#include <cstddef>
struct ip_addr_t {char text[64]{};};
char* ipaddr_ntoa_r(const ip_addr_t*,char*,int);
