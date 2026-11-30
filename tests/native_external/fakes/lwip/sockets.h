#pragma once
// Like the SDK, socket-family constants and inet_pton/ntop declarations are
// supplied by lwip/sockets.h, not by dns.h/ip_addr.h. This catches missing
// production socket includes even in the Windows-controlled SDK harness.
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
