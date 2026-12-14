#ifndef NET_PDES_LOG_H
#define NET_PDES_LOG_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

// Extra-verbose PDES logging, gated on VERBOSE_PDES=1|true. Each line is prefixed with HOST wall-clock
// time (not qemu virtual time). Off-path cost is two int comparisons on a cached static; getenv runs once.
static int pdes_verbose_cached = -1;   // -1 = unknown, 0 = off, 1 = on
static inline const char *pdes_host_ts(char *buf, size_t n){
    struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm; localtime_r(&ts.tv_sec, &tm);
    size_t off = strftime(buf, n, "%H:%M:%S", &tm);
    snprintf(buf + off, n - off, ".%03ld", ts.tv_nsec / 1000000);
    return buf;
}
#define PDES_VLOG(fmt, ...) do { \
    if (pdes_verbose_cached < 0){ const char *_e = getenv("VERBOSE_PDES"); \
        pdes_verbose_cached = (_e && (!strcmp(_e, "1") || !strcasecmp(_e, "true"))) ? 1 : 0; } \
    if (pdes_verbose_cached){ char _b[32]; printf("[%s] " fmt, pdes_host_ts(_b, sizeof _b), ##__VA_ARGS__); } \
} while (0)

#endif
