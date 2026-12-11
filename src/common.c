#include "common.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

int64_t now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

int nonblock(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int tcp(const char *host, const char *port, int listening)
{
    struct addrinfo hints = { .ai_family = listening ? AF_INET : AF_UNSPEC,
                              .ai_socktype = SOCK_STREAM,
                              .ai_flags = listening ? AI_PASSIVE : 0 };
    struct addrinfo *list;
    if (getaddrinfo(host, port, &hints, &list))
        return -1;
    int fd = -1;
    for (struct addrinfo *a = list; a; a = a->ai_next) {
        fd = socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC, a->ai_protocol);
        if (fd < 0)
            continue;
        if (listening) {
            int on = 1;
            if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on) == 0 &&
                bind(fd, a->ai_addr, a->ai_addrlen) == 0 &&
                listen(fd, 128) == 0 && nonblock(fd) == 0)
                break;
        } else if (connect(fd, a->ai_addr, a->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}

int tcp_listen(const char *port)
{
    return tcp(NULL, port, 1);
}

int tcp_connect(const char *host, const char *port)
{
    return tcp(host, port, 0);
}

int64_t integer(const char *s, int64_t min, int64_t max)
{
    if (!s || !*s || strspn(s, "0123456789") != strlen(s))
        return -1;
    errno = 0;
    long long n = strtoll(s, NULL, 10);
    return errno || n < min || n > max ? -1 : n;
}

char *word(char **rest)
{
    char *start = *rest;
    if (!start || !*start)
        return NULL;
    char *end = strchr(start, ' ');
    if (end)
        *end++ = '\0';
    *rest = end;
    return start;
}

void hex_encode(const void *data, size_t len, char *encoded)
{
    static const char digits[] = "0123456789abcdef";
    const unsigned char *bytes = data;
    for (size_t i = 0; i < len; ++i) {
        encoded[2 * i] = digits[bytes[i] >> 4];
        encoded[2 * i + 1] = digits[bytes[i] & 15];
    }
    encoded[2 * len] = '\0';
}

static int nibble(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    return -1;
}

ssize_t hex_decode(const char *encoded, void *data, size_t capacity)
{
    if (!encoded)
        return -1;
    size_t n = strlen(encoded);
    if (n % 2 || n / 2 > capacity)
        return -1;
    unsigned char *bytes = data;
    for (size_t i = 0; i < n / 2; ++i) {
        int hi = nibble(encoded[2 * i]);
        int lo = nibble(encoded[2 * i + 1]);
        if (hi < 0 || lo < 0)
            return -1;
        bytes[i] = (unsigned char)(hi * 16 + lo);
    }
    return (ssize_t)(n / 2);
}

int write_all(int fd, const void *data, size_t size)
{
    const char *p = data;
    while (size) {
        ssize_t n = write(fd, p, size);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        p += n;
        size -= (size_t)n;
    }
    return 0;
}

int send_until(int fd, const void *data, size_t size, int64_t deadline)
{
    const char *p = data;
    while (size) {
        int64_t left = deadline - now_ms();
        if (left <= 0)
            return -1;
        ssize_t n = send(fd, p, size, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            struct pollfd f = { .fd = fd, .events = POLLOUT };
            int result = poll(&f, 1, (int)left);
            if (result < 0 && errno == EINTR)
                continue;
            if (result <= 0)
                return -1;
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        p += n;
        size -= (size_t)n;
    }
    return 0;
}

int read_line(int fd, struct reader *r, char *line)
{
    for (;;) {
        char *end = memchr(r->data, '\n', r->used);
        if (end) {
            size_t n = (size_t)(end - r->data);
            if (memchr(r->data, '\0', n))
                return -1;
            memcpy(line, r->data, n);
            line[n] = '\0';
            r->used -= n + 1;
            memmove(r->data, end + 1, r->used);
            return 1;
        }
        if (r->used == sizeof r->data)
            return -1;
        ssize_t n = read(fd, r->data + r->used, sizeof r->data - r->used);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return 0;
        if (n <= 0)
            return -1;
        r->used += (size_t)n;
    }
}

int install_signals(void (*handler)(int))
{
    struct sigaction action = { .sa_handler = handler };
    sigemptyset(&action.sa_mask);
    return sigaction(SIGTERM, &action, NULL) || sigaction(SIGINT, &action, NULL);
}