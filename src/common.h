#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

enum { LINE = 4096, COMMAND = 1900, CHUNK = 1800, SLOTS = 128, ID = 48 };

struct reader {
    char data[LINE];
    size_t used;
};

int tcp_connect(const char *host, const char *port);
int tcp_listen(const char *port);
int nonblock(int fd);
int64_t now_ms(void);
int64_t integer(const char *s, int64_t min, int64_t max);
char *word(char **rest);
void hex_encode(const void *data, size_t len, char *encoded);
ssize_t hex_decode(const char *encoded, void *data, size_t capacity);
int write_all(int fd, const void *data, size_t size);
int send_until(int fd, const void *data, size_t size, int64_t deadline);
/* 1: line, 0: would block, -1: EOF, malformed frame or I/O error. */
int read_line(int fd, struct reader *r, char *line);
int install_signals(void (*handler)(int));

#endif
