#include "common.h"

#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static int request(int argc, char **argv, char *line)
{
    const char *verb = argv[3];
    if (strcmp(verb, "submit") == 0) {
        if (argc != 6 && argc != 7)
            return -1;
        int64_t timeout = integer(argv[5], 1, INT_MAX);
        int64_t priority = argc == 7 ? integer(argv[6], 0, 9) : 0;
        size_t size = strlen(argv[4]);
        if (timeout < 0 || priority < 0 || !size || size > COMMAND)
            return -1;
        char hex[2 * COMMAND + 1];
        hex_encode(argv[4], size, hex);
        snprintf(line, LINE, "SUBMIT %lld %lld %s\n",
                 (long long)timeout, (long long)priority, hex);
        return 0;
    }

    if (argc != 5 || !*argv[4] || strlen(argv[4]) >= ID ||
        strpbrk(argv[4], " \t\r\n"))
        return -1;
    if (!strcmp(verb, "status"))
        snprintf(line, LINE, "STATUS %s\n", argv[4]);
    else if (!strcmp(verb, "cancel"))
        snprintf(line, LINE, "CANCEL %s\n", argv[4]);
    else if (!strcmp(verb, "fetch"))
        snprintf(line, LINE, "FETCH %s\n", argv[4]);
    else
        return -1;
    return 0;
}

static int fetch(int fd, struct reader *r, int64_t size)
{
    if (size < 0 || (int64_t)r->used > size ||
        write_all(STDOUT_FILENO, r->data, r->used) < 0)
        return 1;
    size -= (int64_t)r->used;
    char bytes[8192];
    while (size) {
        size_t want = size < (int64_t)sizeof bytes ? (size_t)size : sizeof bytes;
        ssize_t n = read(fd, bytes, want);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0 || write_all(STDOUT_FILENO, bytes, (size_t)n) < 0)
            return 1;
        size -= n;
    }
    return 0;
}

static int reply(int fd)
{
    char line[LINE];
    struct reader r = { 0 };
    if (read_line(fd, &r, line) != 1)
        return 1;
    char *payload = line;
    char *type = word(&payload);
    if (!type || !payload)
        return 1;
    if (!strcmp(type, "DATA"))
        return fetch(fd, &r, integer(payload, 0, INT64_MAX));
    if (!strcmp(type, "OK") || !strcmp(type, "UNKNOWN") || !strcmp(type, "FINISHED")) {
        puts(payload);
        return !strcmp(type, "OK") ? 0 : (!strcmp(type, "UNKNOWN") ? 2 : 1);
    }
    fprintf(stderr, "%s\n", payload);
    return 1;
}

int main(int argc, char **argv)
{
    char line[LINE];
    if (argc < 4 || integer(argv[2], 1, 65535) < 0 || request(argc, argv, line) < 0) {
        fprintf(stderr, "usage: client HOST PORT {submit COMMAND TIMEOUT [PRIORITY]|status ID|cancel ID|fetch ID}\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    int fd = tcp_connect(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    int code = 1;
    if (write_all(fd, line, strlen(line)) == 0)
        code = reply(fd);
    close(fd);
    return code;
}