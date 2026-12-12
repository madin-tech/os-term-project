#define _GNU_SOURCE
#include "common.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

enum kill_reason { NONE, TIMEOUT, CANCEL, SHUTDOWN };
struct task {
    char id[ID];
    pid_t pid;
    int pipe, reaped, status;
    int64_t deadline;
    enum kill_reason reason;
};

static struct task tasks[SLOTS];
static int capacity, server = -1;
static struct reader input;
static volatile sig_atomic_t stopping;
static int64_t shutdown_deadline;

static void on_signal(int sig)
{
    (void)sig;
    stopping = 1;
}

static int transmit(const char *line)
{
    if (server < 0)
        return -1;
    int64_t deadline = stopping && shutdown_deadline ? shutdown_deadline : now_ms() + 400;
    if (send_until(server, line, strlen(line), deadline) == 0)
        return 0;
    close(server);
    server = -1;
    return -1;
}

static void send_output(const char *id, const char *data, size_t size)
{
    char hex[2 * CHUNK + 1], line[LINE];
    hex_encode(data, size, hex);
    snprintf(line, sizeof line, "OUT %s %s\n", id, hex);
    transmit(line);
}

static void start_failed(const char *id)
{
    const char message[] = "worker: could not start job\n";
    char line[LINE];
    send_output(id, message, sizeof message - 1);
    snprintf(line, sizeof line, "RESULT %s DONE 125\n", id);
    transmit(line);
}

/* Only this function forks. The parent keeps the read end of the pipe. */
static void run_job(struct task *t, const char *id, int64_t timeout, const char *command)
{
    int ends[2];
    if (pipe2(ends, O_CLOEXEC) < 0) {
        start_failed(id);
        return;
    }
    if (nonblock(ends[0]) < 0) {
        close(ends[0]);
        close(ends[1]);
        start_failed(id);
        return;
    }

    int64_t deadline = now_ms() + 1000 * timeout;
    pid_t pid = fork();
    if (!pid) {
        if (setpgid(0, 0) < 0)
            _exit(125);
        close(ends[0]);
        if (dup2(ends[1], STDOUT_FILENO) < 0 || dup2(ends[1], STDERR_FILENO) < 0)
            _exit(125);
        close(ends[1]);
        int devnull = open("/dev/null", O_RDONLY);
        if (devnull < 0 || dup2(devnull, STDIN_FILENO) < 0)
            _exit(125);
        if (devnull != STDIN_FILENO)
            close(devnull);
        execl("/bin/sh", "sh", "-c", command, (char *)NULL);
        static const char message[] = "worker: exec /bin/sh failed\n";
        (void)write(STDERR_FILENO, message, sizeof message - 1);
        _exit(127);
    }

    close(ends[1]);
    if (pid < 0) {
        close(ends[0]);
        start_failed(id);
        return;
    }
    /* Parent and child both set the group to close the race before exec. */
    (void)setpgid(pid, pid);
    *t = (struct task){ .pid = pid, .pipe = ends[0], .deadline = deadline };
    strcpy(t->id, id);
}

static void kill_task(struct task *t, enum kill_reason reason)
{
    if (t->reason == NONE)
        t->reason = reason;
    if (!t->reaped) {
        if (kill(-t->pid, SIGKILL) < 0 && errno == ESRCH)
            (void)kill(t->pid, SIGKILL);
    }
}

static struct task *find_task(const char *id)
{
    for (int i = 0; i < capacity; ++i)
        if (tasks[i].pid && !strcmp(tasks[i].id, id))
            return &tasks[i];
    return NULL;
}

static int handle(char *args)
{
    const char *verb = word(&args);
    const char *id = word(&args);
    if (!verb || !id || strlen(id) >= ID)
        return -1;

    if (!strcmp(verb, "STOP") && !args) {
        struct task *t = find_task(id);
        if (t)
            kill_task(t, CANCEL);
        return 0;
    }

    if (strcmp(verb, "RUN"))
        return -1;
    int64_t timeout = integer(word(&args), 1, INT_MAX);
    char command[COMMAND + 1];
    ssize_t size = hex_decode(args, command, COMMAND);
    if (timeout < 0 || size <= 0 || memchr(command, '\0', (size_t)size) ||
        find_task(id))
        return -1;
    command[size] = '\0';

    for (int i = 0; i < capacity; ++i) {
        if (!tasks[i].pid) {
            run_job(&tasks[i], id, timeout, command);
            return 0;
        }
    }
    return -1;
}

static void read_server(void)
{
    char line[LINE];
    for (int i = 0; i < 32 && server >= 0 && !stopping; ++i) {
        int result = read_line(server, &input, line);
        if (result == 0)
            return;
        if (result < 0 || handle(line) < 0) {
            close(server);
            server = -1;
            return;
        }
    }
}

/* Observe the leader before reaping so its PID cannot be reused while we
 * signal its group. The subreaper also collects orphaned grandchildren. */
static int reap(void)
{
    for (;;) {
        siginfo_t info = { 0 };
        if (waitid(P_ALL, 0, &info, WEXITED | WNOHANG | WNOWAIT) < 0) {
            if (errno == EINTR)
                continue;
            return errno != ECHILD;
        }
        if (!info.si_pid)
            return 1;

        struct task *leader = NULL;
        for (int i = 0; i < capacity; ++i) {
            if (!tasks[i].reaped && tasks[i].pid == info.si_pid) {
                leader = &tasks[i];
                (void)kill(-leader->pid, SIGKILL);
                break;
            }
        }
        int status;
        pid_t collected;
        do {
            collected = waitpid(info.si_pid, &status, 0);
        } while (collected < 0 && errno == EINTR);
        if (collected < 0)
            return 1;
        if (leader) {
            leader->status = status;
            leader->reaped = 1;
        }
    }
}

static void drain(struct task *t)
{
    if (t->pipe < 0)
        return;
    char bytes[CHUNK];
    /* Bound work per tick so a chatty child cannot starve another task. */
    for (int i = 0; i < 8; ++i) {
        ssize_t n = read(t->pipe, bytes, sizeof bytes);
        if (n > 0) {
            send_output(t->id, bytes, (size_t)n);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
            return;
        close(t->pipe);
        t->pipe = -1;
        return;
    }
}

static void report(struct task *t)
{
    char result[32], line[LINE];
    if (t->reason == TIMEOUT)
        strcpy(result, "KILLED TIMEOUT");
    else if (t->reason == CANCEL)
        strcpy(result, "CANCELLED");
    else if (t->reason == SHUTDOWN)
        strcpy(result, "KILLED SIGNAL 9");
    else if (WIFEXITED(t->status))
        snprintf(result, sizeof result, "DONE %d", WEXITSTATUS(t->status));
    else
        snprintf(result, sizeof result, "KILLED SIGNAL %d", WTERMSIG(t->status));

    snprintf(line, sizeof line, "RESULT %s %s\n", t->id, result);
    transmit(line);
    t->pid = 0;
}

static int tasks_tick(void)
{
    if (stopping || server < 0) {
        if (!shutdown_deadline)
            shutdown_deadline = now_ms() + 1200;
        for (int i = 0; i < capacity; ++i)
            if (tasks[i].pid && !tasks[i].reaped)
                kill_task(&tasks[i], SHUTDOWN);
    }

    int children = reap();
    int active = 0;
    for (int i = 0; i < capacity; ++i) {
        struct task *t = &tasks[i];
        if (!t->pid)
            continue;
        if (!t->reaped && now_ms() >= t->deadline)
            kill_task(t, TIMEOUT);
        drain(t);
        if (t->reaped && t->pipe < 0)
            report(t);
        else
            active = 1;
    }
    return active || children;
}

static void work(void)
{
    for (;;) {
        int active = tasks_tick();
        if ((stopping || server < 0) && !active)
            return;

        struct pollfd fds[SLOTS + 1];
        fds[0] = (struct pollfd){ .fd = stopping ? -1 : server, .events = POLLIN };
        for (int i = 0; i < capacity; ++i)
            fds[i + 1] = (struct pollfd){
                .fd = tasks[i].pid ? tasks[i].pipe : -1, .events = POLLIN
            };

        int buffered = memchr(input.data, '\n', input.used) != NULL;
        int rc = poll(fds, (nfds_t)capacity + 1, buffered && !stopping ? 0 : 20);
        if (rc < 0 && errno != EINTR) {
            stopping = 1;
            continue;
        }
        if (!stopping && server >= 0 && (fds[0].revents || buffered))
            read_server();
        if (server < 0)
            input.used = 0;
    }
}

int main(int argc, char **argv)
{
    int64_t k = argc == 4 ? integer(argv[3], 1, SLOTS) : 1;
    if (argc < 3 || argc > 4 || k < 0 || integer(argv[2], 1, 65535) < 0) {
        fprintf(stderr, "usage: worker HOST PORT [K]\n");
        return 1;
    }

    if (install_signals(on_signal) || prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) < 0) {
        perror("worker: initialize");
        return 1;
    }
    capacity = (int)k;
    server = tcp_connect(argv[1], argv[2]);
    if (server < 0 || nonblock(server) < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        if (server >= 0)
            close(server);
        return 1;
    }

    char hello[64];
    snprintf(hello, sizeof hello, "WORKER %d\n", capacity);
    if (transmit(hello) < 0)
        return 1;
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], capacity);
    fflush(stdout);
    work();
    if (server >= 0)
        close(server);
    return 0;
}