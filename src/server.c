/* server.c - the job runner server (Scheduler and policy, server concurrency).
 *
 * One process, one thread, one poll() loop. The loop watches the listening
 * socket, every client and every worker at once, so a silent client or a
 * slow fetch never holds up another socket, and only this one thread ever
 * touches the job table (no mutex needed).
 *
 * The job table and the journal live in recovery.h (Durability and recovery).
 * This file never writes job->state itself: it calls set_state() or finish().
 */
#include "common.h"
#include "recovery.h"

#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAX_CONNS 256 /* clients + workers connected at the same time */

enum kind { NEW, CLIENT, WORKER };

/* One TCP connection. A slot with fd == -1 is free. */
struct conn {
    int fd;
    enum kind kind;   /* NEW until its first line says what it is */
    struct reader in; /* bytes read but not yet a full line */
    char *out;        /* bytes waiting to be sent */
    size_t out_len, out_sent;
    int close_after;  /* client: close once out is fully sent */
    int slots;        /* worker: K, how many jobs it may run at once */
    int active;       /* worker: how many jobs it runs now */
    int number;       /* worker: 1, 2, ... for log lines */
};

static struct conn conns[MAX_CONNS];
static int listen_fd = -1;
static int workers_seen;
static volatile sig_atomic_t stopping;

/* The handler only sets a flag: printf, close, malloc are not safe in a
 * signal handler. poll() returns with EINTR and the loop does the rest. */
static void on_signal(int sig)
{
    (void)sig;
    stopping = 1;
}

/* One line per event, flushed at once so the log is complete even after
 * kill -9 (stdout is a file in the tests, so it would be buffered). */
static void say(const char *format, ...)
{
    va_list args;
    va_start(args, format);
    fputs("server: ", stdout);
    vprintf(format, args);
    fputc('\n', stdout);
    fflush(stdout);
    va_end(args);
}

/* ---------- connections ---------- */

static void worker_gone(int i);

/* The only place a connection is closed: no fd can leak on any path. */
static void drop(int i)
{
    struct conn *c = &conns[i];
    if (c->fd < 0)
        return;
    if (c->kind == WORKER)
        worker_gone(i); /* its running jobs go back to the queue */
    for (size_t k = 0; k < job_count; ++k)
        if (jobs[k].cancel_waiter == i) /* a cancelling client hung up */
            jobs[k].cancel_waiter = -1;
    close(c->fd);
    free(c->out);
    *c = (struct conn){ .fd = -1 };
}

/* Adds bytes to the connection's out-buffer; poll() sends them later. */
static int queue_out(int i, const void *data, size_t size)
{
    struct conn *c = &conns[i];
    char *grown = realloc(c->out, c->out_len + size);
    if (!grown)
        return -1;
    memcpy(grown + c->out_len, data, size);
    c->out = grown;
    c->out_len += size;
    return 0;
}

/* One answer line to a client, which is then closed once it is sent. */
static void reply(int i, const char *format, ...)
{
    char line[LINE];
    va_list args;
    va_start(args, format);
    int n = vsnprintf(line, sizeof line - 1, format, args);
    va_end(args);
    if (n < 0 || n >= (int)sizeof line - 1)
        n = (int)strlen(line);
    line[n++] = '\n';
    if (queue_out(i, line, (size_t)n) < 0)
        drop(i);
    else
        conns[i].close_after = 1;
}

/* Sends as much as the socket takes now, never waits. */
static void flush(int i)
{
    struct conn *c = &conns[i];
    while (c->out_sent < c->out_len) {
        ssize_t n = send(c->fd, c->out + c->out_sent, c->out_len - c->out_sent,
                         MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return; /* socket full: poll() tells us when to go on */
        if (n <= 0) {
            drop(i);
            return;
        }
        c->out_sent += (size_t)n;
    }
    free(c->out);
    c->out = NULL;
    c->out_len = c->out_sent = 0;
    if (c->close_after)
        drop(i);
}

static void accept_all(void)
{
    for (;;) {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0)
            return; /* EAGAIN: no more waiting connections */
        int i = 0;
        while (i < MAX_CONNS && conns[i].fd >= 0)
            i++;
        if (i == MAX_CONNS) { /* full: refuse instead of hanging */
            close(fd);
            continue;
        }
        conns[i] = (struct conn){ .fd = fd, .kind = NEW };
    }
}

/* ---------- client requests: SUBMIT, STATUS, CANCEL, FETCH ---------- */

static void submit(int i, char *rest)
{
    int64_t timeout = integer(word(&rest), 1, INT_MAX);
    int64_t priority = integer(word(&rest), 0, 9);
    const char *hex = word(&rest);
    char command[COMMAND];
    ssize_t size = hex_decode(hex, command, sizeof command);
    if (timeout < 0 || priority < 0 || rest || size <= 0 ||
        memchr(command, '\0', (size_t)size)) { /* the worker refuses NUL */
        reply(i, "ERROR bad submit request");
        return;
    }
    struct job *j = submit_job(timeout, priority, hex); /* journalled first */
    if (!j) {
        reply(i, "ERROR cannot save the job");
        return;
    }
    say("accepted %s timeout %d priority %d", j->id, j->timeout, j->priority);
    reply(i, "OK %s", j->id); /* only now does the client learn the id */
}

static void cancel(int i, struct job *j)
{
    if (finished(j)) {
        reply(i, "FINISHED %s ALREADY FINISHED", j->id);
    } else if (j->state == QUEUED) {
        if (finish(j, "CANCELLED") < 0) {
            reply(i, "ERROR cannot save the cancel");
            return;
        }
        say("cancelled %s while queued", j->id);
        reply(i, "OK %s CANCELLED", j->id);
    } else if (j->cancel_waiter >= 0) {
        reply(i, "ERROR %s is already being cancelled", j->id);
    } else {
        /* RUNNING: only its worker can kill it. Answer when the worker
         * reports, so the process is really gone when the client hears. */
        char line[LINE];
        int n = snprintf(line, sizeof line, "STOP %s\n", j->id);
        j->cancel_waiter = i;
        say("cancelling %s on worker %d", j->id, conns[j->worker].number);
        if (queue_out(j->worker, line, (size_t)n) < 0)
            drop(j->worker); /* worker_gone() answers the client */
    }
}

static void fetch(int i, struct job *j)
{
    if (!finished(j)) {
        reply(i, "ERROR %s NOT FINISHED", j->id);
        return;
    }
    char *data, header[64];
    ssize_t size = read_output(j, &data);
    if (size < 0) {
        reply(i, "ERROR cannot read the output of %s", j->id);
        return;
    }
    /* A byte count, not an end marker: the output may hold any byte. */
    int n = snprintf(header, sizeof header, "DATA %zd\n", size);
    if (queue_out(i, header, (size_t)n) < 0 || queue_out(i, data, (size_t)size) < 0)
        drop(i);
    else
        conns[i].close_after = 1;
    free(data);
}

static void client_request(int i, char *line)
{
    char *rest = line;
    const char *verb = word(&rest);
    if (verb && !strcmp(verb, "SUBMIT")) {
        submit(i, rest);
        return;
    }
    const char *id = word(&rest);
    if (!verb || !id || rest ||
        (strcmp(verb, "STATUS") && strcmp(verb, "CANCEL") && strcmp(verb, "FETCH"))) {
        reply(i, "ERROR bad request");
        return;
    }
    struct job *j = find_job(id);
    if (!j)
        reply(i, "UNKNOWN %s UNKNOWN", id);
    else if (!strcmp(verb, "STATUS"))
        reply(i, "OK %s %s", j->id, j->text);
    else if (!strcmp(verb, "CANCEL"))
        cancel(i, j);
    else
        fetch(i, j);
}

/* ---------- worker messages: WORKER, OUT, RESULT ---------- */

/* "WORKER K": the first line of a worker. -1 if it is not valid. */
static int worker_hello(int i, char *line)
{
    int64_t k = integer(line + 7, 1, SLOTS);
    if (k < 0)
        return -1;
    struct conn *c = &conns[i];
    c->kind = WORKER;
    c->slots = (int)k; /* the server's count of this worker's slots */
    c->active = 0;
    c->number = ++workers_seen;
    say("worker connected K=%d, number %d", c->slots, c->number);
    return 0;
}

/* Answers a client that is waiting on a cancel, once the job has ended. */
static void answer_cancel(struct job *j)
{
    int waiter = j->cancel_waiter;
    j->cancel_waiter = -1;
    if (waiter < 0)
        return;
    if (j->state == CANCELLED)
        reply(waiter, "OK %s CANCELLED", j->id);
    else /* it finished on its own before the STOP arrived */
        reply(waiter, "FINISHED %s ALREADY FINISHED", j->id);
}

/* OUT and RESULT. -1 drops a worker that breaks the protocol. */
static int worker_message(int i, char *line)
{
    char *rest = line;
    const char *verb = word(&rest);
    const char *id = word(&rest);
    if (!verb || !id || (strcmp(verb, "OUT") && strcmp(verb, "RESULT")))
        return -1;
    struct job *j = find_job(id);
    if (!j || j->state != RUNNING || j->worker != i)
        return 0; /* not a job this worker runs: ignore */

    if (!strcmp(verb, "OUT")) {
        char bytes[CHUNK];
        ssize_t size = hex_decode(rest, bytes, sizeof bytes);
        if (size < 0)
            return -1;
        output_append(j, bytes, (size_t)size);
        return 0;
    }

    enum state state;
    if (parse_state(rest, &state) || state == QUEUED || state == RUNNING)
        return -1;
    conns[i].active--; /* the slot is free again, whatever happens below */
    j->worker = -1;
    if (finish(j, rest) < 0) { /* output to out/, then the state to jobs.log */
        say("cannot save the result of %s", j->id);
        return 0;
    }
    say("finished %s %s", j->id, j->text);
    answer_cancel(j);
    return 0;
}

/* A worker disconnected (crash, SIGTERM, network). Its jobs that did not
 * report a result go back to the queue and run again from the start. */
static void worker_gone(int i)
{
    say("worker %d disconnected", conns[i].number);
    for (size_t k = 0; k < job_count; ++k) {
        struct job *j = &jobs[k];
        if (j->state != RUNNING || j->worker != i)
            continue;
        j->worker = -1;
        output_abort(j);
        if (j->cancel_waiter >= 0) { /* the client wanted it gone anyway */
            finish(j, "CANCELLED");
            answer_cancel(j);
        } else if (set_state(j, "QUEUED") == 0) {
            say("requeued %s", j->id);
        }
    }
    conns[i].active = 0;
}

/* ---------- the scheduling policy: priority with aging ---------- */

#define TOP_PRIORITY 9
#define AGING_MS 2000 /* a waiting job gains 1 priority point every 2 s */

/* Submitted priority plus one point per AGING_MS spent waiting, at most 9. */
static int effective_priority(const struct job *j, int64_t now)
{
    int64_t p = j->priority + (now - j->queued_at) / AGING_MS;
    return p > TOP_PRIORITY ? TOP_PRIORITY : (int)p;
}

/* policy.next(queue): the QUEUED job with the highest effective priority.
 * jobs[] is in id order and only a strictly higher priority replaces the
 * best, so on a tie the earliest job wins: an aged job that reached 9
 * goes before every newer 9, and nobody waits forever. */
static struct job *next_job(int64_t now)
{
    struct job *best = NULL;
    int best_priority = -1;
    for (size_t k = 0; k < job_count; ++k) {
        struct job *j = &jobs[k];
        if (j->state != QUEUED)
            continue;
        int p = effective_priority(j, now);
        if (p > best_priority) {
            best = j;
            best_priority = p;
        }
    }
    return best;
}

/* The worker with the most free slots, or -1 if every slot is busy. */
static int free_worker(void)
{
    int best = -1, most = 0;
    for (int i = 0; i < MAX_CONNS; ++i) {
        struct conn *c = &conns[i];
        if (c->fd >= 0 && c->kind == WORKER && c->slots - c->active > most) {
            best = i;
            most = c->slots - c->active;
        }
    }
    return best;
}

/* While a worker has a free slot and a job is queued, send the job the
 * policy picks. A worker never gets more than its K jobs at once. */
static void dispatch(void)
{
    for (;;) {
        int w = free_worker();
        if (w < 0)
            return;
        int64_t now = now_ms();
        struct job *j = next_job(now);
        if (!j)
            return;

        int effective = effective_priority(j, now);
        if (output_begin(j) < 0 || set_state(j, "RUNNING") < 0) {
            output_abort(j);
            say("cannot start %s: disk error", j->id);
            return; /* still QUEUED: tried again next round */
        }
        j->worker = w;
        conns[w].active++;

        char line[LINE];
        int n = snprintf(line, sizeof line, "RUN %s %d %s\n", j->id, j->timeout,
                         j->command_hex);
        /* The trace for the report: $2 is "sent", $3 is the id. */
        say("sent %s to worker %d (priority %d, effective %d, waited %.1fs, slots %d/%d)",
            j->id, conns[w].number, j->priority, effective,
            (double)(now - j->queued_at) / 1000, conns[w].active, conns[w].slots);
        if (queue_out(w, line, (size_t)n) < 0)
            drop(w); /* worker_gone() puts the job back in the queue */
    }
}

/* ---------- reading ---------- */

/* Reads the lines that have arrived. A line may come in several TCP reads;
 * read_line keeps the pieces in c->in until the '\n' arrives. */
static void read_conn(int i)
{
    char line[LINE];
    /* At most 64 lines per round, so a chatty worker cannot starve the rest. */
    for (int n = 0; n < 64 && conns[i].fd >= 0; ++n) {
        struct conn *c = &conns[i];
        if (c->kind == CLIENT) { /* one request per client: ignore the rest, */
            char junk[256];      /* but notice when it hangs up */
            ssize_t got = recv(c->fd, junk, sizeof junk, MSG_DONTWAIT);
            if (got == 0 || (got < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
                             errno != EINTR))
                drop(i);
            return;
        }
        int result = read_line(c->fd, &c->in, line);
        if (result == 0)
            return; /* no full line yet: wait for more bytes */
        if (result < 0) {
            drop(i); /* EOF or error; a half-sent request never counts */
            return;
        }
        if (c->kind == WORKER) {
            if (worker_message(i, line) < 0)
                drop(i);
        } else if (!strncmp(line, "WORKER ", 7)) {
            if (worker_hello(i, line) < 0)
                drop(i);
        } else {
            c->kind = CLIENT;
            client_request(i, line);
        }
    }
}

/* ---------- main ---------- */

int main(int argc, char **argv)
{
    if (argc != 2 || integer(argv[1], 1, 65535) < 0) {
        fprintf(stderr, "usage: server PORT\n");
        return 1;
    }
    signal(SIGPIPE, SIG_IGN);
    if (install_signals(on_signal)) {
        perror("server: signals");
        return 1;
    }
    for (int i = 0; i < MAX_CONNS; ++i)
        conns[i].fd = -1;

    int requeued = recover(); /* before listen: the table is whole first */
    if (requeued < 0) {
        perror("server: cannot open " JOURNAL_FILE " or " OUT_DIR "/");
        return 1;
    }
    if (job_count)
        say("recovered %zu jobs from " JOURNAL_FILE ", %d back to QUEUED",
            job_count, requeued);

    listen_fd = tcp_listen(argv[1]);
    if (listen_fd < 0) {
        fprintf(stderr, "server: cannot listen on port %s\n", argv[1]);
        close_jobs();
        return 1;
    }
    say("listening on port %s", argv[1]);

    struct pollfd fds[MAX_CONNS + 1];
    int slot_of[MAX_CONNS + 1];
    while (!stopping) {
        int n = 0, buffered = 0;
        fds[n++] = (struct pollfd){ .fd = listen_fd, .events = POLLIN };
        for (int i = 0; i < MAX_CONNS; ++i) {
            struct conn *c = &conns[i];
            if (c->fd < 0)
                continue;
            if (memchr(c->in.data, '\n', c->in.used))
                buffered = 1; /* a full line is already waiting in memory */
            slot_of[n] = i;
            fds[n++] = (struct pollfd){
                .fd = c->fd,
                .events = (short)(POLLIN | (c->out_len ? POLLOUT : 0)) };
        }

        int ready = poll(fds, (nfds_t)n, buffered ? 0 : 200);
        if (ready < 0 && errno != EINTR)
            break;
        if (stopping)
            break;

        if (fds[0].revents & POLLIN)
            accept_all();
        for (int k = 1; k < n; ++k) {
            int i = slot_of[k];
            if (conns[i].fd != fds[k].fd)
                continue; /* dropped earlier in this round */
            if (fds[k].revents & POLLOUT)
                flush(i);
            if (conns[i].fd >= 0 && (fds[k].revents & (POLLIN | POLLHUP | POLLERR) ||
                                     memchr(conns[i].in.data, '\n', conns[i].in.used)))
                read_conn(i);
        }
        /* New jobs or freed slots this round: fill the slots now. */
        dispatch();
        /* Answers and RUN lines queued this round: send them right away. */
        for (int i = 0; i < MAX_CONNS; ++i)
            if (conns[i].fd >= 0 && conns[i].out_len)
                flush(i);
    }

    say("shutting down");
    close(listen_fd);
    for (int i = 0; i < MAX_CONNS; ++i)
        if (conns[i].fd >= 0) {
            close(conns[i].fd); /* not drop(): jobs stay RUNNING in the journal */
            free(conns[i].out); /* and recover() requeues them next start */
            conns[i].fd = -1;
        }
    close_jobs();
    return 0;
}
