/* server.c - the job runner server (Scheduler and policy, server concurrency).
 *
 * One process, one thread, one poll() loop. The loop watches the listening
 * socket, every client and every worker at once, so a silent client or a
 * slow fetch never holds up another socket. Only this one thread touches
 * the job table, so the table needs no mutex.
 *
 * The job table and the journal live in jobs.c (Durability and recovery).
 * This file never writes j->state itself: every change goes through
 * job_submit() or job_set_state(), which journal the change first.
 */
#include "common.h"
#include "jobs.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define MAX_CONNS 256              /* clients + workers connected at once */
#define OUTPUT_LIMIT (1024 * 1024) /* a job keeps at most its first 1 MiB */

enum kind { NEW, CLIENT, WORKER };

/* One busy slot of a worker: its job and the output received so far. The
 * output stays in memory until the result, then save_output() writes it. */
struct running {
    struct job *job;   /* NULL: the slot is free */
    char *out;
    size_t len;
    int cancel_waiter; /* connection of a client waiting on cancel, or -1 */
};

/* A connected worker. jobs.h: job->worker points here while it runs. */
struct worker {
    int conn;   /* its connection slot */
    int number; /* 1, 2, ... for log lines */
    int slots;  /* K: how many jobs it may run at once */
    int active; /* how many it runs now; never more than slots */
    struct running run[SLOTS];
};

/* One TCP connection. A slot with fd == -1 is free. */
struct conn {
    int fd;
    enum kind kind;   /* NEW until its first line says what it is */
    struct reader in; /* bytes read but not yet a full line */
    char *out;        /* bytes waiting to be sent */
    size_t out_len, out_sent;
    int close_after;  /* client: close once out is fully sent */
    struct worker *worker;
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

static const char *job_id(const struct job *j)
{
    static char id[ID];
    snprintf(id, sizeof id, "T%d-%ld", TEAM, j->num);
    return id;
}

/* ---------- connections ---------- */

static void worker_gone(int i);

/* A client that was waiting on a cancel hung up: nobody to answer now. */
static void forget_waiter(int i)
{
    for (int k = 0; k < MAX_CONNS; ++k) {
        struct worker *w = conns[k].worker;
        for (int s = 0; w && s < w->slots; ++s)
            if (w->run[s].cancel_waiter == i)
                w->run[s].cancel_waiter = -1;
    }
}

/* The only place a connection is closed: no fd can leak on any path. */
static void drop(int i)
{
    struct conn *c = &conns[i];
    if (c->fd < 0)
        return;
    if (c->kind == WORKER)
        worker_gone(i); /* its running jobs go back to the queue */
    forget_waiter(i);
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
    /* The command stays hex: one word, so the journal line stays one line. */
    struct job *j = job_submit((int)timeout, (int)priority, hex); /* journalled */
    char path[64];
    output_path(j->num, path, sizeof path); /* an old run whose jobs.log was */
    unlink(path);                           /* deleted may have left this file */
    say("accepted %s timeout %d priority %d", job_id(j), j->timeout, j->priority);
    reply(i, "OK %s", job_id(j)); /* only now does the client learn the id */
}

static struct running *running_slot(struct job *j)
{
    struct worker *w = j->worker;
    for (int s = 0; w && s < w->slots; ++s)
        if (w->run[s].job == j)
            return &w->run[s];
    return NULL;
}

static void cancel(int i, struct job *j)
{
    struct running *r = running_slot(j);
    if (is_final(j)) {
        reply(i, "FINISHED %s ALREADY FINISHED", job_id(j));
    } else if (j->state == QUEUED) {
        job_set_state(j, CANCELLED, 0);
        say("cancelled %s while queued", job_id(j));
        reply(i, "OK %s CANCELLED", job_id(j));
    } else if (!r || r->cancel_waiter >= 0) {
        reply(i, "ERROR %s is already being cancelled", job_id(j));
    } else {
        /* RUNNING: only its worker can kill it. Answer when the worker
         * reports, so the process is really gone when the client hears. */
        char line[LINE];
        int n = snprintf(line, sizeof line, "STOP %s\n", job_id(j));
        int w = j->worker->conn;
        r->cancel_waiter = i;
        j->cancel_asked = 1;
        say("cancelling %s on worker %d", job_id(j), j->worker->number);
        if (queue_out(w, line, (size_t)n) < 0)
            drop(w); /* worker_gone() answers the client */
    }
}

/* Reads a finished job's output file into a new buffer. -1 on error. */
static ssize_t read_output(const struct job *j, char **data)
{
    char path[64];
    struct stat info;
    output_path(j->num, path, sizeof path);
    *data = NULL;
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : -1; /* no file: the job printed nothing */
    if (fstat(fd, &info) < 0) {
        close(fd);
        return -1;
    }
    size_t size = info.st_size < OUTPUT_LIMIT ? (size_t)info.st_size : OUTPUT_LIMIT;
    *data = malloc(size ? size : 1);
    size_t got = 0;
    while (*data && got < size) {
        ssize_t n = read(fd, *data + got, size - got);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            break;
        got += (size_t)n;
    }
    close(fd);
    return *data ? (ssize_t)got : -1;
}

static void fetch(int i, struct job *j)
{
    if (!is_final(j)) {
        reply(i, "ERROR %s NOT FINISHED", job_id(j));
        return;
    }
    char *data, header[64];
    ssize_t size = read_output(j, &data);
    if (size < 0) {
        reply(i, "ERROR cannot read the output of %s", job_id(j));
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
    struct job *j = job_find(id);
    if (!j) {
        reply(i, "UNKNOWN %s UNKNOWN", id);
    } else if (!strcmp(verb, "STATUS")) {
        char text[64];
        state_text(j, text, sizeof text);
        reply(i, "OK %s %s", job_id(j), text);
    } else if (!strcmp(verb, "CANCEL")) {
        cancel(i, j);
    } else {
        fetch(i, j);
    }
}

/* ---------- worker messages: WORKER, OUT, RESULT ---------- */

/* "WORKER K": the first line of a worker. -1 if it is not valid. */
static int worker_hello(int i, char *line)
{
    int64_t k = integer(line + 7, 1, SLOTS);
    struct worker *w = k < 0 ? NULL : calloc(1, sizeof *w);
    if (!w)
        return -1;
    w->conn = i;
    w->number = ++workers_seen;
    w->slots = (int)k; /* the server's count of this worker's slots */
    for (int s = 0; s < SLOTS; ++s)
        w->run[s].cancel_waiter = -1;
    conns[i].kind = WORKER;
    conns[i].worker = w;
    say("worker connected K=%d, number %d", w->slots, w->number);
    return 0;
}

/* The slot is free again: forget the job and its buffered output. */
static void release(struct worker *w, struct running *r)
{
    r->job->worker = NULL;
    free(r->out);
    *r = (struct running){ .cancel_waiter = -1 };
    w->active--;
}

/* Answers a client that waited on a cancel, once the job has ended. */
static void answer_cancel(int waiter, struct job *j)
{
    if (waiter < 0)
        return;
    if (j->state == CANCELLED)
        reply(waiter, "OK %s CANCELLED", job_id(j));
    else /* it finished on its own before the STOP arrived */
        reply(waiter, "FINISHED %s ALREADY FINISHED", job_id(j));
}

/* The final states a worker may report, exactly as in the protocol. */
static int parse_result(const char *text, enum state *state, int *code)
{
    char extra;
    *code = 0;
    if (!text)
        return -1;
    if (!strcmp(text, "CANCELLED"))
        *state = CANCELLED;
    else if (!strcmp(text, "KILLED TIMEOUT"))
        *state = KILLED_TIMEOUT;
    else if (sscanf(text, "KILLED SIGNAL %d%c", code, &extra) == 1 && *code > 0 &&
             *code < 65)
        *state = KILLED_SIGNAL;
    else if (sscanf(text, "DONE %d%c", code, &extra) == 1 && *code >= 0 && *code <= 255)
        *state = DONE;
    else
        return -1;
    return 0;
}

/* OUT and RESULT. -1 drops a worker that breaks the protocol. */
static int worker_message(int i, char *line)
{
    struct worker *w = conns[i].worker;
    char *rest = line;
    const char *verb = word(&rest);
    const char *id = word(&rest);
    if (!verb || !id || (strcmp(verb, "OUT") && strcmp(verb, "RESULT")))
        return -1;
    struct job *j = job_find(id);
    struct running *r = j && j->state == RUNNING && j->worker == w ? running_slot(j) : NULL;
    if (!r)
        return 0; /* not a job this worker runs: ignore */

    if (!strcmp(verb, "OUT")) {
        char bytes[CHUNK];
        ssize_t size = hex_decode(rest, bytes, sizeof bytes);
        if (size < 0)
            return -1;
        if ((size_t)size > OUTPUT_LIMIT - r->len)
            size = (ssize_t)(OUTPUT_LIMIT - r->len); /* cut at the limit */
        char *grown = size ? realloc(r->out, r->len + (size_t)size) : r->out;
        if (size && grown) {
            memcpy(grown + r->len, bytes, (size_t)size);
            r->out = grown;
            r->len += (size_t)size;
        }
        return 0;
    }

    enum state state;
    int code;
    if (parse_result(rest, &state, &code))
        return -1;
    int waiter = r->cancel_waiter;
    /* Durability rule: the output file first, then the final state. */
    if (save_output(j->num, r->out ? r->out : "", r->len) < 0) {
        say("cannot save the output of %s: it stays RUNNING until a restart", id);
        release(w, r);
        return 0;
    }
    job_set_state(j, state, code);
    release(w, r);
    say("finished %s %s", id, rest);
    answer_cancel(waiter, j);
    return 0;
}

/* A worker disconnected (crash, SIGTERM, network). Its jobs that did not
 * report a result go back to the queue and run again from the start. */
static void worker_gone(int i)
{
    struct worker *w = conns[i].worker;
    if (!w)
        return;
    say("worker %d disconnected", w->number);
    for (int s = 0; s < w->slots; ++s) {
        struct running *r = &w->run[s];
        if (!r->job)
            continue;
        struct job *j = r->job;
        int waiter = r->cancel_waiter;
        release(w, r);
        if (waiter >= 0) { /* the client wanted it gone anyway */
            job_set_state(j, CANCELLED, 0);
            answer_cancel(waiter, j);
        } else {
            job_set_state(j, QUEUED, 0);
            say("requeued %s", job_id(j));
        }
    }
    free(w);
    conns[i].worker = NULL;
}

/* ---------- the scheduling policy: priority with aging ---------- */

#define TOP_PRIORITY 9
#define AGING_SECONDS 2 /* a waiting job gains 1 priority point every 2 s */

/* Submitted priority plus one point per AGING_SECONDS since submission, at
 * most 9. jobs.c keeps the submit time in the journal, so a job keeps its
 * age across a server restart. */
static int effective_priority(const struct job *j, time_t now)
{
    long waited = now > j->submitted ? (long)(now - j->submitted) : 0;
    long p = j->priority + waited / AGING_SECONDS;
    return p > TOP_PRIORITY ? TOP_PRIORITY : (int)p;
}

/* policy.next(queue): the QUEUED job with the highest effective priority.
 * The table is in id order and only a strictly higher priority replaces
 * the best, so on a tie the earliest job wins: an aged job that reached 9
 * goes before every newer 9, and nobody waits forever. */
static struct job *next_job(time_t now)
{
    struct job *best = NULL;
    int best_priority = -1;
    for (long k = 0; k < job_count(); ++k) {
        struct job *j = job_at(k);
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

/* The worker with the most free slots, or NULL if every slot is busy. */
static struct worker *free_worker(void)
{
    struct worker *best = NULL;
    int most = 0;
    for (int i = 0; i < MAX_CONNS; ++i) {
        struct worker *w = conns[i].fd >= 0 ? conns[i].worker : NULL;
        if (w && w->slots - w->active > most) {
            best = w;
            most = w->slots - w->active;
        }
    }
    return best;
}

/* While a worker has a free slot and a job is queued, send the job the
 * policy picks. A worker never gets more than its K jobs at once. */
static void dispatch(void)
{
    for (;;) {
        struct worker *w = free_worker();
        if (!w)
            return;
        time_t now = time(NULL);
        struct job *j = next_job(now);
        if (!j)
            return;

        struct running *r = w->run;
        while (r->job) /* free_worker() promised a free slot */
            r++;
        int effective = effective_priority(j, now);
        job_set_state(j, RUNNING, 0); /* journalled before it is sent */
        *r = (struct running){ .job = j, .cancel_waiter = -1 };
        j->worker = w;
        w->active++;

        char line[LINE];
        int n = snprintf(line, sizeof line, "RUN %s %d %s\n", job_id(j), j->timeout,
                         j->cmd);
        /* The trace for the report: $2 is "sent", $3 is the id. */
        say("sent %s to worker %d (priority %d, effective %d, waited %lds, slots %d/%d)",
            job_id(j), w->number, j->priority, effective, (long)(now - j->submitted),
            w->active, w->slots);
        if (queue_out(w->conn, line, (size_t)n) < 0)
            drop(w->conn); /* worker_gone() puts the job back in the queue */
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
            c->kind = CLIENT; /* its first line is a request, not WORKER K */
            say("client connected");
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

    int requeued = jobs_restore(); /* before listen: the table is whole first */
    if (requeued < 0) {
        perror("server: cannot open jobs.log");
        return 1;
    }
    if (job_count())
        say("recovered %ld jobs from jobs.log, %d back to QUEUED", job_count(), requeued);

    listen_fd = tcp_listen(argv[1]);
    if (listen_fd < 0) {
        fprintf(stderr, "server: cannot listen on port %s\n", argv[1]);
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
    for (int i = 0; i < MAX_CONNS; ++i) {
        if (conns[i].fd < 0)
            continue;
        close(conns[i].fd); /* not drop(): jobs stay RUNNING in jobs.log */
        free(conns[i].out); /* and jobs_restore() requeues them next start */
        if (conns[i].worker)
            for (int s = 0; s < conns[i].worker->slots; ++s)
                free(conns[i].worker->run[s].out);
        free(conns[i].worker);
        conns[i].fd = -1;
    }
    return 0;
}
