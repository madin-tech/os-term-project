/* recovery.h - the job table and the journal (Durability and recovery).
 *
 * Rule 1: every job lives in jobs[], and nothing outside this file writes
 *         job->state. Every change goes through set_state() or finish().
 * Rule 2: write first, then change, then answer. commit() appends the line
 *         to jobs.log (journal_append fsyncs it), and only then apply()s it.
 * Rule 3: apply() never writes the journal. recover() calls it alone to
 *         replay jobs.log at startup.
 *
 * Journal lines (one change per line):
 *     SUBMIT T13-7 10 0 6563686f2068690a     id, timeout, priority, command in hex
 *     STATE T13-7 RUNNING
 *     STATE T13-7 DONE 0                     or KILLED TIMEOUT, KILLED SIGNAL 9,
 *                                            CANCELLED, QUEUED
 *
 * Output: while a job runs, its bytes go to out/T13-7.part. finish() fsyncs
 * that file and renames it to out/T13-7 BEFORE the final state is journalled,
 * so a job the journal calls finished always has its output on disk.
 *
 * Pointers into jobs[] become invalid when the table grows (realloc), so
 * code that must remember a job across events stores its seq, not a pointer.
 */
#ifndef RECOVERY_H
#define RECOVERY_H

#include "common.h"
#include "journal.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifndef TEAM
#define TEAM 13
#endif

#define JOURNAL_FILE "jobs.log"
#define OUT_DIR "out"
#define OUTPUT_LIMIT (1024 * 1024) /* fetch returns at most the first 1 MiB */

enum state { QUEUED, RUNNING, DONE, KILLED, CANCELLED };

struct job {
    size_t seq;        /* the number after "T13-"; jobs[seq - 1] */
    char id[ID];       /* "T13-7" */
    int timeout;       /* seconds */
    int priority;      /* 0 (lowest, default) .. 9 (highest) */
    char *command_hex; /* the command exactly as the client sent it */
    enum state state;
    char text[32];     /* state as printed: "QUEUED", "DONE 0", "KILLED SIGNAL 9" */
    int64_t queued_at; /* now_ms() when it last became QUEUED, for aging */

    /* Runtime only: never journalled, reset by recover(). */
    int worker;        /* connection slot of the worker running it, or -1 */
    int cancel_waiter; /* connection slot of a client waiting on cancel, or -1 */
    int output_fd;     /* out/<id>.part while running, or -1 */
    int64_t output_size;
};

static struct job *jobs;
static size_t job_count, job_capacity;
static int journal_fd = -1;

/* ---------- looking things up ---------- */

static struct job *find_job(const char *id)
{
    char prefix[16];
    int n = snprintf(prefix, sizeof prefix, "T%d-", TEAM);
    if (!id || strncmp(id, prefix, (size_t)n))
        return NULL;
    int64_t seq = integer(id + n, 1, INT64_MAX);
    if (seq < 1 || (uint64_t)seq > job_count)
        return NULL;
    struct job *j = &jobs[seq - 1];
    return strcmp(j->id, id) ? NULL : j; /* rejects "T13-007" */
}

static int finished(const struct job *j)
{
    return j->state == DONE || j->state == KILLED || j->state == CANCELLED;
}

/* Accepts exactly the state texts of the protocol. 0 on success. */
static int parse_state(const char *text, enum state *state)
{
    int n;
    char extra;
    if (!text)
        return -1;
    if (!strcmp(text, "QUEUED"))
        *state = QUEUED;
    else if (!strcmp(text, "RUNNING"))
        *state = RUNNING;
    else if (!strcmp(text, "CANCELLED"))
        *state = CANCELLED;
    else if (!strcmp(text, "KILLED TIMEOUT"))
        *state = KILLED;
    else if (sscanf(text, "KILLED SIGNAL %d%c", &n, &extra) == 1 && n > 0 && n < 65)
        *state = KILLED;
    else if (sscanf(text, "DONE %d%c", &n, &extra) == 1 && n >= 0 && n <= 255)
        *state = DONE;
    else
        return -1;
    return 0;
}

static void out_path(const struct job *j, int part, char *path, size_t size)
{
    snprintf(path, size, "%s/%s%s", OUT_DIR, j->id, part ? ".part" : "");
}

/* ---------- apply: change the table, never the journal ---------- */

static void apply(const char *text)
{
    char line[JOURNAL_LINE];
    snprintf(line, sizeof line, "%s", text);
    char *rest = line;
    const char *kind = word(&rest);
    const char *id = word(&rest);
    if (!kind || !id)
        return; /* a line we do not understand is skipped */

    if (!strcmp(kind, "SUBMIT")) {
        int64_t timeout = integer(word(&rest), 1, INT_MAX);
        int64_t priority = integer(word(&rest), 0, 9);
        const char *hex = word(&rest);
        char command[COMMAND];
        char expected[ID];
        snprintf(expected, sizeof expected, "T%d-%zu", TEAM, job_count + 1);
        if (timeout < 0 || priority < 0 || rest || strcmp(id, expected) ||
            hex_decode(hex, command, sizeof command) <= 0)
            return;

        if (job_count == job_capacity) {
            size_t capacity = job_capacity ? 2 * job_capacity : 64;
            struct job *grown = realloc(jobs, capacity * sizeof *grown);
            if (!grown)
                return;
            jobs = grown;
            job_capacity = capacity;
        }
        char *copy = strdup(hex);
        if (!copy)
            return;
        struct job *j = &jobs[job_count];
        *j = (struct job){ .seq = job_count + 1, .timeout = (int)timeout,
                           .priority = (int)priority, .command_hex = copy,
                           .state = QUEUED, .queued_at = now_ms(),
                           .worker = -1, .cancel_waiter = -1, .output_fd = -1 };
        snprintf(j->id, sizeof j->id, "%s", id);
        strcpy(j->text, "QUEUED");
        job_count++;
        return;
    }

    if (!strcmp(kind, "STATE")) {
        struct job *j = find_job(id);
        enum state state;
        if (!j || parse_state(rest, &state))
            return;
        j->state = state;
        snprintf(j->text, sizeof j->text, "%s", rest);
        if (state == QUEUED)
            j->queued_at = now_ms();
    }
}

/* ---------- commit: journal first, then apply ---------- */

static int commit(const char *line)
{
    if (journal_append(journal_fd, line) < 0)
        return -1; /* not on disk: change nothing */
    apply(line);
    return 0;
}

/* The one function that changes a job's state. 0 on success. */
static int set_state(struct job *j, const char *text)
{
    enum state state;
    char line[JOURNAL_LINE];
    if (parse_state(text, &state))
        return -1;
    snprintf(line, sizeof line, "STATE %s %s", j->id, text);
    return commit(line);
}

/* A new job, journalled before anyone learns its id. NULL on failure. */
static struct job *submit_job(int64_t timeout, int64_t priority, const char *hex)
{
    char line[JOURNAL_LINE];
    size_t before = job_count;
    snprintf(line, sizeof line, "SUBMIT T%d-%zu %lld %lld %s", TEAM, job_count + 1,
             (long long)timeout, (long long)priority, hex);
    if (commit(line) < 0 || job_count == before)
        return NULL;
    struct job *j = &jobs[job_count - 1];
    char path[64];
    out_path(j, 0, path, sizeof path); /* an old run with a deleted journal */
    unlink(path);                      /* may have left a file of this name */
    return j;
}

/* ---------- output files ---------- */

static int output_begin(struct job *j)
{
    char path[64];
    if (j->output_fd >= 0)
        close(j->output_fd);
    out_path(j, 1, path, sizeof path);
    j->output_fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    j->output_size = 0;
    return j->output_fd < 0 ? -1 : 0;
}

static void output_append(struct job *j, const void *data, size_t size)
{
    if (j->output_fd < 0 || j->output_size >= OUTPUT_LIMIT)
        return;
    if ((int64_t)size > OUTPUT_LIMIT - j->output_size)
        size = (size_t)(OUTPUT_LIMIT - j->output_size); /* cut at the limit */
    if (write_all(j->output_fd, data, size) == 0)
        j->output_size += (int64_t)size;
}

/* The job will run again from the start: throw its partial output away. */
static void output_abort(struct job *j)
{
    char path[64];
    if (j->output_fd >= 0)
        close(j->output_fd);
    j->output_fd = -1;
    out_path(j, 1, path, sizeof path);
    unlink(path);
}

static void sync_out_dir(void)
{
    int fd = open(OUT_DIR, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd >= 0) {
        fsync(fd); /* makes the rename itself durable */
        close(fd);
    }
}

/* Output to disk first, then the final state into the journal. */
static int finish(struct job *j, const char *result)
{
    char part[64], final[64];
    if (j->output_fd < 0 && output_begin(j) < 0) /* e.g. cancelled while queued */
        return -1;
    out_path(j, 1, part, sizeof part);
    out_path(j, 0, final, sizeof final);
    int synced = fsync(j->output_fd);
    close(j->output_fd);
    j->output_fd = -1;
    if (synced < 0 || rename(part, final) < 0)
        return -1;
    sync_out_dir();
    return set_state(j, result);
}

/* Reads a finished job's output into a new buffer. -1 on error. */
static ssize_t read_output(const struct job *j, char **data)
{
    char path[64];
    struct stat info;
    out_path(j, 0, path, sizeof path);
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
    if (!*data)
        return -1;
    return (ssize_t)got;
}

/* ---------- startup and shutdown ---------- */

/* Replays jobs.log, then RUNNING -> QUEUED, then opens the journal.
 * Returns how many jobs went back to the queue, or -1. */
static int recover(void)
{
    char line[JOURNAL_LINE];
    int requeued = 0;
    if (mkdir(OUT_DIR, 0755) < 0 && errno != EEXIST)
        return -1;

    int r = journal_read_open(JOURNAL_FILE); /* -1 on a first start: fine */
    while (journal_next(r, line, sizeof line) == 1)
        apply(line);
    journal_read_close(r);

    for (size_t i = 0; i < job_count; ++i) {
        struct job *j = &jobs[i];
        if (j->state == RUNNING) { /* its worker is gone: run it again */
            j->state = QUEUED;
            strcpy(j->text, "QUEUED");
            output_abort(j);
            requeued++;
        }
        j->queued_at = now_ms(); /* the clock restarted with the server */
    }

    journal_fd = journal_open(JOURNAL_FILE); /* also cuts a torn last line */
    return journal_fd < 0 ? -1 : requeued;
}

static void close_jobs(void)
{
    for (size_t i = 0; i < job_count; ++i) {
        if (jobs[i].output_fd >= 0)
            close(jobs[i].output_fd);
        free(jobs[i].command_hex);
    }
    free(jobs);
    jobs = NULL;
    job_count = job_capacity = 0;
    if (journal_fd >= 0)
        close(journal_fd);
    journal_fd = -1;
}

#endif
