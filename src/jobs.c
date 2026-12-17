/* jobs.c - the job table and its journal. Owner: Durability and recovery.
 *
 * The rule of Part 2: WRITE FIRST, THEN CHANGE, THEN ANSWER.
 *
 *   record(line)  = journal_append(line)  ->  line is on the disk
 *                   apply(line)           ->  table in memory changes
 *   ...and only after that server.c sends the answer.
 *
 * Nothing else changes a job's state. At restart we call apply() alone for
 * every old line, so the same code that built the table rebuilds it.
 *
 * Two kinds of line:
 *   SUBMIT T13-7 10 0 1766000000 sort big.txt
 *          id  timeout priority submit-time command
 *   STATE T13-7 DONE 0
 */
#define _GNU_SOURCE
#include "jobs.h"
#include "journal.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>

static struct job **table;          /* table[0] is T13-1, table[1] is T13-2 */
static long count, room;
static int  journal = -1;

/* ---------- small helpers ---------- */

/* Write everything. write() may take only a part, so loop. 0 = ok, -1 = not. */
static int write_all(int fd, const char *p, size_t n)
{
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return -1;
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* Read a whole number between lo and hi. 0 = ok, -1 = not a valid number. */
static int parse_num(const char *s, long lo, long hi, long *out)
{
    char *end;

    if (*s < '0' || *s > '9')
        return -1;
    errno = 0;
    *out = strtol(s, &end, 10);
    return (errno || *end || *out < lo || *out > hi) ? -1 : 0;
}

/* Cut the next space-separated word off *p. NULL when there is none. */
static char *next_word(char **p)
{
    char *w = *p, *sp;

    if (w == NULL || *w == '\0')
        return NULL;
    sp = strchr(w, ' ');
    if (sp) {
        *sp = '\0';
        *p = sp + 1;
    } else {
        *p = w + strlen(w);
    }
    return w;
}

/* ---------- looking at the table ---------- */

long job_count(void) { return count; }

struct job *job_at(long i) { return table[i]; }

int is_final(const struct job *j)
{
    return j->state != QUEUED && j->state != RUNNING;
}

/* "T13-7" -> the job, or NULL if we never issued that id. */
struct job *job_find(const char *id)
{
    char again[64];
    long num;

    const char *dash = strchr(id, '-');
    if (dash == NULL || parse_num(dash + 1, 1, count, &num) < 0)
        return NULL;
    snprintf(again, sizeof again, "T%d-%ld", TEAM, num);
    return strcmp(again, id) == 0 ? table[num - 1] : NULL;
}

/* The state as text: the same words go to the client and to the journal. */
void state_text(const struct job *j, char *out, size_t size)
{
    switch (j->state) {
    case QUEUED:         snprintf(out, size, "QUEUED"); break;
    case RUNNING:        snprintf(out, size, "RUNNING"); break;
    case DONE:           snprintf(out, size, "DONE %d", j->code); break;
    case KILLED_TIMEOUT: snprintf(out, size, "KILLED TIMEOUT"); break;
    case KILLED_SIGNAL:  snprintf(out, size, "KILLED SIGNAL %d", j->code); break;
    case CANCELLED:      snprintf(out, size, "CANCELLED"); break;
    }
}

/* ---------- apply: one journal line -> one change in the table ---------- */

static void apply_submit(char *rest)
{
    char *id = next_word(&rest), *t = next_word(&rest);
    char *p = next_word(&rest), *when = next_word(&rest);
    char expected[64];
    long timeout, priority, submitted;

    /* ids have no gaps, so the new job must be number count + 1 */
    snprintf(expected, sizeof expected, "T%d-%ld", TEAM, count + 1);
    if (!when || strcmp(id, expected) != 0 ||
        parse_num(t, 1, 1000000000, &timeout) < 0 ||
        parse_num(p, 0, 9, &priority) < 0 ||
        parse_num(when, 0, 1L << 40, &submitted) < 0)
        return;

    if (count == room) {
        room = room ? room * 2 : 64;
        table = realloc(table, (size_t)room * sizeof *table);
        if (!table) { perror("server: realloc"); exit(1); }
    }
    struct job *j = calloc(1, sizeof *j);
    if (!j || !(j->cmd = strdup(rest))) { perror("server: malloc"); exit(1); }
    j->num = count + 1;
    j->timeout = (int)timeout;
    j->priority = (int)priority;
    j->submitted = (time_t)submitted;
    j->state = QUEUED;
    table[count++] = j;
}

static void apply_state(char *rest)
{
    struct job *j;
    char *id = next_word(&rest);
    int code = 0;

    if (!id || !(j = job_find(id)))
        return;
    if (strcmp(rest, "QUEUED") == 0)                              j->state = QUEUED;
    else if (strcmp(rest, "RUNNING") == 0)                        j->state = RUNNING;
    else if (strcmp(rest, "KILLED TIMEOUT") == 0)                 j->state = KILLED_TIMEOUT;
    else if (strcmp(rest, "CANCELLED") == 0)                      j->state = CANCELLED;
    else if (sscanf(rest, "DONE %d", &code) == 1)                 j->state = DONE;
    else if (sscanf(rest, "KILLED SIGNAL %d", &code) == 1)        j->state = KILLED_SIGNAL;
    else return;
    j->code = code;
}

/* NEVER writes to the journal: at restart that would write every line a
 * second time. A line it does not understand is skipped. */
static void apply(const char *line)
{
    char copy[JOURNAL_LINE];

    snprintf(copy, sizeof copy, "%s", line);
    if (strncmp(copy, "SUBMIT ", 7) == 0)
        apply_submit(copy + 7);
    else if (strncmp(copy, "STATE ", 6) == 0)
        apply_state(copy + 6);
}

/* ---------- record: write first, then change ---------- */

static void record(const char *line)
{
    if (journal_append(journal, line) < 0) {
        /* The disk refused the line (full?). We must not answer "accepted"
         * for something we may forget, so stopping is the honest choice. */
        perror("server: cannot write jobs.log, stopping");
        exit(1);
    }
    apply(line);
}

struct job *job_submit(int timeout, int priority, const char *cmd)
{
    char line[JOURNAL_LINE];

    snprintf(line, sizeof line, "SUBMIT T%d-%ld %d %d %ld %s", TEAM, count + 1,
             timeout, priority, (long)time(NULL), cmd);
    record(line);
    return table[count - 1];
}

/* The ONE function that changes a job's state. */
void job_set_state(struct job *j, enum state s, int code)
{
    struct job wanted = { .state = s, .code = code };
    char text[64], line[128];

    state_text(&wanted, text, sizeof text);
    snprintf(line, sizeof line, "STATE T%d-%ld %s", TEAM, j->num, text);
    record(line);
}

/* ---------- restart ---------- */

static void sync_dir(const char *path)
{
    int fd = open(path, O_RDONLY | O_DIRECTORY);
    if (fd >= 0) {
        fsync(fd);
        close(fd);
    }
}

/* Returns how many jobs were put back from RUNNING to QUEUED, -1 on error. */
int jobs_restore(void)
{
    char line[JOURNAL_LINE];
    int again = 0;

    /* 1. Read the diary from the top and repeat every change. */
    int r = journal_read_open("jobs.log");
    while (journal_next(r, line, sizeof line) == 1)
        apply(line);
    journal_read_close(r);

    /* 2. Open it for writing (this also cuts off a half-written last line). */
    mkdir("out", 0755);
    journal = journal_open("jobs.log");
    if (journal < 0)
        return -1;
    fcntl(journal, F_SETFD, FD_CLOEXEC);
    sync_dir(".");                  /* the NEW FILE's name is on the disk too */

    /* 3. A job that was RUNNING has no worker any more: run it again. */
    for (long i = 0; i < count; i++)
        if (table[i]->state == RUNNING) {
            job_set_state(table[i], QUEUED, 0);
            again++;
        }
    /* 4. New ids continue by themselves: the next one is count + 1. */
    return again;
}

/* ---------- job output: one file per job ---------- */

void output_path(long num, char *out, size_t size)
{
    snprintf(out, size, "out/T%d-%ld.out", TEAM, num);
}

/* Called BEFORE the job is journalled as finished. We write a temporary file
 * and rename it, so out/T13-7.out is either complete or not there at all. */
int save_output(long num, const char *data, size_t n)
{
    char path[64], tmp[72];

    output_path(num, path, sizeof path);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    if (write_all(fd, data, n) < 0 || fsync(fd) < 0) {
        close(fd);
        return -1;
    }
    close(fd);
    if (rename(tmp, path) < 0)
        return -1;
    sync_dir("out");
    return 0;
}
