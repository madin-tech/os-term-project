/* jobs.h - the job table and its journal. Owner: Durability and recovery. */
#ifndef JOBS_H
#define JOBS_H

#include <time.h>

#ifndef TEAM
#define TEAM 13
#endif

enum state { QUEUED, RUNNING, DONE, KILLED_TIMEOUT, KILLED_SIGNAL, CANCELLED };

struct worker;                      /* defined in server.c */

struct job {
    /* These are in the journal and survive kill -9: */
    long       num;                 /* 7 in T13-7 */
    int        timeout;             /* seconds */
    int        priority;            /* 0..9 */
    time_t     submitted;           /* when it was submitted, for aging */
    char      *cmd;                 /* escaped, so it is always one line */
    enum state state;
    int        code;                /* exit code, or signal number */
    /* These live only in memory: */
    struct worker *worker;          /* who runs it now, or NULL */
    int        cancel_asked;
};

/* All functions below need the table's mutex (server.c) to be held, except
 * jobs_restore (called before any thread exists), save_output, output_path. */
int         jobs_restore(void);
struct job *job_submit(int timeout, int priority, const char *cmd);
void        job_set_state(struct job *j, enum state s, int code);

struct job *job_find(const char *id);
struct job *job_at(long i);
long        job_count(void);
int         is_final(const struct job *j);
void        state_text(const struct job *j, char *out, size_t size);

void        output_path(long num, char *out, size_t size);
int         save_output(long num, const char *data, size_t n);

#endif
