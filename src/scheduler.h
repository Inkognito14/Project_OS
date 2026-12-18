#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <pthread.h>
#include <stddef.h>
#include <time.h>

#define MAX_JOBS        4096
#define MAX_ID_LEN      32
#define MAX_CMD_LEN     2048
#define MAX_STATE_LEN   64

/* Default team prefix (change to your team number, e.g., "T12") */
#define DEFAULT_TEAM_ID "T03"

/* Default journal filename in the server's working directory (Details 2 §2) */
#define DEFAULT_JOURNAL_PATH "jobs.log"

/* Aging interval in seconds for Priority-with-Aging policy:
 * every AGING_INTERVAL_SEC seconds spent in QUEUED adds +1 effective priority. */
#define AGING_INTERVAL_SEC 5

typedef enum {
    POLICY_FIFO = 0,
    POLICY_PRIORITY_AGING = 1
} SchedPolicy;

typedef enum {
    JOB_QUEUED = 0,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED_TIMEOUT,
    JOB_KILLED_SIGNAL,
    JOB_CANCELLED
} JobState;

typedef struct {
    int        seq;                    /* Monotonically increasing sequence number */
    char       id[MAX_ID_LEN];         /* Unique job ID, e.g. "T1-1" */
    char       cmd[MAX_CMD_LEN];       /* Shell command string */
    int        timeout;                /* Timeout in seconds (>= 1) */
    int        priority;               /* Base priority 0..9 (9 = highest, 0 = default) */
    JobState   state;                  /* Current job state */
    int        exit_code;              /* Exit code (DONE) or signal (KILLED SIGNAL) */
    int        worker_id;              /* Assigned worker ID when RUNNING, else -1 */
    time_t     enqueue_time;           /* Timestamp when job entered QUEUED */
    int        has_output;             /* 1 if output file was written */
} Job;

typedef struct {
    Job             jobs[MAX_JOBS];
    int             count;             /* Number of jobs currently in table */
    int             next_seq;          /* Next sequence number to issue (never reused) */
    SchedPolicy     policy;            /* Active scheduling policy */
    char            team_id[16];       /* Team prefix for job IDs */
    int             jfd;               /* Open journal file descriptor (-1 if disabled) */
    pthread_mutex_t lock;              /* Synchronizes job table updates and journal writes */
    pthread_cond_t  cond;              /* Signaled on new queued job or shutdown */
    int             shutdown;          /* Set to 1 on SIGTERM */
} Scheduler;

/* Initialize scheduler state, mutex, and condition variable (jfd = -1). */
int  scheduler_init(Scheduler *s, SchedPolicy policy, const char *team_id);

/* Replay existing journal, requeue previously RUNNING jobs, and open journal for append. */
int  scheduler_recover_from_journal(Scheduler *s, const char *journal_path);

/* Close journal descriptor and destroy synchronization primitives on shutdown. */
void scheduler_destroy(Scheduler *s);

/* Mark scheduler as shutting down and wake any waiting threads. */
void scheduler_signal_shutdown(Scheduler *s);

/* Return human-readable name of the active scheduling policy. */
const char *scheduler_policy_name(SchedPolicy policy);

/* Journal a SUBMIT record and insert a new QUEUED job into the synchronized table. */
int  scheduler_submit(Scheduler *s, const char *cmd, int timeout, int priority,
                      char *out_id, size_t out_id_size);

/* Centralized journal-aware entry point for changing a job's state. */
int  scheduler_set_state(Scheduler *s, const char *id, JobState new_state,
                         int code_or_sig, int worker_id);

/* Select the next QUEUED job by policy, journal RUNNING, and return a copy. */
int  scheduler_dispatch_next(Scheduler *s, int worker_id, Job *out_job,
                             int *out_eff_priority, long *out_wait_sec);

/* Format a job's current status string (or "<id> UNKNOWN" if not found). */
int  scheduler_format_status(Scheduler *s, const char *id, char *buf, size_t size);

int scheduler_worker_id(Scheduler *s, const char *id);
int scheduler_wait_cancel(Scheduler *s, const char *id);

/* Cancel a QUEUED or RUNNING job (journaled); reports running/finished status. */
int  scheduler_cancel(Scheduler *s, const char *id, int *out_was_running,
                      int *out_worker_id, int *out_already_finished);

/* Check whether a job exists and has reached a terminal state. */
int  scheduler_is_finished(Scheduler *s, const char *id, int *out_found);

/* Move all RUNNING jobs assigned to a disconnected worker back to QUEUED (journaled). */
void scheduler_requeue_worker_jobs(Scheduler *s, int worker_id);

/* Serialize a job submission into a single-line journal entry. */
void scheduler_format_submit_line(const Job *job, char *buf, size_t size);

/* Serialize a job state transition into a single-line journal entry. */
void scheduler_format_state_line(const char *id, JobState state, int code_or_sig,
                                 char *buf, size_t size);

/* Replay one journal line into memory during startup without writing to disk. */
int  scheduler_apply_journal_line(Scheduler *s, const char *line);

/* Reset any RUNNING jobs to QUEUED after replaying the journal on startup. */
void scheduler_requeue_all_running(Scheduler *s);

#endif /* SCHEDULER_H */
