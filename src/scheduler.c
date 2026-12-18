#include "scheduler.h"
#include "journal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#ifndef JOURNAL_LINE
#define JOURNAL_LINE 4096
#endif

/* Find a job by ID in the table (caller must hold s->lock). */
static Job *find_job_locked(Scheduler *s, const char *id) {
    for (int i = 0; i < s->count; i++) {
        if (strcmp(s->jobs[i].id, id) == 0) {
            return &s->jobs[i];
        }
    }
    return NULL;
}

/* Return 1 if the job state is final (finished jobs are never dispatched again). */
static int is_terminal_state(JobState st) {
    return st == JOB_DONE || st == JOB_KILLED_TIMEOUT ||
           st == JOB_KILLED_SIGNAL || st == JOB_CANCELLED;
}

/* Return a readable string for the given scheduling policy. */
const char *scheduler_policy_name(SchedPolicy policy) {
    switch (policy) {
        case POLICY_FIFO:           return "FIFO";
        case POLICY_PRIORITY_AGING: return "PRIORITY_AGING";
        default:                    return "UNKNOWN";
    }
}

/* Initialize the job table, sequence counter, policy, journal fd, and sync primitives. */
int scheduler_init(Scheduler *s, SchedPolicy policy, const char *team_id) {
    memset(s, 0, sizeof(*s));
    s->count = 0;
    s->next_seq = 1;
    s->policy = policy;
    s->jfd = -1;
    s->shutdown = 0;

    if (team_id && team_id[0] != '\0') {
        snprintf(s->team_id, sizeof(s->team_id), "%s", team_id);
    } else {
        snprintf(s->team_id, sizeof(s->team_id), "%s", DEFAULT_TEAM_ID);
    }

    if (pthread_mutex_init(&s->lock, NULL) != 0) {
        return -1;
    }
    if (pthread_cond_init(&s->cond, NULL) != 0) {
        pthread_mutex_destroy(&s->lock);
        return -1;
    }
    return 0;
}

/* Close the journal file descriptor and release synchronization primitives. */
void scheduler_destroy(Scheduler *s) {
    if (s->jfd >= 0) {
        close(s->jfd);
        s->jfd = -1;
    }
    pthread_cond_destroy(&s->cond);
    pthread_mutex_destroy(&s->lock);
}

/* Set the shutdown flag and wake all threads waiting on s->cond. */
void scheduler_signal_shutdown(Scheduler *s) {
    pthread_mutex_lock(&s->lock);
    s->shutdown = 1;
    pthread_cond_broadcast(&s->cond);
    pthread_mutex_unlock(&s->lock);
}

/* Format a SUBMIT journal line for a job record. */
void scheduler_format_submit_line(const Job *job, char *buf, size_t size) {
    snprintf(buf, size, "SUBMIT %s %d %d %s",
             job->id, job->timeout, job->priority, job->cmd);
}

/* Format a STATE journal line for a state transition. */
void scheduler_format_state_line(const char *id, JobState state, int code_or_sig,
                                 char *buf, size_t size) {
    switch (state) {
        case JOB_QUEUED:
            snprintf(buf, size, "STATE %s QUEUED", id);
            break;
        case JOB_RUNNING:
            snprintf(buf, size, "STATE %s RUNNING", id);
            break;
        case JOB_DONE:
            snprintf(buf, size, "STATE %s DONE %d", id, code_or_sig);
            break;
        case JOB_KILLED_TIMEOUT:
            snprintf(buf, size, "STATE %s KILLED TIMEOUT", id);
            break;
        case JOB_KILLED_SIGNAL:
            snprintf(buf, size, "STATE %s KILLED SIGNAL %d", id, code_or_sig);
            break;
        case JOB_CANCELLED:
            snprintf(buf, size, "STATE %s CANCELLED", id);
            break;
    }
}

/* Centralized journal-aware state mutator (caller must hold s->lock).
 * Writes the STATE line to jobs.log first; if journal_append fails, memory is unchanged. */
static int set_state_locked(Scheduler *s, Job *job, JobState new_state,
                            int code_or_sig, int worker_id) {
    if (!job) {
        return -1;
    }

    /* A finished job never changes again: a late worker REPORT must not overwrite
     * CANCELLED, and a duplicate REPORT must not add a second line to the journal. */
    if (is_terminal_state(job->state)) {
        return 0;
    }

    if (s->jfd >= 0) {
        char line[JOURNAL_LINE];
        scheduler_format_state_line(job->id, new_state, code_or_sig, line, sizeof(line));
        if (journal_append(s->jfd, line) != 0) {
            return -1;
        }
    }

    job->state = new_state;
    if (new_state == JOB_DONE || new_state == JOB_KILLED_SIGNAL) {
        job->exit_code = code_or_sig;
    }
    if (new_state == JOB_RUNNING) {
        job->worker_id = worker_id;
    } else if (new_state == JOB_QUEUED) {
        job->worker_id = -1;
        job->enqueue_time = time(NULL);
    } else {
        job->worker_id = -1;
    }
    return 0;
}

/* Thread-safe wrapper around the centralized journal-aware state manager. */
int scheduler_set_state(Scheduler *s, const char *id, JobState new_state,
                        int code_or_sig, int worker_id) {
    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    int rc = set_state_locked(s, job, new_state, code_or_sig, worker_id);
    if (rc == 0) {
        pthread_cond_broadcast(&s->cond);
    }
    pthread_mutex_unlock(&s->lock);
    return rc;
}

/* Journal SUBMIT first while holding s->lock, then commit the new QUEUED job to memory. */
int scheduler_submit(Scheduler *s, const char *cmd, int timeout, int priority,
                     char *out_id, size_t out_id_size) {
    if (!cmd || cmd[0] == '\0' || timeout < 1) {
        return -1;
    }
    /* One journal record = one line of at most 4095 bytes: refuse commands that
     * would not fit (or that contain a newline) instead of journalling a cut line. */
    if (strlen(cmd) >= MAX_CMD_LEN || strchr(cmd, '\n') || strchr(cmd, '\r')) {
        return -1;
    }
    if (priority < 0) priority = 0;
    if (priority > 9) priority = 9;

    pthread_mutex_lock(&s->lock);
    if (s->count >= MAX_JOBS) {
        pthread_mutex_unlock(&s->lock);
        return -1;
    }

    /* Prepare job record before committing so failed journal writes leave table clean */
    Job candidate;
    memset(&candidate, 0, sizeof(candidate));
    candidate.seq = s->next_seq;
    snprintf(candidate.id, sizeof(candidate.id), "%s-%d", s->team_id, candidate.seq);
    snprintf(candidate.cmd, sizeof(candidate.cmd), "%s", cmd);
    candidate.timeout = timeout;
    candidate.priority = priority;
    candidate.state = JOB_QUEUED;
    candidate.worker_id = -1;
    candidate.enqueue_time = time(NULL);

    /* Write-ahead to journal before mutating table or answering client */
    if (s->jfd >= 0) {
        char line[JOURNAL_LINE];
        scheduler_format_submit_line(&candidate, line, sizeof(line));
        if (strlen(line) >= JOURNAL_LINE - 1 || journal_append(s->jfd, line) != 0) {
            pthread_mutex_unlock(&s->lock);
            return -1;
        }
    }

    s->jobs[s->count++] = candidate;
    s->next_seq++;

    if (out_id && out_id_size > 0) {
        snprintf(out_id, out_id_size, "%s", candidate.id);
    }

    pthread_cond_broadcast(&s->cond);
    pthread_mutex_unlock(&s->lock);
    return 0;
}

/* Compute effective priority with aging so waiting low-priority jobs never starve. */
static int compute_effective_priority(const Job *job, time_t now, long *out_wait_sec) {
    long wait_sec = (now > job->enqueue_time) ? (long)(now - job->enqueue_time) : 0;
    if (out_wait_sec) {
        *out_wait_sec = wait_sec;
    }
    int aging_boost = (int)(wait_sec / AGING_INTERVAL_SEC);
    return job->priority + aging_boost;
}

/* Select the next QUEUED job (ignoring finished/running jobs) and journal RUNNING. */
int scheduler_dispatch_next(Scheduler *s, int worker_id, Job *out_job,
                            int *out_eff_priority, long *out_wait_sec) {
    pthread_mutex_lock(&s->lock);

    int best_idx = -1;
    int best_eff = -1;
    long best_wait = 0;
    time_t now = time(NULL);

    for (int i = 0; i < s->count; i++) {
        Job *j = &s->jobs[i];
        /* Only QUEUED jobs are eligible; finished and RUNNING jobs are never dispatched */
        if (j->state != JOB_QUEUED) {
            continue;
        }

        if (s->policy == POLICY_FIFO) {
            /* Baseline FIFO: oldest job (lowest seq) first; priority is ignored */
            if (best_idx == -1 || j->seq < s->jobs[best_idx].seq) {
                best_idx = i;
                best_eff = j->priority;
                best_wait = (now > j->enqueue_time) ? (long)(now - j->enqueue_time) : 0;
            }
        } else {
            /* Priority with Aging: highest effective priority first, ties by FIFO */
            long wait_sec = 0;
            int eff = compute_effective_priority(j, now, &wait_sec);
            if (best_idx == -1 ||
                eff > best_eff ||
                (eff == best_eff && j->seq < s->jobs[best_idx].seq)) {
                best_idx = i;
                best_eff = eff;
                best_wait = wait_sec;
            }
        }
    }

    if (best_idx == -1) {
        pthread_mutex_unlock(&s->lock);
        return 0;
    }

    Job *chosen = &s->jobs[best_idx];
    if (set_state_locked(s, chosen, JOB_RUNNING, 0, worker_id) != 0) {
        pthread_mutex_unlock(&s->lock);
        return 0;
    }

    if (out_job) {
        *out_job = *chosen;
    }
    if (out_eff_priority) {
        *out_eff_priority = best_eff;
    }
    if (out_wait_sec) {
        *out_wait_sec = best_wait;
    }

    pthread_mutex_unlock(&s->lock);
    return 1;
}

/* Format the status reply line for a job ID; returns 1 if found, 0 if UNKNOWN. */
int scheduler_format_status(Scheduler *s, const char *id, char *buf, size_t size) {
    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    if (!job) {
        snprintf(buf, size, "%s UNKNOWN", id);
        pthread_mutex_unlock(&s->lock);
        return 0;
    }

    switch (job->state) {
        case JOB_QUEUED:
            snprintf(buf, size, "%s QUEUED", job->id);
            break;
        case JOB_RUNNING:
            snprintf(buf, size, "%s RUNNING", job->id);
            break;
        case JOB_DONE:
            snprintf(buf, size, "%s DONE %d", job->id, job->exit_code);
            break;
        case JOB_KILLED_TIMEOUT:
            snprintf(buf, size, "%s KILLED TIMEOUT", job->id);
            break;
        case JOB_KILLED_SIGNAL:
            snprintf(buf, size, "%s KILLED SIGNAL %d", job->id, job->exit_code);
            break;
        case JOB_CANCELLED:
            snprintf(buf, size, "%s CANCELLED", job->id);
            break;
    }
    pthread_mutex_unlock(&s->lock);
    return 1;
}

int scheduler_worker_id(Scheduler *s, const char *id) {
    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    int wid = job && job->state == JOB_RUNNING ? job->worker_id : -1;
    pthread_mutex_unlock(&s->lock);
    return wid;
}

int scheduler_wait_cancel(Scheduler *s, const char *id) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 2;
    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    while (job && job->state == JOB_RUNNING && !s->shutdown) {
        if (pthread_cond_timedwait(&s->cond, &s->lock, &deadline) != 0) break;
    }
    int result = !job || !is_terminal_state(job->state) ? -1 : job->state == JOB_CANCELLED;
    pthread_mutex_unlock(&s->lock);
    return result;
}

/* Cancel a QUEUED or RUNNING job via centralized state manager; returns 0 if UNKNOWN. */
int scheduler_cancel(Scheduler *s, const char *id, int *out_was_running,
                     int *out_worker_id, int *out_already_finished) {
    if (out_was_running)      *out_was_running = 0;
    if (out_worker_id)        *out_worker_id = -1;
    if (out_already_finished) *out_already_finished = 0;

    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    if (!job) {
        pthread_mutex_unlock(&s->lock);
        return 0;
    }

    if (is_terminal_state(job->state)) {
        if (out_already_finished) *out_already_finished = 1;
        pthread_mutex_unlock(&s->lock);
        return 1;
    }

    int was_running = (job->state == JOB_RUNNING);
    int wid = job->worker_id;

    if (!was_running && set_state_locked(s, job, JOB_CANCELLED, 0, -1) != 0) {
        pthread_mutex_unlock(&s->lock);
        return -1;
    }

    if (was_running) {
        if (out_was_running) *out_was_running = 1;
        if (out_worker_id)   *out_worker_id = wid;
    }

    pthread_mutex_unlock(&s->lock);
    return 1;
}

/* Return 1 if the job exists and is in a terminal state, 0 otherwise. */
int scheduler_is_finished(Scheduler *s, const char *id, int *out_found) {
    pthread_mutex_lock(&s->lock);
    Job *job = find_job_locked(s, id);
    if (!job) {
        if (out_found) *out_found = 0;
        pthread_mutex_unlock(&s->lock);
        return 0;
    }
    if (out_found) *out_found = 1;
    int fin = is_terminal_state(job->state);
    pthread_mutex_unlock(&s->lock);
    return fin;
}

/* Return all RUNNING jobs owned by a disconnected worker back to QUEUED (journaled). */
void scheduler_requeue_worker_jobs(Scheduler *s, int worker_id) {
    pthread_mutex_lock(&s->lock);
    int requeued = 0;
    for (int i = 0; i < s->count; i++) {
        if (s->jobs[i].state == JOB_RUNNING && s->jobs[i].worker_id == worker_id) {
            if (set_state_locked(s, &s->jobs[i], JOB_QUEUED, 0, -1) == 0) {
                requeued = 1;
            }
        }
    }
    if (requeued) {
        pthread_cond_broadcast(&s->cond);
    }
    pthread_mutex_unlock(&s->lock);
}

/* Apply a single journal line to in-memory state during startup replay (no disk writes). */
int scheduler_apply_journal_line(Scheduler *s, const char *line) {
    if (!line || line[0] == '\0') return -1;

    pthread_mutex_lock(&s->lock);
    if (strncmp(line, "SUBMIT ", 7) == 0) {
        char id[MAX_ID_LEN];
        int timeout = 0, priority = 0, consumed = 0;
        if (sscanf(line + 7, "%31s %d %d %n", id, &timeout, &priority, &consumed) >= 3 &&
            consumed > 0 && timeout >= 1 && s->count < MAX_JOBS &&
            find_job_locked(s, id) == NULL) {
            const char *cmd = line + 7 + consumed;
            Job *job = &s->jobs[s->count++];
            memset(job, 0, sizeof(*job));
            snprintf(job->id, sizeof(job->id), "%s", id);
            snprintf(job->cmd, sizeof(job->cmd), "%s", cmd);
            job->timeout = timeout;
            job->priority = priority;
            job->state = JOB_QUEUED;
            job->worker_id = -1;
            job->enqueue_time = time(NULL);

            const char *dash = strrchr(id, '-');
            if (dash) {
                int seq = atoi(dash + 1);
                job->seq = seq;
                if (seq >= s->next_seq) {
                    s->next_seq = seq + 1;
                }
            } else {
                job->seq = s->next_seq++;
            }
            pthread_mutex_unlock(&s->lock);
            return 0;
        }
    } else if (strncmp(line, "STATE ", 6) == 0) {
        char id[MAX_ID_LEN], st1[32], st2[32];
        int code = 0;
        int n = sscanf(line + 6, "%31s %31s %31s %d", id, st1, st2, &code);
        Job *job = (n >= 2) ? find_job_locked(s, id) : NULL;
        if (job) {
            if (strcmp(st1, "QUEUED") == 0) {
                job->state = JOB_QUEUED;
            } else if (strcmp(st1, "RUNNING") == 0) {
                job->state = JOB_RUNNING;
            } else if (strcmp(st1, "DONE") == 0 && n >= 3) {
                job->state = JOB_DONE;
                job->exit_code = atoi(st2);
            } else if (strcmp(st1, "CANCELLED") == 0) {
                job->state = JOB_CANCELLED;
            } else if (strcmp(st1, "KILLED") == 0 && n >= 3) {
                if (strcmp(st2, "TIMEOUT") == 0) {
                    job->state = JOB_KILLED_TIMEOUT;
                } else if (strcmp(st2, "SIGNAL") == 0 && n >= 4) {
                    job->state = JOB_KILLED_SIGNAL;
                    job->exit_code = code;
                }
            }
            pthread_mutex_unlock(&s->lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&s->lock);
    return -1;
}

/* Reset any RUNNING jobs to QUEUED after replaying jobs.log so they run from the start. */
void scheduler_requeue_all_running(Scheduler *s) {
    pthread_mutex_lock(&s->lock);
    for (int i = 0; i < s->count; i++) {
        if (s->jobs[i].state == JOB_RUNNING) {
            s->jobs[i].state = JOB_QUEUED;
            s->jobs[i].worker_id = -1;
            s->jobs[i].enqueue_time = time(NULL);
        }
    }
    pthread_mutex_unlock(&s->lock);
}

/* Replay journal_path into memory, requeue interrupted RUNNING jobs, and open for append. */
int scheduler_recover_from_journal(Scheduler *s, const char *journal_path) {
    const char *path = (journal_path && journal_path[0] != '\0')
                       ? journal_path
                       : DEFAULT_JOURNAL_PATH;

    /* Step 1: Replay existing journal lines without writing back to disk */
    int rfd = journal_read_open(path);
    if (rfd >= 0) {
        char line[JOURNAL_LINE];
        while (journal_next(rfd, line, sizeof(line)) == 1) {
            scheduler_apply_journal_line(s, line);
        }
        journal_read_close(rfd);
    }

    /* Step 2: Reschedule any jobs that were RUNNING when the server crashed */
    scheduler_requeue_all_running(s);

    /* Step 3: Open journal for appending (trims any half-written last line) */
    pthread_mutex_lock(&s->lock);
    s->jfd = journal_open(path);
    int ok = (s->jfd >= 0) ? 0 : -1;
    pthread_mutex_unlock(&s->lock);
    return ok;
}
