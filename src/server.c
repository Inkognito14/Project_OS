#define _POSIX_C_SOURCE 200809L

#include "scheduler.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define MAX_WORKERS    64
#define LINE_BUF_SIZE  4096
#define LISTEN_BACKLOG 64
#define POLL_STEP_MS   200

typedef struct {
    int             id;            /* Unique worker ID assigned by server */
    int             fd;            /* Persistent TCP socket to worker */
    int             active;        /* 1 if slot is occupied by a live worker */
    int             max_slots;     /* Worker capacity K announced on registration */
    int             free_slots;    /* Currently available execution slots (0..K) */
    pthread_mutex_t write_lock;    /* Serializes writes to this worker's socket */
} WorkerConn;

typedef struct {
    int  fd;
    char peer_ip[INET_ADDRSTRLEN];
    int  peer_port;
} ClientArg;

static volatile sig_atomic_t g_running = 1;
static Scheduler             g_sched;
static WorkerConn            g_workers[MAX_WORKERS];
static pthread_mutex_t       g_workers_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t       dispatch_lock = PTHREAD_MUTEX_INITIALIZER;
static int                   g_next_worker_id = 1;

/* Signal handler for SIGTERM/SIGINT: triggers graceful server shutdown. */
static void handle_sigterm(int sig) {
    (void)sig;
    g_running = 0;
}

/* Signal handler for SIGCHLD: reaps any terminated child processes without blocking. */
static void handle_sigchld(int sig) {
    (void)sig;
    int saved_errno = errno;
    while (waitpid(-1, NULL, WNOHANG) > 0) {
        /* Reap all finished child processes to prevent zombies */
    }
    errno = saved_errno;
}

/* Write all len bytes to fd, retrying on partial writes or EINTR. */
static int write_all(int fd, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, p + sent, len - sent);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

/* Read exactly len bytes from fd using poll() so shutdown is never blocked. */
static int read_exact(int fd, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t got = 0;
    while (got < len) {
        struct pollfd pfd = { .fd = fd, .events = POLLIN };
        int pr = poll(&pfd, 1, POLL_STEP_MS);
        if (pr < 0) {
            if (errno == EINTR) {
                if (!g_running) return -1;
                continue;
            }
            return -1;
        }
        if (pr == 0) {
            if (!g_running) return -1;
            continue;
        }
        ssize_t n = read(fd, p + got, len - got);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

/* Read one newline-terminated line in a loop; returns length or -1 on EOF/shutdown. */
static ssize_t read_line(int fd, char *buf, size_t max_len) {
    size_t pos = 0;
    while (pos + 1 < max_len) {
        struct pollfd pfd = { .fd = fd, .events = POLLIN };
        int pr = poll(&pfd, 1, POLL_STEP_MS);
        if (pr < 0) {
            if (errno == EINTR) {
                if (!g_running) return -1;
                continue;
            }
            return -1;
        }
        if (pr == 0) {
            if (!g_running) return -1;
            continue;
        }
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            if (pos == 0) return -1;
            break;
        }
        if (c == '\n') {
            break;
        }
        if (c != '\r') {
            buf[pos++] = c;
        }
    }
    buf[pos] = '\0';
    return (ssize_t)pos;
}

/* Send a single text line followed by '\n' to fd. */
static int send_line(int fd, const char *line) {
    size_t len = strlen(line);
    if (write_all(fd, line, len) < 0) return -1;
    if (write_all(fd, "\n", 1) < 0) return -1;
    return 0;
}

/* Send a line to a worker while holding its dedicated write mutex. */
static int send_worker_line(WorkerConn *w, const char *line) {
    pthread_mutex_lock(&w->write_lock);
    int rc = send_line(w->fd, line);
    pthread_mutex_unlock(&w->write_lock);
    return rc;
}

/* Save captured job output to out/<id>.out before journaling the finished state. */
static int save_job_output(const char *id, int fd, size_t len) {
    mkdir("out", 0755);
    char path[256];
    snprintf(path, sizeof(path), "out/%s.out", id);
    FILE *fp = fopen(path, "wb");
    if (!fp) return -1;
    char buf[16384];
    int rc = 0;
    while (len) {
        size_t part = len < sizeof(buf) ? len : sizeof(buf);
        if (read_exact(fd, buf, part) < 0 || fwrite(buf, 1, part, fp) != part) {
            rc = -1;
            break;
        }
        len -= part;
    }
    if (fflush(fp) || fsync(fileno(fp))) rc = -1;
    if (fclose(fp)) rc = -1;
    if (rc) unlink(path);
    return rc;
}

/* Select the active worker with the most free slots and reserve one slot atomically. */
static WorkerConn *reserve_worker_slot(void) {
    WorkerConn *best = NULL;

    pthread_mutex_lock(&g_workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (g_workers[i].active && g_workers[i].free_slots > 0) {
            if (!best || g_workers[i].free_slots > best->free_slots) {
                best = &g_workers[i];
            }
        }
    }
    if (best) {
        best->free_slots--;
    }
    pthread_mutex_unlock(&g_workers_lock);
    return best;
}

/* Release one execution slot on worker w without exceeding its capacity K. */
static void release_worker_slot(WorkerConn *w) {
    pthread_mutex_lock(&g_workers_lock);
    if (w->active && w->free_slots < w->max_slots) {
        w->free_slots++;
    }
    pthread_mutex_unlock(&g_workers_lock);
}

/* Dispatch QUEUED jobs to workers with free slots while respecting each worker's K. */
static void dispatch_locked(void) {
    for (;;) {
        WorkerConn *target = reserve_worker_slot();
        if (!target) {
            return;
        }

        Job job;
        int eff_prio = 0;
        long wait_sec = 0;
        if (!scheduler_dispatch_next(&g_sched, target->id, &job, &eff_prio, &wait_sec)) {
            /* No QUEUED jobs left: return the reserved slot */
            release_worker_slot(target);
            return;
        }

        char msg[LINE_BUF_SIZE];
        snprintf(msg, sizeof(msg), "RUN %s %d %s", job.id, job.timeout, job.cmd);
        if (send_worker_line(target, msg) < 0) {
            /* Failed to send to worker: requeue the job and restore slot */
            scheduler_set_state(&g_sched, job.id, JOB_QUEUED, 0, -1);
            release_worker_slot(target);
            return;
        }

        printf("server: job sent %s to worker %d (policy=%s, base_prio=%d, wait=%lds, eff_prio=%d)\n",
               job.id, target->id, scheduler_policy_name(g_sched.policy),
               job.priority, wait_sec, eff_prio);
    }
}

static void dispatch_available_jobs(void) {
    pthread_mutex_lock(&dispatch_lock);
    dispatch_locked();
    pthread_mutex_unlock(&dispatch_lock);
}

/* Register a new worker with capacity K in the worker pool. */
static WorkerConn *register_worker(int fd, int k_slots) {
    if (k_slots < 1) k_slots = 1;

    pthread_mutex_lock(&g_workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!g_workers[i].active) {
            g_workers[i].id = g_next_worker_id++;
            g_workers[i].fd = fd;
            g_workers[i].active = 1;
            g_workers[i].max_slots = k_slots;
            g_workers[i].free_slots = k_slots;
            pthread_mutex_init(&g_workers[i].write_lock, NULL);
            pthread_mutex_unlock(&g_workers_lock);
            return &g_workers[i];
        }
    }
    pthread_mutex_unlock(&g_workers_lock);
    return NULL;
}

/* Remove a disconnected worker, requeue its RUNNING jobs, and dispatch to others. */
static void unregister_worker(WorkerConn *w) {
    pthread_mutex_lock(&dispatch_lock);
    int wid = w->id;
    pthread_mutex_lock(&g_workers_lock);
    w->active = 0;
    w->fd = -1;
    w->free_slots = 0;
    w->max_slots = 0;
    pthread_mutex_destroy(&w->write_lock);
    pthread_mutex_unlock(&g_workers_lock);

    scheduler_requeue_worker_jobs(&g_sched, wid);
    pthread_mutex_unlock(&dispatch_lock);
    if (g_running) {
        dispatch_available_jobs();
    }
}

/* Shut down all active worker sockets so worker threads exit promptly on SIGTERM. */
static void shutdown_all_workers(void) {
    pthread_mutex_lock(&g_workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (g_workers[i].active && g_workers[i].fd >= 0) {
            shutdown(g_workers[i].fd, SHUT_RDWR);
        }
    }
    pthread_mutex_unlock(&g_workers_lock);
}

/* Send a CANCEL command to the worker currently running job_id. */
static void notify_worker_cancel(int worker_id, const char *job_id) {
    char msg[128];
    snprintf(msg, sizeof(msg), "CANCEL %s", job_id);

    pthread_mutex_lock(&g_workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (g_workers[i].active && g_workers[i].id == worker_id) {
            send_worker_line(&g_workers[i], msg);
            break;
        }
    }
    pthread_mutex_unlock(&g_workers_lock);
}

/* Handle a persistent worker connection: register K, receive REPORTs, free slots. */
static void handle_worker_session(int fd, int k_slots, const char *ip, int port) {
    pthread_mutex_lock(&dispatch_lock);
    WorkerConn *w = register_worker(fd, k_slots);
    if (!w) {
        pthread_mutex_unlock(&dispatch_lock);
        send_line(fd, "ERROR too many workers");
        return;
    }

    printf("server: worker %d connected (%s:%d, K=%d)\n", w->id, ip, port, w->max_slots);
    int hello = send_worker_line(w, "OK");
    pthread_mutex_unlock(&dispatch_lock);
    if (hello < 0) {
        unregister_worker(w);
        return;
    }
    dispatch_available_jobs();

    char line[LINE_BUF_SIZE];
    while (g_running) {
        ssize_t n = read_line(fd, line, sizeof(line));
        if (n < 0) {
            break;
        }
        if (n == 0) {
            continue;
        }

        if (strncmp(line, "REPORT ", 7) == 0) {
            char id[MAX_ID_LEN];
            char status_word[32];
            char detail_word[32];
            int code_or_sig = 0;
            size_t out_len = 0;
            JobState final_state = JOB_DONE;
            int parsed = 0;

            if (sscanf(line + 7, "%31s %31s %31s %zu",
                       id, status_word, detail_word, &out_len) == 4 &&
                strcmp(status_word, "DONE") == 0) {
                final_state = JOB_DONE;
                code_or_sig = atoi(detail_word);
                parsed = 1;
            } else if (sscanf(line + 7, "%31s %31s %31s %zu",
                              id, status_word, detail_word, &out_len) == 4 &&
                       strcmp(status_word, "KILLED") == 0 &&
                       strcmp(detail_word, "TIMEOUT") == 0) {
                final_state = JOB_KILLED_TIMEOUT;
                parsed = 1;
            } else if (sscanf(line + 7, "%31s %31s %31s %d %zu",
                              id, status_word, detail_word, &code_or_sig, &out_len) == 5 &&
                       strcmp(status_word, "KILLED") == 0 &&
                       strcmp(detail_word, "SIGNAL") == 0) {
                final_state = JOB_KILLED_SIGNAL;
                parsed = 1;
            } else if (sscanf(line + 7, "%31s %31s %zu",
                              id, status_word, &out_len) == 3 &&
                       strcmp(status_word, "CANCELLED") == 0) {
                final_state = JOB_CANCELLED;
                parsed = 1;
            }

            if (parsed) {
                if (scheduler_worker_id(&g_sched, id) != w->id) break;
                /* Write output file to disk BEFORE journaling the finished state */
                if (save_job_output(id, fd, out_len) != 0) {
                    fprintf(stderr, "server: cannot save output of %s\n", id);
                    break;
                }

                if (scheduler_set_state(&g_sched, id, final_state, code_or_sig, -1) != 0) {
                    fprintf(stderr, "server: cannot journal final state of %s\n", id);
                    break;
                }

                char status_str[128];
                scheduler_format_status(&g_sched, id, status_str, sizeof(status_str));
                printf("server: job finished %s\n", status_str);

                release_worker_slot(w);
                dispatch_available_jobs();
            }
        }
    }

    printf("server: worker %d disconnected\n", w->id);
    unregister_worker(w);
}

/* Parse SUBMIT <timeout> [priority] <cmd>, journal + enqueue, and trigger dispatch. */
static void handle_submit_cmd(int fd, const char *args) {
    int timeout = 0;
    int priority = 0;
    int consumed = 0;
    const char *cmd = NULL;

    char token2[64];
    int c1 = 0, c2 = 0;
    if (sscanf(args, "%d %n", &timeout, &c1) != 1 || c1 <= 0 || timeout < 1) {
        send_line(fd, "ERROR invalid submit arguments");
        return;
    }

    const char *rest = args + c1;
    if (sscanf(rest, "%63s %n", token2, &c2) == 1 && c2 > 0) {
        char *endptr = NULL;
        long maybe_prio = strtol(token2, &endptr, 10);
        if (endptr && *endptr == '\0' && maybe_prio >= 0 && maybe_prio <= 9 &&
            rest[c2] != '\0') {
            priority = (int)maybe_prio;
            consumed = c1 + c2;
        } else {
            priority = 0;
            consumed = c1;
        }
    } else {
        priority = 0;
        consumed = c1;
    }

    cmd = args + consumed;
    while (*cmd == ' ') cmd++;
    if (*cmd == '\0') {
        send_line(fd, "ERROR empty command");
        return;
    }

    char id[MAX_ID_LEN];
    if (scheduler_submit(&g_sched, cmd, timeout, priority, id, sizeof(id)) != 0) {
        send_line(fd, "ERROR submit failed");
        return;
    }

    printf("server: job accepted %s (timeout=%d, priority=%d, cmd=\"%s\")\n",
           id, timeout, priority, cmd);

    send_line(fd, id);
    dispatch_available_jobs();
}

/* Handle STATUS <id> and reply with the job's current state line. */
static void handle_status_cmd(int fd, const char *args) {
    char id[MAX_ID_LEN];
    if (sscanf(args, "%31s", id) != 1) {
        send_line(fd, "ERROR missing job id");
        return;
    }
    char resp[128];
    scheduler_format_status(&g_sched, id, resp, sizeof(resp));
    send_line(fd, resp);
}

/* Handle CANCEL <id>, journal cancellation, and notify the worker if running. */
static void handle_cancel_cmd(int fd, const char *args) {
    char id[MAX_ID_LEN];
    if (sscanf(args, "%31s", id) != 1) {
        send_line(fd, "ERROR missing job id");
        return;
    }

    int was_running = 0, worker_id = -1, already_finished = 0;
    pthread_mutex_lock(&dispatch_lock);
    int found = scheduler_cancel(&g_sched, id, &was_running, &worker_id, &already_finished);

    if (was_running && worker_id > 0) notify_worker_cancel(worker_id, id);
    pthread_mutex_unlock(&dispatch_lock);
    char resp[128];
    if (found < 0) {
        send_line(fd, "ERROR journal write failed");
        return;
    }
    if (!found) {
        snprintf(resp, sizeof(resp), "%s UNKNOWN", id);
        send_line(fd, resp);
        return;
    }
    if (already_finished) {
        snprintf(resp, sizeof(resp), "%s ALREADY FINISHED", id);
        send_line(fd, resp);
        return;
    }

    if (was_running && worker_id > 0) {
        int result = scheduler_wait_cancel(&g_sched, id);
        if (result <= 0) {
            if (result < 0) send_line(fd, "ERROR cancellation unconfirmed");
            else {
                snprintf(resp, sizeof(resp), "%s ALREADY FINISHED", id);
                send_line(fd, resp);
            }
            return;
        }
    }

    printf("server: job cancelled %s\n", id);
    snprintf(resp, sizeof(resp), "%s CANCELLED", id);
    send_line(fd, resp);
}

/* Handle FETCH <id> and stream the saved output file with a length prefix. */
static void handle_fetch_cmd(int fd, const char *args) {
    char id[MAX_ID_LEN];
    if (sscanf(args, "%31s", id) != 1) {
        send_line(fd, "ERROR missing job id");
        return;
    }

    int found = 0;
    int finished = scheduler_is_finished(&g_sched, id, &found);
    char resp[128];

    if (!found) {
        snprintf(resp, sizeof(resp), "%s UNKNOWN", id);
        send_line(fd, resp);
        return;
    }
    if (!finished) {
        snprintf(resp, sizeof(resp), "%s NOT FINISHED", id);
        send_line(fd, resp);
        return;
    }

    char path[256];
    snprintf(path, sizeof(path), "out/%s.out", id);
    FILE *fp = fopen(path, "rb");
    if (!fp) {
        send_line(fd, "OK 0");
        return;
    }

    fseek(fp, 0, SEEK_END);
    long fsize = ftell(fp);
    if (fsize < 0) fsize = 0;
    fseek(fp, 0, SEEK_SET);

    char header[64];
    snprintf(header, sizeof(header), "OK %ld", fsize);
    if (send_line(fd, header) == 0 && fsize > 0) {
        char buf[16384];
        size_t rd;
        while ((rd = fread(buf, 1, sizeof(buf), fp)) > 0) {
            if (write_all(fd, buf, rd) < 0) break;
        }
    }
    fclose(fp);
}

/* Detached thread entry point for each accepted TCP client or worker connection. */
static void *connection_thread(void *arg) {
    ClientArg *ca = (ClientArg *)arg;
    int fd = ca->fd;
    char ip[INET_ADDRSTRLEN];
    int port = ca->peer_port;
    snprintf(ip, sizeof(ip), "%s", ca->peer_ip);
    free(ca);

    printf("server: client connected (%s:%d)\n", ip, port);

    char line[LINE_BUF_SIZE];
    ssize_t n = read_line(fd, line, sizeof(line));
    if (n > 0) {
        if (strncmp(line, "WORKER", 6) == 0 && (line[6] == '\0' || line[6] == ' ')) {
            int k_slots = 1;
            if (line[6] == ' ') {
                k_slots = atoi(line + 7);
            }
            handle_worker_session(fd, k_slots, ip, port);
        } else if (strncmp(line, "SUBMIT ", 7) == 0) {
            handle_submit_cmd(fd, line + 7);
        } else if (strncmp(line, "STATUS ", 7) == 0) {
            handle_status_cmd(fd, line + 7);
        } else if (strncmp(line, "CANCEL ", 7) == 0) {
            handle_cancel_cmd(fd, line + 7);
        } else if (strncmp(line, "FETCH ", 6) == 0) {
            handle_fetch_cmd(fd, line + 6);
        } else {
            send_line(fd, "ERROR unknown command");
        }
    }

    close(fd);
    return NULL;
}

/* Create, bind (INADDR_ANY + SO_REUSEADDR), and listen on the server TCP socket. */
static int create_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }

    /* Allow immediate server restart on the same port after SIGTERM or crash */
    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt(SO_REUSEADDR)");
        close(fd);
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }

    if (listen(fd, LISTEN_BACKLOG) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

/* Parse CLI args, replay jobs.log before listening, accept connections, and shut down. */
int main(int argc, char *argv[]) {
    /* Line-buffer stdout so every event log flushes immediately */
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc < 2 || argc > 3) {
        fprintf(stderr, "Usage: %s <port> [fifo|priority]\n", argv[0]);
        return 1;
    }

    char *endptr = NULL;
    long port_val = strtol(argv[1], &endptr, 10);
    if (!endptr || *endptr != '\0' || port_val < 1 || port_val > 65535) {
        fprintf(stderr, "server: invalid port '%s'\n", argv[1]);
        return 1;
    }
    int port = (int)port_val;

    /* Default to Priority-with-Aging; allow FIFO via argv[2] or SCHED_POLICY env */
    SchedPolicy policy = POLICY_PRIORITY_AGING;
    const char *policy_str = (argc == 3) ? argv[2] : getenv("SCHED_POLICY");
    if (policy_str) {
        if (strcmp(policy_str, "fifo") == 0 || strcmp(policy_str, "FIFO") == 0) {
            policy = POLICY_FIFO;
        } else if (strcmp(policy_str, "priority") == 0 || strcmp(policy_str, "PRIORITY") == 0) {
            policy = POLICY_PRIORITY_AGING;
        } else {
            fprintf(stderr, "server: unknown policy '%s' (use fifo or priority)\n", policy_str);
            return 1;
        }
    }

    const char *team_id = getenv("TEAM_ID");
    if (scheduler_init(&g_sched, policy, team_id) != 0) {
        fprintf(stderr, "server: failed to initialize scheduler\n");
        return 1;
    }

    /* Replay jobs.log, requeue interrupted RUNNING jobs, and open journal BEFORE listen() */
    if (scheduler_recover_from_journal(&g_sched, DEFAULT_JOURNAL_PATH) != 0) {
        fprintf(stderr, "server: failed to open journal '%s'\n", DEFAULT_JOURNAL_PATH);
        scheduler_destroy(&g_sched);
        return 1;
    }

    /* Ignore SIGPIPE so disconnected peers never terminate the server */
    signal(SIGPIPE, SIG_IGN);

    /* Install SIGTERM/SIGINT handler for graceful shutdown within 2 seconds */
    struct sigaction sa_term;
    memset(&sa_term, 0, sizeof(sa_term));
    sa_term.sa_handler = handle_sigterm;
    sigemptyset(&sa_term.sa_mask);
    sa_term.sa_flags = 0;
    sigaction(SIGTERM, &sa_term, NULL);
    sigaction(SIGINT, &sa_term, NULL);

    /* Install SIGCHLD reaper to ensure zero zombie child processes */
    struct sigaction sa_chld;
    memset(&sa_chld, 0, sizeof(sa_chld));
    sa_chld.sa_handler = handle_sigchld;
    sigemptyset(&sa_chld.sa_mask);
    sa_chld.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa_chld, NULL);

    int listen_fd = create_listen_socket(port);
    if (listen_fd < 0) {
        scheduler_destroy(&g_sched);
        return 1;
    }

    /* Required startup line (Details 1 §5.2) */
    printf("server: listening on port %d\n", port);

    while (g_running) {
        struct pollfd pfd = { .fd = listen_fd, .events = POLLIN };
        int pr = poll(&pfd, 1, POLL_STEP_MS);
        if (pr < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        if (pr == 0) {
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }

        ClientArg *ca = (ClientArg *)malloc(sizeof(ClientArg));
        if (!ca) {
            close(client_fd);
            continue;
        }
        ca->fd = client_fd;
        inet_ntop(AF_INET, &client_addr.sin_addr, ca->peer_ip, sizeof(ca->peer_ip));
        ca->peer_port = ntohs(client_addr.sin_port);

        pthread_t tid;
        if (pthread_create(&tid, NULL, connection_thread, ca) != 0) {
            perror("pthread_create");
            close(client_fd);
            free(ca);
            continue;
        }
        pthread_detach(tid);
    }

    /* Graceful shutdown: close listening socket, wake workers/threads, exit < 2s */
    printf("server: shutting down\n");
    close(listen_fd);
    shutdown_all_workers();
    scheduler_signal_shutdown(&g_sched);

    struct timespec ts = { .tv_sec = 0, .tv_nsec = 250000000L }; /* 250 ms */
    nanosleep(&ts, NULL);

    scheduler_destroy(&g_sched);
    return 0;
}
