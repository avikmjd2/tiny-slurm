/* Exercises the real protocol, scheduler, cache and fork/exec runner over local
 * socketpairs. This also works in environments that prohibit TCP/UDP sockets. */
#include "scheduler/scheduler.h"
#include "worker/worker.h"
#include "common/sha256.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <time.h>

#define CHECK(condition)                                                                           \
    do {                                                                                           \
        if (!(condition)) {                                                                        \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);                   \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)

typedef struct {
    Connection connection;
    Buffer transcript, events, output;
    int follow_ends;
} TestClient;
typedef struct {
    Scheduler scheduler;
    WorkerRuntime workers[5];
    size_t worker_count;
    TestClient clients[4];
    size_t client_count;
    double heartbeat_at;
    char directory[PATH_MAX];
} Cluster;

static void append_text(Buffer *b, const void *data, size_t n) {
    if (b->len && b->data[b->len - 1] == 0)
        b->len--;
    buffer_append(b, data, n);
    buffer_append(b, "", 1);
}
static bool contains(Buffer *b, const char *s) {
    size_t length = strlen(s);
    if (length > b->len)
        return false;
    for (size_t i = 0; i <= b->len - length; i++)
        if (!memcmp(b->data + i, s, length))
            return true;
    return false;
}
static void receive_client(void *context, uint32_t type, Buffer *message) {
    TestClient *client = context;
    size_t size;
    if (type == M_LOG) {
        (void)get_u32(message);
        const unsigned char *data = get_blob(message, &size);
        if (buffer_done(message))
            append_text(&client->output, data, size);
    } else {
        const unsigned char *data = get_blob(message, &size);
        if (!buffer_done(message))
            return;
        append_text(&client->transcript, data, size);
        append_text(&client->transcript, "\n", 1);
        if (type == M_EVENT) {
            append_text(&client->events, data, size);
            append_text(&client->events, "\n", 1);
        }
        if (type == M_FOLLOW_END)
            client->follow_ends++;
    }
}
static Peer *new_peer(Cluster *c, int *remote) {
    int pair[2];
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    Peer *p = xcalloc(1, sizeof(*p));
    connection_init(&p->connection, pair[0]);
    p->scheduler = &c->scheduler;
    p->connected_at = monotime();
    p->next = c->scheduler.peers;
    c->scheduler.peers = p;
    *remote = pair[1];
    return p;
}
static void pump(Cluster *c, double seconds) {
    double deadline = monotime() + seconds;
    do {
        for (size_t i = 0; i < c->client_count; i++)
            connection_flush(&c->clients[i].connection);
        for (size_t i = 0; i < c->worker_count; i++)
            connection_flush(&c->workers[i].connection);
        for (Peer *p = c->scheduler.peers; p; p = p->next)
            if (!p->connection.failed)
                connection_read(&p->connection, scheduler_message, p);
        scheduler_timers(&c->scheduler);
        scheduling_pass(&c->scheduler);
        for (Peer *p = c->scheduler.peers; p; p = p->next)
            connection_flush(&p->connection);
        for (size_t i = 0; i < c->worker_count; i++) {
            WorkerRuntime *w = &c->workers[i];
            if (w->connection.fd < 0 || w->connection.failed)
                continue;
            connection_read(&w->connection, worker_message, w);
            runs_tick(w);
        }
        if (monotime() - c->heartbeat_at >= 1) {
            for (size_t i = 0; i < c->worker_count; i++)
                if (c->workers[i].registered && !c->workers[i].connection.failed)
                    send_heartbeat(&c->workers[i]);
            c->heartbeat_at = monotime();
        }
        for (size_t i = 0; i < c->client_count; i++)
            connection_read(&c->clients[i].connection, receive_client, &c->clients[i]);
        struct timespec pause = {.tv_nsec = 10000000};
        nanosleep(&pause, NULL);
    } while (monotime() < deadline);
}
static void add_client(Cluster *c, const char *user) {
    CHECK(c->client_count < 4);
    TestClient *client = &c->clients[c->client_count++];
    int fd;
    new_peer(c, &fd);
    connection_init(&client->connection, fd);
    connection_text(&client->connection, M_LOGIN, user);
    pump(c, .04);
    CHECK(contains(&client->transcript, user));
}
static Cluster *cluster_new(bool priority) {
    Cluster *c = xcalloc(1, sizeof(*c));
    c->scheduler = (Scheduler){.listener = -1,
                               .discovery = -1,
                               .next_job = 1,
                               .next_worker = 1001,
                               .next_cron = 1,
                               .priority = priority};
    strcpy(c->directory, "/tmp/osn_acceptance_XXXXXX");
    CHECK(mkdtemp(c->directory));
    add_client(c, "alice");
    return c;
}
static WorkerRuntime *add_worker(Cluster *c, int cores, int gpu, int cache_mb) {
    CHECK(c->worker_count < 5);
    size_t index = c->worker_count++;
    WorkerRuntime *w = &c->workers[index];
    w->cores = cores;
    w->ram = 512;
    w->gpu = gpu;
    strcpy(w->tag, "WORKER");
    char directory[PATH_MAX], limit[32];
    CHECK(snprintf(directory, sizeof(directory), "%s/cache%zu", c->directory, index) <
          (int)sizeof(directory));
    snprintf(limit, sizeof(limit), "%d", cache_mb);
    setenv("OSN_CACHE_DIR", directory, 1);
    setenv("OSN_CACHE_SIZE_MB", limit, 1);
    CHECK(cache_init(w));
    w->root = geteuid() == 0;
    if (w->root) {
        struct passwd *nobody = getpwnam("nobody");
        CHECK(nobody);
        w->job_uid = nobody->pw_uid;
        w->job_gid = nobody->pw_gid;
    }
    int fd;
    new_peer(c, &fd);
    connection_init(&w->connection, fd);
    Buffer b = {0};
    put_u32(&b, cores);
    put_u32(&b, w->ram);
    put_u32(&b, gpu);
    cache_inventory(w, &b);
    connection_send(&w->connection, M_REGISTER, &b);
    buffer_free(&b);
    pump(c, .06);
    CHECK(w->registered);
    return w;
}
static void cluster_free(Cluster *c) {
    for (size_t i = 0; i < c->worker_count; i++) {
        runs_destroy(&c->workers[i]);
        connection_close(&c->workers[i].connection);
        cache_free(&c->workers[i]);
    }
    for (size_t i = 0; i < c->client_count; i++) {
        connection_close(&c->clients[i].connection);
        buffer_free(&c->clients[i].transcript);
        buffer_free(&c->clients[i].events);
        buffer_free(&c->clients[i].output);
    }
    scheduler_cleanup(&c->scheduler);
    remove_tree(c->directory);
    free(c);
}
static void command(Cluster *c, size_t client, const char *text) {
    connection_text(&c->clients[client].connection, M_COMMAND, text);
    pump(c, .04);
    CHECK(!c->clients[client].connection.failed);
}
static Job *submit(Cluster *c, size_t client, const char *path, const char *flags) {
    char text[4096];
    int id = c->scheduler.next_job;
    snprintf(text, sizeof(text), "submit %s %s", path, flags);
    command(c, client, text);
    Job *j = find_job(&c->scheduler, id);
    CHECK(j);
    return j;
}
static void wait_state(Cluster *c, Job *j, JobState state, double seconds) {
    double deadline = monotime() + seconds;
    while (j->state != state && monotime() < deadline)
        pump(c, .02);
    if (j->state != state)
        fprintf(stderr,
                "Job %d: expected %s, got %s (%s)\n",
                j->id,
                job_state_name(state),
                job_state_name(j->state),
                j->diagnosis);
    CHECK(j->state == state);
}
static void
script(Cluster *c, const char *name, const char *body, size_t padding, char out[PATH_MAX]) {
    CHECK(snprintf(out, PATH_MAX, "%s/%s", c->directory, name) < PATH_MAX);
    Buffer b = {0};
    buffer_append(&b, "#!/bin/sh\n", 10);
    buffer_append(&b, body, strlen(body));
    buffer_append(&b, "\n#", 2);
    for (size_t i = 0; i < padding; i++)
        buffer_append(&b, "x", 1);
    buffer_append(&b, "\n", 1);
    CHECK(write_file(out, b.data, b.len, 0755));
    buffer_free(&b);
}

static void test_pipeline_cache_and_output(void) {
    Cluster *c = cluster_new(true);
    WorkerRuntime *w = add_worker(c, 2, 0, 512);
    char path[PATH_MAX];
    script(c, "hello", "echo hello; echo error >&2", 0, path);
    Job *first = submit(c, 0, path, "-cores 1 -ram 64 -time 5 -prio 2");
    wait_state(c, first, COMPLETED, 3);
    CHECK(contains(&first->output, "hello\nerror\n"));
    CHECK(w->cache && !w->cache->next);
    Job *second = submit(c, 0, path, "-cores 1 -ram 64 -time 5 -prio 2");
    wait_state(c, second, COMPLETED, 3);
    CHECK(unlink(w->cache->path) == 0);
    Job *third = submit(c, 0, path, "-cores 1 -ram 64 -time 5 -prio 2");
    wait_state(c, third, COMPLETED, 3);
    CHECK(third->attempts == 1 && access(w->cache->path, R_OK) == 0);
    script(c, "hello", "echo changed", 0, path);
    Job *changed = submit(c, 0, path, "-cores 1 -ram 64 -time 5 -prio 2");
    wait_state(c, changed, COMPLETED, 3);
    CHECK(contains(&changed->output, "changed"));
    CHECK(w->cache->next);
    Job *bare = submit(c, 0, "ls", "-cores 1 -ram 64 -time 5 -prio 2");
    wait_state(c, bare, COMPLETED, 3);
    CHECK(!bare->spec.artifact);
    char text[64];
    snprintf(text, sizeof(text), "status %d", changed->id);
    command(c, 0, text);
    CHECK(contains(&c->clients[0].transcript, "Peak RAM:"));
    cluster_free(c);
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);
    puts("TEST pipeline/output/cache repair");
    test_pipeline_cache_and_output();
    puts("All 1 IPC acceptance groups passed.");
    return 0;
}
