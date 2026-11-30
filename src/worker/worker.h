#ifndef WORKER_H
#define WORKER_H

#include "common/buffer.h"
#include "common/net.h"
#include "common/protocol.h"
#include "common/util.h"
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>

typedef struct CacheEntry 
{
    char hash[65], path[PATH_MAX];
    uint64_t size;
    double used;                 //last use, wall-clock seconds, the LRU key
    int references;              //running jobs using it; non-zero = pinned, never evicted
    struct CacheEntry *next;
} CacheEntry;

typedef struct Run 
{
    int id, generation, cores, ram_limit, seconds, gpu;
    char command[1024], hash[65], directory[PATH_MAX];
    bool assigned, finished, reaped, checkpoint_seen, restore_present;
    pid_t pid;
    int output_fd, exit_status;
    off_t output_offset;
    double started, kill_at;
    enum StopReason stopping;
    char error[256];
    CacheEntry *program;
    Buffer restore;
    struct stat checkpoint_stat;
    uint64_t ram, peak_ram, faults, cpu_ms;
    struct rusage usage;
    struct Run *next;
} Run;

typedef struct 
{
    Connection connection;
    int id, cores, ram, gpu, discovery_port, fallback_port;
    char fallback_ip[256], tag[64], cache_directory[PATH_MAX];
    uint64_t cache_limit;
    bool draining, registered, root;
    uid_t job_uid;
    gid_t job_gid;
    CacheEntry *cache, *newest;
    Run *runs;
} WorkerRuntime;

Run *run_find(WorkerRuntime *w, int id, int generation, bool create);
int active_runs(WorkerRuntime *w);

void run_start(WorkerRuntime *w, Run *run);
void runs_tick(WorkerRuntime *w);
void runs_destroy(WorkerRuntime *w);

#endif