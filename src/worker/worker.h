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

#define OUTPUT_LIMIT_BYTES ((rlim_t)64 * 1024 * 1024)
#define ADDRESS_SPACE_SLACK ((rlim_t)64 * 1024 * 1024)

typedef struct CacheEntry 
{
    char hash[65], path[PATH_MAX];
    uint64_t size;
    double used;                 //last use, wall-clock seconds, the LRU key
    int references;              //running jobs using it; non-zero = pinned, never evicted
    bool verified;               //content hash already checked since this worker started
    off_t verified_size;         //file size and modification time when the hash was last checked,
    struct timespec verified_mtime; //if either changes the file is hashed again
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
    double memory_checked;
    rlim_t nproc_limit; // the process limit the job was started with
    bool nproc_hit;     // the job failed while its user was at that limit (a fork bomb)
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
// stop the job's process group for the given reason
void run_stop(WorkerRuntime *w, Run *run, enum StopReason reason);
void runs_tick(WorkerRuntime *w);
void runs_destroy(WorkerRuntime *w);

// handle messages from the scheduler, like registration and job assignments
void worker_message(void *context, uint32_t type, Buffer *message);
// save the executable bytes in the cache and return its entry
CacheEntry *cache_store(WorkerRuntime *w, const char *name, const char *hash,
                        const void *data, size_t size);
// find a cached executable using its hash
CacheEntry *cache_find(WorkerRuntime *w, const char *hash);

// set up the worker's cache before it starts taking jobs
bool cache_init(WorkerRuntime *w);
// add the hashes of cached executables to a message for the scheduler
void cache_inventory(WorkerRuntime *w, Buffer *b);
// free the memory used to track cached executables
void cache_free(WorkerRuntime *w);
// send the scheduler an update saying the worker is alive and how its jobs are doing
void send_heartbeat(WorkerRuntime *w);


void read_telemetry(Run *run);

void cache_touch(CacheEntry *entry);
void cache_mark_verified(CacheEntry *entry);
bool cache_still_verified(CacheEntry *entry);
void runs_cleanup_stale(WorkerRuntime *w);
void cache_prune(WorkerRuntime *w);
void cache_notify(WorkerRuntime *w);
void cache_forget(WorkerRuntime *w, CacheEntry *entry);
#endif
