#ifndef SCHEDULER_H
#define SCHEDULER_H

#include "common/net.h"      // Connection, Buffer
#include "common/protocol.h" // enum StopReason and constants
#include "common/util.h"     // log_line and monotime

// Job state machines
typedef enum {
  QUEUED,
  RUNNING,
  COMPLETED,
  FAILED,
  CANCELLED,
  WAITING,
  LOST,
  FAILED_PERMANENT
} JobState;

// Worker state machines
typedef enum { ALIVE, SUSPECTED, DEAD, DRAINING } WorkerState;

// These point to each other, so forward typedef them
typedef struct Peer
    Peer; // scheduler’s record of one open TCP connection, client or a worker
typedef struct Worker Worker;
typedef struct Job Job;
typedef struct Scheduler Scheduler;

// One executable held in schedulers memory
// Its content addressed, reuse an existing artifact if hash matches
typedef struct Artifact {
  char hash[65];         // SHA-256 hash of 64 hex + NULL
  Buffer bytes;          // file contents
  struct Artifact *next; // Singly LL node
} Artifact;

// What the user asked for
typedef struct {
  char command[1024];           // path or bare command name
  int cores, ram, seconds, gpu; // resources requested
  int priority; // 1 to 3, the original value. Aging doesnt change this, it only
                // changes Job.effective_priority
  int group;    // 0 means no group
  bool preemptible;  // the -preemptible flag
  int *dependencies; // a heap array of job ids
  size_t dependency_count;
  Artifact *artifact; // executable or NULL for PATH commands like ls
} JobSpec;

struct Job {
  // Identity
  int id; // starts at 1, only goes up. Lower ID means, older submission, used
          // in FIFO
  JobSpec spec;  // a copy of request
  char user[32]; // owners login name, events go to whoever has this name
  Job *next;     // Singly Linked list
  // Scheduling state
  JobState state;   // Current state of the job
  double submitted; // when it was created (monotonic time)
  double queued_at; // reset everytime the hob enters QUEUED, start of the aging
                    // clock
  int effective_priority; // For FIFO its contant 1, for PRIORITY recomputed
                          // each pass its priority - (Waited/10) floored at 1
  int attempts; // fault attempts, starting at 1 (Only a worker death increments
                // it. Preemption, Migration and cache misses dont)
  int generation; // this prevents races, it increments every time a job is
                  // dispatched. Every worker message about a job carries (id,
                  // generation) and message_job ignores any whose gen isnt
                  // current
  // So a late result or output chunk can never corrupt the new run

  // Placement and Control
  Worker *worker; // where it runs or last ran. It stays set after completion so
                  // status can show it
  int migrated_from; // worker ID to avoid on the next placement. Worker ID
                     // starts at 1001, so 0 means none
  int hold_for; // set on preemption victims, its the id of priority 1 job that
                // must start before this victim may be rescheduled
  int quota_favored_job; // remembers which job this one was last skipped for,
                         // so fair share log line is printed once per pair
                         // instead of every tick
  enum StopReason
      stopping; // a pending stop request (cancel, preempt, migrate). The
                // scheduler requests and the worker reports. if the worker dies
                // mid stop, rescue_jobs reads this to decide what to do

  // Results
  char diagnosis[512];        // plain language failure reason
  Buffer output;              // Sliding window of last 64 KB of output
  Buffer checkpoint;          // latest checkpoint blob
  unsigned checkpoint_number; // counts across the jobs whole life, all attempts
  double checkpoint_at;       // arrival time, used for age in status

  // Telemetry
  uint64_t ram, peak_ram, faults, cpu_ms;
  int pid;
};

struct Worker {
  int id, cores, ram, gpu; // adtvertised totals
  WorkerState state;       // 4 possible states
  bool draining; // a stick flag, a draining wworker that goes into suspected
                 // must recover to draining not alive
  bool departed; // finished draining and disconnected
  double heartbeat_at;   // monotonic time of last valid heartbeat
  double cpu;            // load percent from last heartbeat
  unsigned char *hashes; // Cache view, one flat allocation of consecutive
  size_t hash_count;
  Peer *peer;   // live connection or null after a disconnect
  Worker *next; // workers are prepended, so list is newest first
};

// A recurring job template, not a job
// it remembers run this job every N seconds and the scheduler stamps out a
// fresh ordinary job from it each time its due
typedef struct Cron {
  // basically cron is a job that is supposed to repeat every x seconds and so
  // every time the time >= due this spawns a new job
  int id;         // template ID
  int interval;   // second between copies
  int runs;       // how many copies have been injected so far
  bool cancelled; // template still stays in lost
  double due;     // absolute monotonic time of next injection
  char user[32];  // owner, copied into every spawned job so events go to right
                  // person
  JobSpec spec;   // full jobspec, every copy gets this same spec
  struct Cron *next; // SLL
} Cron;

// One TCP connection
struct Peer {
  Connection connection; // fd, input output buffers and failed flag
  Scheduler *scheduler;
  int role;            // 0: handshake, 1: client, 2: worker
  char user[32];       // client login name
  int following;       // job ID being followed with logs -f or 0. One job per
                       // connection
  double connected_at; // for the 10s handshake timeout
  Worker *worker;      // set only for role 2
  Peer *next;          // SLL
};

// Whole system state
struct Scheduler {
  int listener, discovery, port; // TCP and UDP socket fds, port is TCP port,
                                 // sent in discovery replies
  bool priority;                 // true for priority, false for FIFO
  int next_job;                  // starts at 1
  int next_worker;               // starts at 1001
  int next_cron;                 // starts at 1
  Job *jobs, *last_job; // head and tail of job list in submission order, tail
                        // pointer makes append O(1)
  // Pointer to other lists
  Worker *workers;
  Peer *peers;
  Cron *crons;
  Artifact *artifacts;
};

const char *job_state_name(JobState state);
const char *worker_state_name(WorkerState state);
bool job_terminal(const Job *j);
Job *find_job(Scheduler *s, int id);
size_t queued_count(Scheduler *s);
void worker_usage(Scheduler *s, Worker *w, int *cores, int *ram, int *gpu,
                  int *jobs);
void worker_transition(Scheduler *s, Worker *w, WorkerState state,
                       const char *reason);
void resolve_dependencies(Scheduler *s);
void scheduling_pass(Scheduler *s);
void scheduler_timers(Scheduler *s);
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason);
void send_assignment(Scheduler *s, Job *j, bool force_binary);
void reply(Peer *p, const char *format, ...)
    __attribute__((format(printf, 2, 3)));
void handle_command(Peer *p, const char *command);
// create and append a new job to scheduler
Job *create_job(Scheduler *s, const JobSpec *spec, const char *user);
// load executable artifact from disk
Artifact *load_artifact(Scheduler *s, const char *path);
// send event notifications to all active connections belonging to a job's owner
void owner_event(Scheduler *s, Job *j, const char *format, ...)
    __attribute__((format(printf, 3, 4)));
// check if this worker already has the program with this sha256 hash saved
bool worker_has(Worker *w, const char *hash);
// delete one hash from our list of what this worker has saved cos we found out
// it has been deleted via above function
void worker_forget(Worker *w, const char *hash);
// Whenever a worker connects (M_REGISTER) or adds/evicts a cached program (M_CACHE_LIST),
// it sends the scheduler a complete snapshot of every SHA-256 hash it currently has on disk.
// set_worker_hashes reads that message and replaces the scheduler's saved list (w->hashes) for that worker.
void set_worker_hashes(Worker *w, Buffer *message);

void end_followers(Scheduler *s, Job *j);

// record why the job should stop and send the request to its worker
void stop_job(Job *j, enum StopReason reason);

void scheduler_message(void *context, uint32_t type, Buffer *message);
void scheduler_cleanup(Scheduler *s);

#endif
