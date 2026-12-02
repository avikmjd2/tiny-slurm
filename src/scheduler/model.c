#include "scheduler/scheduler.h"
#include "common/sha256.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// An enum is number, Logs and events need words, so converts number to text
const char *job_state_name(JobState state){
    static const char *names[] = {"QUEUED","RUNNING","COMPLETED","FAILED","CANCELLED","WAITING","LOST","FAILED_PERMANENT"};
    return names[state];
}

const char *worker_state_name(WorkerState state){
    static const char *names[] = {"ALIVE", "SUSPECTED", "DEAD", "DRAINING"};
    return names[state];
}

// terminal meaning job will never channge state again, once it reaches one of these states
bool job_terminal(const Job *j){
    return j->state == COMPLETED || j->state == FAILED || j->state == CANCELLED || j->state == FAILED_PERMANENT;
}

// Find job with given id
Job *find_job(Scheduler *s, int id){
    for(Job *j = s->jobs; j != NULL; j = j->next){
        if (j->id == id){
            return j;
        }
    }
    return NULL;
}

// Counts jobs that are Queued or waiting: how full is queue, compare this to QUEUE_CAPACITY
size_t queued_count(Scheduler *s){
    size_t n = 0;
    for(Job *j = s->jobs; j; j = j->next){
        if (j->state == QUEUED || j->state == WAITING){
            n++;
        }
    }
    return n;
}

// How much of this worker is currently in use?
// free cap = total-used (no stored free counters, recomputed from RUNNING Jobs every time)
void worker_usage(Scheduler *s, Worker *w, int *cores, int *ram, int *gpu, int *jobs){
    *cores = 0;
    *ram = 0;
    *gpu = 0;
    *jobs = 0;
    for(Job *j = s->jobs; j != NULL; j = j->next){
        if (j->state != RUNNING || j->worker != w){
            continue;
        }
        // if the job is running by worker w
        *cores += j->spec.cores;
        *ram += j->spec.ram;
        *gpu += j->spec.gpu;
        (*jobs)++;
    }
}

// Changes one jobs state and performs associated logging and notifications
void job_transition(Scheduler *s, Job *j, JobState state, const char *reason){
    JobState old = j->state;
    j->state = state;

    // Whenever job enters QUEUED, restart its queue_wait clock, this timestamp used by scheduler for aging, so a requeued job starts a fresh waiting period
    if(state == QUEUED){
        j->queued_at = monotime();
    }

    // Log event
    // Print the transition in the scheduler termianl including job id, old/new states, owner and reason
    log_line("SCHEDULER","Job %d %s -> %s (user %s; %s)",j->id,job_state_name(old),job_state_name(state),j->user,reason);

    // helper to send an event to the client sessions belonging to this job’s owner 
    owner_event(s, j, "Job %d %s -> %s. %s", j->id, job_state_name(old), job_state_name(state), reason); // Will be defined later

    if(job_terminal(j)){ // if new state is terminal, stuck here and done
        end_followers(s, j); // Tell helper to end livve log following and send its footer
    }
}

// Changes a workers state and warns clients whose running jobs are affected
void worker_transition(Scheduler *s, Worker *w, WorkerState state, const char *reason){
    // if worker already has that state do nothing, prevents repeated logs for same state
    if(w->state == state){
        return;
    }

    // Log the transition and update the state
    log_line("SCHEDULER","Worker %d %s -> %s (%s)",w->id,worker_state_name(w->state),worker_state_name(state),reason);
    w->state = state;

    // Visit every connected peer
    for(Peer *p = s->peers; p != NULL; p = p->next){
        if(p->role != 1){ // if not client skip
            continue;
        }
        // for each client scan their jobs and check 
        for(Job *j = s->jobs; j != NULL; j = j->next){
            // job Running, runs on this worker, clients user name mastches the jobs owner
            if(j->state == RUNNING && j->worker == w && !strcmp(j->user, p->user)){
                // format a warning and queue it to client
                char text[256];
                snprintf(text,sizeof(text),"WARNING: Worker %d %s (%s).",w->id,worker_state_name(state),reason);
                connection_text(&p->connection, M_EVENT, text);
                break; // each client recieves only one warning even if they have multiple jobs on this same worker
            }
        }
    }
}

// Given the jobspec, creates a Job
Job *create_job(Scheduler *s, const JobSpec *spec, const char *user){
    Job *j = xcalloc(1, sizeof(*j)); // Calloc with error handling
    j->id = s->next_job++; // assign job id
    j->spec = *spec; // spec

    if(spec->dependency_count){
        j->spec.dependencies = xcalloc(spec->dependency_count, sizeof(int)); // allocate the array for job ids of jobs to be done before this
        memcpy(j->spec.dependencies, spec->dependencies, spec->dependency_count * sizeof(int));
    }

    // Copy client name as username, note: Owner is username based, not connection based
    snprintf(j->user, sizeof(j->user), "%s", user);
    j->state = spec->dependency_count ? WAITING : QUEUED; // if it has dependencies, then go to waiting, else enter the queue
    j->submitted = monotime(); // when job was created
    j->queued_at = monotime(); // Wont use while waiting, later when queued then reset
    j->attempts = 1;

    // Add to the job list (Linked list)
    if(s->last_job){
        s->last_job->next = j;
    }else{
        s->jobs = j;
    }

    // Update the last job
    s->last_job = j;
    log_line("SCHEDULER", "Job %d SUBMITTED by %s -> %s", j->id, user, job_state_name(j->state));

    return j;
}

void scheduler_cleanup(Scheduler *s){
    // traverse LL and free
    while(s->peers){
        Peer *p = s->peers;
        s->peers = p->next;
        connection_close(&p->connection);
        free(p);
    }
    while(s->workers){
        Worker *w = s->workers;
        s->workers = w->next;
        free(w->hashes);
        free(w);
    }
    while(s->jobs){
        Job *j = s->jobs;
        s->jobs = j->next;
        free(j->spec.dependencies);
        buffer_free(&j->output);
        buffer_free(&j->checkpoint);
        free(j);
    }
    while(s->crons){
        Cron *c = s->crons;
        s->crons = c->next;
        free(c->spec.dependencies);
        free(c);
    }
    while(s->artifacts){
        Artifact *a = s->artifacts;
        s->artifacts = a->next;
        buffer_free(&a->bytes);
        free(a);
    }
}

// format and send a response message back to the client peer
void reply(Peer *p, const char *format, ...) {
    char text[8192];
    va_list args;
    va_start(args, format);
    // format response text safely into the buffer
    vsnprintf(text, sizeof(text), format, args);
    va_end(args);
    // queue the formatted response frame
    connection_text(&p->connection, M_RESPONSE, text);
}

// send an asynchronous event notification to all connections belonging to the job's owner
void owner_event(Scheduler *s, Job *j, const char *format, ...) {
    // buffer to hold the formatted event notification text
    char text[2048];

    // basically points to the first argument of ... and is an iterator?
    va_list args;
    va_start(args, format);

    // format the message string from args into text buffer
    vsnprintf(text, sizeof(text), format, args);
    va_end(args);

    // loop through every connected peer in the scheduler's peer list
    for (Peer *p = s->peers; p; p = p->next) {
        // ensure peer is an authenticated client session (role 1)
        // and that their login username matches this job's owner (j->user)
        // (this ensures events only reach the job's owner, even across multiple reconnected sessions)
        if (p->role == 1 && !strcmp(p->user, j->user)) {
            // send M_EVENT message frame to the client connection
            connection_text(&p->connection, M_EVENT, text);
        }
    }
}

// what to do with jobs in waiting (waiting job becomes queued when all its dependencies are complete or cancelled when any dependencies fail)
// Takes scheduler as ip to inspect and update the job list
void resolve_dependencies(Scheduler *s){
    bool changed; // track whether this scan changed any jobs state
    do{
        // Reset the flag
        changed = false;
        for(Job *j = s->jobs; j != NULL; j = j->next){
            // Skip not waiting jobs
            if(j->state != WAITING)
                continue;
            // Start by assuming every dependency is ready and none have failed
            bool ready = true;
            bool failed = false;
            // Check each dependency id stored on this job
            for(size_t i = 0; i < j->spec.dependency_count; i++){
                Job *dependency = find_job(s, j->spec.dependencies[i]);
                // Mark it failed, if refrenenced job is missing or has ended in a state other than COMPLETED
                if(!dependency || (job_terminal(dependency) && dependency->state != COMPLETED))
                    failed = true;
                // Mark it not ready, if its not yet completed
                if(!dependency || dependency->state != COMPLETED)
                    ready = false;
                // Dependency thats still running has failed = false and ready = false
            }

            if(failed){
                job_transition(s, j, CANCELLED, "Dependency failed or was cancelled");
                changed = true;
            }else if(ready){
                job_transition(s, j, QUEUED, "All dependencies completed");
                changed = true;
            }
        }
    }while(changed); // Scan again after any state change
}

// load executable binary from disk, hash with sha256, and store in scheduler artifacts list
Artifact *load_artifact(Scheduler *s, const char *path) {
    // if path has no slash, it's a bare PATH command (like "ls" or "echo") -> no binary transfer needed
    if (!strchr(path, '/'))
        return NULL;

    // buffer to read the binary file bytes into memory
    Buffer bytes = {0};

    // read file up to MAX_FRAME - 8192 bytes (leaves headroom inside 256MB wire frame)
    // if file cannot be read, does not exist, or exceeds size, return NULL to run by path
    if (!read_file(path, &bytes, MAX_FRAME - 8192u)) {
        buffer_free(&bytes);
        // no "caching" for files above MAX_FRAME-8kb limit
        return NULL;
    }

    // buffer for 64-hex-character sha256 digest + null terminator
    char hash[65];
    sha256_hex(bytes.data, bytes.len, hash);

    // check if this exact binary was already loaded and cached earlier (content addressing)
    for (Artifact *a = s->artifacts; a; a = a->next) {
        if (!strcmp(a->hash, hash)) {
            // identical hash found: free newly read bytes and reuse existing artifact
            buffer_free(&bytes);
            return a;
        }
    }

    // allocate a new Artifact node
    Artifact *a = xcalloc(1, sizeof(*a));
    // store binary data buffer
    a->bytes = bytes;
    // copy hex hash string
    memcpy(a->hash, hash, sizeof(hash));
    // prepend to scheduler's artifacts linked list
    a->next = s->artifacts;
    s->artifacts = a;
    return a;
}

// check if this worker already has the program with this sha256 hash saved
bool worker_has(Worker *w, const char *hash) {
    // if hash is empty, its a system command like "ls" so it is never cached
    if (!hash || !*hash)
        return false;
    // hashes are stored back-to-back, 65 bytes each (64 letters + '\0'), so check each slot
    for (size_t i = 0; i < w->hash_count; i++)
        if (!strcmp((char *)w->hashes + 65 * i, hash))
            return true;
    return false;
}

// delete one hash from our list of what this worker has saved (used when the worker says its file went missing)
void worker_forget(Worker *w, const char *hash) {
    for (size_t i = 0; i < w->hash_count; i++) {
        // keep looking until we find the matching hash slot
        if (strcmp((char *)w->hashes + 65 * i, hash))
            continue;
        // slide all the slots after it one spot to the left to overwrite it and shrink the count
        memmove(w->hashes + 65 * i, w->hashes + 65 * (i + 1), 65 * (w->hash_count - i - 1));
        w->hash_count--;
        return;
    }
}

// read the full list of hashes a worker sent us and replace our old list with it
void set_worker_hashes(Worker *w, Buffer *message) {
    // first number in the message tells us how many hashes are coming
    uint32_t count = get_u32(message);
    // make sure the worker isnt lying about a huge count (each hash needs at least 68 bytes in the message)
    if (count > 100000 || count > (message->len - message->pos) / 68) {
        message->bad = true;
        return;
    }
    // build the new list in a separate memory block first so a broken message doesnt wipe our old list
    unsigned char *hashes = xcalloc(count ? count : 1, 65);
    for (uint32_t i = 0; i < count; i++)
        get_text(message, (char *)hashes + i * 65, 65);
    // if reading any hash failed, throw away the half-built list and keep the old one
    if (message->bad) {
        free(hashes);
        return;
    }
    // everything read cleanly, so swap in the new list and free the old one
    free(w->hashes);
    w->hashes = hashes;
    w->hash_count = count;
}


void end_followers(Scheduler *s, Job *j) {
    // now that the job has ended, prepare a message saying how it finished
    char footer[128];
    snprintf(footer, sizeof(footer), "-- Job %d finished (%s) --", j->id, job_state_name(j->state));
    for (Peer *p = s->peers; p; p = p->next) {
        // skip anyone who is not following this job
        if (p->following != j->id)
            continue;
        // send each follower the end message and unsubscribe them from this job
        connection_text(&p->connection, M_FOLLOW_END, footer);
        p->following = 0;
    }
}

// remember the stop request and send it to the worker running this job
void stop_job(Job *j, enum StopReason reason) {
    // save this even if the worker disconnected, so recovery knows we asked it to stop
    j->stopping = reason;
    if (!j->worker || !j->worker->peer)
        return;
    Buffer b = {0};
    // include the generation so an old request cannot stop a newer execution
    put_u32(&b, j->id);
    put_u32(&b, j->generation);
    // use the message type that matches why we are stopping the job
    uint32_t type = reason == STOP_CANCEL    ? M_CANCEL
                    : reason == STOP_MIGRATE ? M_MIGRATE
                                             : M_PREEMPT;
    connection_send(&j->worker->peer->connection, type, &b);
    buffer_free(&b);
}
