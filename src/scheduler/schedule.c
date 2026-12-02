#include "scheduler/scheduler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// Decide which job comes first
// function for qsort on Job*
static int ordered_jobs(const void *left, const void *right){

    const Job *a = *(Job *const *)left, *b = *(Job *const *)right;

    // Check first by priority (even in fifo, since priority is same there), smaller first
    if(a->effective_priority != b->effective_priority)
        return a->effective_priority - b->effective_priority;

    // Sort by job id second fifo
    return (a->id > b->id) - (a->id < b->id);
}

// Count what one user already holds
// Take the scheduler  and user name and returns that users core count
static int64_t user_cores(Scheduler *s, const char *user){
    int64_t cores = 0;
    // iterate over all the running jobs for this user
    for(Job *j = s->jobs; j != NULL; j = j->next){
        if(j->state == RUNNING && !strcmp(j->user, user))
            cores += j->spec.cores;
    }
    return cores;
}

// Decide whether to skip one queued job
// Returns true if this queued job should be skipped for the current pass
static bool quota_skip(Scheduler *s, Job *j){
    // start clusters total core count at 0
    int64_t total = 0;
    for(Worker *w = s->workers; w; w = w->next){
        // Count cores from workers that havent died or left after draining
        if(w->state != DEAD && !w->departed)
            total += w->cores;
    }
    // Check whether this jobs owner holds half or less
    if(user_cores(s, j->user) * 2 <= total){
        // clear the previous skip record and let this job proceed to worker matching
        // qouta_favoured_job holds the id of job which most recently let to this job ebing skipped
        j->quota_favored_job = 0;
        return false;
    }
    // if current owner is over qouta
    // Look through job list for someone else whos waiting
    for(Job *other = s->jobs; other != NULL; other = other->next){
        // queued, belongs to diff user, and that user holds less than half
        if(other->state == QUEUED && strcmp(other->user, j->user) && user_cores(s, other->user) * 2 <= total){
            // log why j is being skipped only if this is a different job from the previous one which caused this skip
            if(j->quota_favored_job != other->id){
                log_line("SCHEDULER","Skipping Job %d (user %s, quota exceeded) in favor of Job %d (user %s)",j->id,j->user,other->id,other->user);
            }
            j->quota_favored_job = other->id;
            return true;
        }
    }
    j->quota_favored_job = 0;
    return false;
}
    
// Checks whether one worker can take a job
static bool qualifies(Scheduler *s, Worker *w, Job *j) {
    if(w->state != ALIVE || !w->peer || w->peer->connection.failed)
        return false;
    int cores, ram, gpu, jobs;
    // Get its core details
    worker_usage(s, w, &cores, &ram, &gpu, &jobs);

    return j->spec.cores <= w->cores - cores && j->spec.ram <= w->ram - ram && j->spec.gpu <= w->gpu - gpu;
}

// Loop through the jobs and rescue the ones running on this worker
static void rescue_jobs(Scheduler *s, Worker *w){
    for(Job *j = s->jobs; j; j = j->next){
        if(j->state != RUNNING || j->worker != w)
            continue;
        // Clear the worker pointer and pid
        j->worker = NULL;
        j->pid = 0;
        // Check why the job was running or stopping

        // user requested cancellation, mark it cancelled
        if(j->stopping == STOP_CANCEL){
            job_transition(s, j, CANCELLED, j->diagnosis);
            continue;
        }
        // Job was being preempted or migrated
        if(j->stopping == STOP_PREEMPT || j->stopping == STOP_MIGRATE){
            // Put it back in Queue without charging a retry
            if(j->stopping == STOP_MIGRATE)
            // For migration, remember worker it came from
                j->migrated_from = w->id;
            j->stopping = STOP_NONE;
            job_transition(s, j, QUEUED, "Worker lost during requested stop; no retry charged");
            continue;
        }
        // if worker died during normal run, mark job lost
        job_transition(s, j, LOST, "Worker declared DEAD");
        // if attempts used up
        if(j->attempts >= MAX_ATTEMPTS){
            snprintf(j->diagnosis,sizeof(j->diagnosis),"Retry limit exceeded after %d attempts",MAX_ATTEMPTS);
            // Mark it failed permanent
            job_transition(s, j, FAILED_PERMANENT, j->diagnosis);
        }else{ // if attempts remain requeue the job
            j->attempts++;
            job_transition(s, j, QUEUED, "Retry after worker failure; latest checkpoint retained");
        }
    }
}

// Compare two workers that already qualify for job
// return true if worker a wins, and fills the reason in log
// Earlier only Lower Cpu load, then fewer running jobs, then lower id
// Now above these 3, first prefer an idle worker over busy one, then worker thats already cached the jobs executable
static bool preferred(Scheduler *s, Worker *a, Worker *b, Job *j, const char **reason){
    int used_cores_a, used_ram_a, used_gpus_a, running_jobs_a;
    int used_cores_b, used_ram_b, used_gpus_b, running_jobs_b;
    worker_usage(s, a, &used_cores_a, &used_ram_a, &used_gpus_a, &running_jobs_a);
    worker_usage(s, b, &used_cores_b, &used_ram_b, &used_gpus_b, &running_jobs_b);
    // Check whether exactly one worker is idle
    if((running_jobs_a == 0) != (running_jobs_b == 0)){
        *reason = "idle vs busy";
        return running_jobs_a == 0; // return true if a idle, else false
    }
    // Get the executables hash if the job has an artifact 
    const char *hash = j->spec.artifact ? j->spec.artifact->hash : "";
    bool has_binary_a = worker_has(a, hash), has_binary_b = worker_has(b, hash);
    if(has_binary_a != has_binary_b){
        *reason = "binary cached vs not cached within the same idle/busy group";
        return has_binary_a;
    }

    // loads within 5 percentage points count as equal: a live reading always differs a little,
    // so without this the "fewer running jobs" rule below would almost never be reached
    if(a->cpu - b->cpu >= 5.0 || b->cpu - a->cpu >= 5.0){
        *reason = "lower CPU load";
        return a->cpu < b->cpu;
    }
    if(running_jobs_a != running_jobs_b){
        *reason = "fewer running jobs";
        return running_jobs_a < running_jobs_b;
    }
    *reason = "equal load and job count; lower worker ID";
    return a->id < b->id;
}

// Reads the current time once, then updates the workers state
void scheduler_timers(Scheduler *s){
    double now = monotime();
    for(Worker *w = s->workers; w; w = w->next){
        if(w->state == DEAD)
            continue;
        int c, r, g, jobs;
        worker_usage(s, w, &c, &r, &g, &jobs);
        // Skip if it was marked departed or it drained, disconnected and has no jobs left
        if(w->departed || (w->draining && !w->peer && !jobs))
            continue; // a clean exit shouldnt count as a missed heartbeat
        double silent = now - w->heartbeat_at;
        if(silent >= 6.3){
            worker_transition(s, w, DEAD, "3 missed heartbeats");
            if(w->peer)
                w->peer->connection.failed = true;
            rescue_jobs(s, w);
        }else if(silent >= 2.3){
            worker_transition(s, w, SUSPECTED, "missed heartbeat");

        }
    }
    // check every cron template and spawn a real job whenever its scheduled time arrives
    for (Cron *c = s->crons; c; c = c->next) {
        // skip if cancelled, not time yet, or queue is full (leave c->due unchanged so it runs asap once space opens instead of being skipped)
        if (c->cancelled || now < c->due || queued_count(s) >= QUEUE_CAPACITY)
            continue;
        // create a normal queued job using the saved template spec and owner
        Job *j = create_job(s, &c->spec, c->user);
        c->runs++;
        // move next due time forward by a fixed interval so runs stay on schedule
        c->due += c->interval;

        // notify the owner and log which job number was spawned
        owner_event(s, j, "Cron %d injected Job %d (run #%d).", c->id, j->id, c->runs);
        log_line("SCHEDULER",
                 "Cron %d injected Job %d (run #%d, user %s)",
                 c->id,
                 j->id,
                 c->runs,
                 c->user);
    }
}


//WB AVIK
// Sort order for preemption victims: lowest priority first (the larger number), newest first among equals
static int victim_order(const void *left, const void *right)
{
    const Job *a = *(Job *const *)left, *b = *(Job *const *)right;
    if (a->spec.priority != b->spec.priority)
    return b->spec.priority - a->spec.priority;
    return (b->id > a->id) - (b->id < a->id);
}

// What preempting jobs on one worker would cost
typedef struct
{
    Worker *worker;
    size_t last;      // index of the last victim in the sorted array, the plan is victims[0..last] on this worker
    int count, cores; // how many jobs it kills, how many cores it takes away
    int importance;   // priority number of the most important victim (a bigger number is less important)
} Plan;

// Is plan a less harmful than plan b? Spare the most important work, then kill fewer jobs,
// then take fewer cores, and break the tie with the lower worker ID so the result is always the same.
static bool better_plan(const Plan *a, const Plan *b)
{
    if (a->importance != b->importance)
    return a->importance > b->importance;
    if (a->count != b->count)
    return a->count < b->count;
    if (a->cores != b->cores)
    return a->cores < b->cores;
    return a->worker->id < b->worker->id;
}

// A priority 1 job found no worker with room. Stop just enough preemptible jobs on one worker.
static bool try_preemption(Scheduler *s, Job *urgent)
{
    if (urgent->effective_priority != 1)
        return false;

    // A previous pass may already have asked for victims for this job, wait for them to stop
    for (Job *j = s->jobs; j; j = j->next)
    {
        if (j->hold_for == urgent->id && j->state == RUNNING)
        return true;
    }

    // Candidates: running, preemptible and not already being stopped
    size_t count = 0;
    for (Job *j = s->jobs; j; j = j->next)
    {
        if (j->state == RUNNING && j->spec.preemptible && j->stopping == STOP_NONE)
         count++;

    }
    if (!count)
    return false;

    Job **victims = xcalloc(count, sizeof(*victims));
    size_t n = 0;
    for (Job *j = s->jobs; j; j = j->next)
    {
        if (j->state == RUNNING && j->spec.preemptible && j->stopping == STOP_NONE)
        victims[n++] = j;
    }
    qsort(victims, n, sizeof(*victims), victim_order);

    // For every worker, take the shortest prefix of its victims that makes room in cores, RAM and GPU
    Plan best = {0};
    int found = 0;
    for (Worker *w = s->workers; w; w = w->next)
    {
        if (w->state != ALIVE || !w->peer || w->peer->connection.failed)
        continue;
        int cores, ram, gpu, jobs;
        worker_usage(s, w, &cores, &ram, &gpu, &jobs);
        int free_cores = w->cores - cores, free_ram = w->ram - ram, free_gpu = w->gpu - gpu;

        Plan plan = {.worker = w};
        bool fits = false;
        for (size_t i = 0; i < n && !fits; i++)
        {
            Job *j = victims[i];
            if (j->worker != w)
            continue;
            free_cores += j->spec.cores;
            free_ram += j->spec.ram;
            free_gpu += j->spec.gpu;
            plan.count++;
            plan.cores += j->spec.cores;
            plan.importance = j->spec.priority;
            plan.last = i;
            fits = urgent->spec.cores <= free_cores && urgent->spec.ram <= free_ram &&
                   urgent->spec.gpu <= free_gpu;
        }
        if (!fits)
        continue;
        found++;
        if (found == 1 || better_plan(&plan, &best))
            best = plan;
    }

    if (!found)
    {
        free(victims);
        return false;
    }

    // Stop the victims of the chosen plan. They are held back until the urgent job has started.
    if (found > 1)
    log_line("SCHEDULER", "Preemption for Job %d: %d workers could make room, chose Worker %d (%d job(s), %d core(s))",
                 urgent->id, found, best.worker->id, best.count, best.cores);
    for (size_t i = 0; i <= best.last; i++)
    {
        Job *j = victims[i];
        if (j->worker != best.worker)
        continue;
        j->hold_for = urgent->id;
        stop_job(j, STOP_PREEMPT);
        log_line("SCHEDULER", "Preempting Job %d on Worker %d for priority 1 Job %d",
                 j->id, best.worker->id, urgent->id);
    }
    free(victims);
    return true;
}
//WB AVIK ENDS


void scheduling_pass(Scheduler *s){
    resolve_dependencies(s);

    // Count the queued jobs
    size_t n = 0;
    for(Job *j = s->jobs; j != NULL; j = j->next){
        if(j->state == QUEUED)
            n++;
    }
    if(!n)
        return;
    // build a temp array of pointers to these jobs
    Job **ordered = xcalloc(n, sizeof(*ordered));
    size_t i = 0;
    double now = monotime();
    for(Job *j = s->jobs; j; j = j->next){
        if(j->state != QUEUED)
            continue;
        // Update the jobs priority, every 10 seconds decrease priority by 1, thus moving waiting job up
        // In FiFo all jobs at 1
        int aging = (int)((now - j->queued_at) / 10);
        int previous = j->effective_priority; // value from the last pass (0 for a job that was never sorted)
        j->effective_priority = s->priority ? j->spec.priority - aging : 1;
        if(j->effective_priority < 1)
            j->effective_priority = 1;
        // Log once each time aging moves the job up a level, so the aging is visible in the scheduler log
        // previous is 0 on the first pass, and a requeued job starts again from its own priority, so neither logs
        if(s->priority && previous && j->effective_priority < previous)
            log_line("SCHEDULER", "Job %d aged: priority %d -> %d (waited %ds)", j->id, previous, j->effective_priority, aging * 10);
        ordered[i++] = j;
    }

    // Sort the jobs
    qsort(ordered, n, sizeof(*ordered), ordered_jobs);

    for(i = 0; i < n; i++){
        Job *j = ordered[i];

        // A preempted job goes back in the queue 
        // This prevents it from taking the resources it just freed while urgent job is still waiting to start
        if(j->hold_for){ // Check if this job is held for another job 
            Job *urgent = find_job(s, j->hold_for); // Look up the urgent job that caused this hold
            // Keep the hold if: 1) urgent job exists 2) it hasnt reached a final state 3) it hasnt confirmed that its started
            // non zero pid means the worker reported that it has launched the job
            if(urgent && !job_terminal(urgent) && !(urgent->state == RUNNING && urgent->pid))
                continue;
            j->hold_for = 0; // otherwise clear the hold
        }

        // Add a fair share check, skip the over qouta users job in favour of others
        if(quota_skip(s, j))
            continue;

        // Check if any other worker qualifies other than the migrated from to decide whether to skip it or not
        bool alternative = false;
        if(j->migrated_from){
            for(Worker *w = s->workers; w; w = w->next){
                if(w->id != j->migrated_from && qualifies(s, w, j)){
                    alternative = true;
                    break;
                }
            }
        }

        // Updated to find the best qualifying job
        // Most preferred is one with least CPU load, then least number, then lower id
        Worker *best = NULL, *runner_up = NULL;
        for(Worker *w = s->workers; w; w = w->next){
            // old worker stays qualified only if its the only one that fits
            if(!qualifies(s, w, j) || (alternative && w->id == j->migrated_from))
                continue;
            if(!best)
                best = w;
            else{
                const char *reason;
                if (preferred(s, w, best, j, &reason)) {
                    runner_up = best;
                    best = w;
                } else if (!runner_up || preferred(s, w, runner_up, j, &reason)) {
                    runner_up = w;
                }
            }
        }
        // if did not find a fitting job, in Fifo stop here, in priority handle the later ones
        if(!best){
            // j->effective priority = Scheduler uses to sort the jobs (for fifo contant 1, for priority its intial after aging)
            // j->spec.priority = same as above for priority, for fifo its jobs original priority
            int sort_key = j->effective_priority; // Save the value scheduler used to sort this job (In PRIORITY, its priority, in FIFO its 1)
            j->effective_priority = s->priority?sort_key : j->spec.priority; // temporarily change the priority to this (for priority its same, for fifo its spec one)
            // helper, looks for job for preemption, if it finds a victim, it sets hold_for to this urgent jobs id and requests that their workers stop them
            // Resources become free when workers report that the victims have stopped
            try_preemption(s, j); 
            j->effective_priority = sort_key; // restore the old priority
            if(!s->priority)
                break;
            continue;
        }

        // atleast one other worker qualified
        if(runner_up){
            const char *reason;
            // Compare the two again to add reason to the log
            preferred(s, best, runner_up, j, &reason);
            log_line("SCHEDULER","Job %d -> Worker %d (chosen over %d: %s; CPU %.1f%% vs %.1f%%)",j->id,best->id,runner_up->id,reason,best->cpu,runner_up->cpu);
        }else{
            log_line("SCHEDULER", "Job %d -> Worker %d (only qualifying worker)", j->id, best->id);
        }

        // prepare and send the assignment
        j->worker = best;
        j->migrated_from = 0; // clear the source ID once the placement succedd so it doesnt affect the later retries
        j->generation++;
        j->pid = 0;
        j->stopping = STOP_NONE;
        j->ram = j->faults = j->cpu_ms = 0;
        
        char reason[128];
        snprintf(reason,sizeof(reason),"Worker %d, attempt %d; checkpoint #%u",best->id,j->attempts,j->checkpoint_number);

        // Change jobs state
        job_transition(s, j, RUNNING, reason);
        // send it
        send_assignment(s, j, false);
    }
    free(ordered);
}

// construct M_ASSIGN frame with job specs and binary, then dispatch to assigned worker
void send_assignment(Scheduler *s, Job *j, bool force_binary) {
    // silence unused scheduler pointer warning
    (void)s;

    // get the worker's TCP connection pointer
    Connection *connection = &j->worker->peer->connection;

    // buffer to serialize the assignment network message
    Buffer b = {0};

    // send the latest saved checkpoint BEFORE M_ASSIGN so it doesnt start from step 0 but rather the checkpoint
    if (j->checkpoint_number) {
        put_u32(&b, j->id);
        put_u32(&b, j->generation);
        put_blob(&b, j->checkpoint.data, j->checkpoint.len);
        connection_send(connection, M_RESTORE, &b);
        buffer_free(&b);
    }

    // get pointer to cached executable artifact (or NULL if system command)
    Artifact *a = j->spec.artifact;

    // decide whether to transfer binary blob:
    // true if artifact exists AND either force_binary is set or worker lacks this hash in cache
    bool transfer = a && (force_binary || !worker_has(j->worker, a->hash));

    // pack job identity and scheduling parameters into message frame
    put_u32(&b, j->id);
    put_u32(&b, j->generation);
    put_u32(&b, j->spec.cores);
    put_u32(&b, j->spec.ram);
    put_u32(&b, j->spec.seconds);
    put_u32(&b, j->spec.gpu);

    // pack command string
    put_text(&b, j->spec.command);

    // pack artifact sha256 hex hash (or empty string if no artifact)
    put_text(&b, a ? a->hash : "");

    // pack boolean flag indicating whether binary blob is attached
    put_u32(&b, transfer);

    // pack executable binary data blob if transfer is true, otherwise empty blob
    put_blob(&b, transfer ? a->bytes.data : NULL, transfer ? a->bytes.len : 0);

    // transmit M_ASSIGN message frame over worker connection
    connection_send(connection, M_ASSIGN, &b);

    // release temporary serialization buffer memory
    buffer_free(&b);

    // log assignment dispatch with detailed diagnostic info matching specification
    if (transfer)
        log_line("SCHEDULER",
                 "Job %d: sent %s (%zu bytes, sha256 %s) -> Worker %d",
                 j->id,
                 j->spec.command,
                 a->bytes.len,
                 a->hash,
                 j->worker->id);
    else if (a)
        log_line("SCHEDULER",
                 "Job %d: %s already cached (sha256 %s) on Worker %d, not sending",
                 j->id,
                 j->spec.command,
                 a->hash,
                 j->worker->id);
    else
        log_line("SCHEDULER",
                 "Job %d: run by path %s on Worker %d",
                 j->id,
                 j->spec.command,
                 j->worker->id);
}
