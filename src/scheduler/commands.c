#include "scheduler/scheduler.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

// Takes the job specification being built and one Job id to add
static void add_dependency(JobSpec *spec, int id){
    // Walk the ids already in the dependencies array
    for(size_t i = 0; i < spec->dependency_count; i++)
        // Check if this id is already stored
        if(spec->dependencies[i] == id)
            return;
    // Resize the array to hold one extra
    int *ids = realloc(spec->dependencies, (spec->dependency_count + 1) * sizeof(int));
    // Check realloc failure
    if(!ids){
        perror("realloc");
        exit(1);
    }
    // Save the resized array back and add the dependency
    spec->dependencies = ids;
    spec->dependencies[spec->dependency_count++] = id;
}

// if user types -depends-on 2,g5 ,
//  this finds the job2 and adds it
// then finds every job in group 5
// store those job ids once each
// Takes the clients peer, the job spec to fill and the list text
// true on succes, false on error
static bool parse_dependencies(Peer *p, JobSpec *spec, char *list){
    // Reject an empty list, a trailing comma or two commas in a row
    if(!*list || *list == ',' || list[strlen(list) - 1] == ',' || strstr(list, ",,")){
        reply(p, "ERROR: Invalid dependency list.");
        return false;
    }
    // set up the pointer for strtok_r() to remember where it left off
    char *save = NULL;
    // Split the list at commas
    for(char *token = strtok_r(list, ",", &save); token != NULL; token = strtok_r(NULL, ",", &save)){
        bool group = token[0] == 'g'; // check if token starts with g
        int id; // hold the number parsed from token
        // Parse a positive  integer, skip the first letter in case starts with g
        if(!positive_int(token + (group?1:0), &id)){
            reply(p, "ERROR: Invalid dependency '%s'.", token);
            return false;
        }
        // handles a single job ID
        if(!group){
            // look up the job id
            if(!find_job(p->scheduler, id)){
                reply(p, "ERROR: Unknown dependency Job %d.", id);
                return false;
            }
            // Save it to dependeccy list
            add_dependency(spec, id);
        }else{ // Start the group branch
            bool found = false; // track whether any job belongs to the group
            for(Job *j = p->scheduler->jobs; j != NULL; j = j->next){
                if(j->spec.group == id){
                    add_dependency(spec, j->id);
                    found = true;
                }
            }
            // in case no job matched the group
            if(!found){
                reply(p, "ERROR: Unknown dependency group g%d.", id);
                return false;
            }
        }
    }
    return true;
}

// parse submit command arguments, check resources and enforce queue limits
static void submit(Peer *p, int count, char **words) {
    // get the scheduler pointer from the client peer connection
    Scheduler *s = p->scheduler;

    // zero initialize job spec so optional fields like gpu and group default to 0
    // this also sets pointer fields (dependencies and artifact) to NULL
    JobSpec spec = {0};
    int every = 0; // every is the period of the cron
    char *dependencies = NULL;

    // bitmask to track which flags have been seen so far:
    // bit 1 (1):   -cores        (required)
    // bit 2 (2):   -ram          (required)
    // bit 3 (4):   -time         (required)
    // bit 4 (8):   -prio         (required)
    // bit 5 (16):  -gpu          (optional)
    // bit 6 (32):  -group        (optional)
    // bit 7 (64):  -every        (optional, cron interval in seconds)
    // bit 8 (128): -preemptible  (optional, flag without value)
    // bit 9 (256): -depends-on   (optional, comma-separated job/group list)
    unsigned seen = 0;

    // validate the executable path argument:
    // 1. count < 2: user only ran "submit" with no executable given
    // 2. !*words[1]: user provided an empty string ""
    // 3. strlen(words[1]) >= sizeof(spec.command): path exceeds 1023 bytes
    // (spec.command is 1024 bytes, so max 1023 characters plus null byte)
    if (count < 2 || !*words[1] || strlen(words[1]) >= sizeof(spec.command)) {
        // notify the client that an executable path is required and fits 1023 bytes
        reply(p, "ERROR: submit requires an executable path (at most 1023 bytes).");
        return;
    }

    // copy the executable path safely into spec.command buffer
    snprintf(spec.command, sizeof(spec.command), "%s", words[1]);

    // loop through all subsequent flag arguments starting at index 2
    for (int i = 2; i < count; i++) {
        // bit value for this particular flag in the bitmask
        unsigned bit = 0;
        // pointer to the integer field inside spec to be populated
        int *value = NULL;
        // flag for whether 0 is accepted as a valid number (only for -gpu)
        bool zero_allowed = false;

        // check which submit flag matches the current token
        if (!strcmp(words[i], "-cores")) {
            bit = 1;
            value = &spec.cores;
        } else if (!strcmp(words[i], "-ram")) {
            bit = 2;
            value = &spec.ram;
        } else if (!strcmp(words[i], "-time")) {
            bit = 4;
            value = &spec.seconds;
        } else if (!strcmp(words[i], "-prio")) {
            bit = 8;
            value = &spec.priority;
        } else if (!strcmp(words[i], "-gpu")) {
            bit = 16;
            value = &spec.gpu;
            // gpu is optional and allowed to be 0
            zero_allowed = true;
        } else if (!strcmp(words[i], "-group")) {
            // groups different jobs so another job instead of depending on 10,11,12 can depend on grp 3 instead (cleaner)
            bit = 32;
            value = &spec.group;
        } else if (!strcmp(words[i], "-every")) {
            bit = 64;
            value = &every;
        } else if (!strcmp(words[i], "-preemptible")) {
            bit = 128;
            spec.preemptible = true;
        } else if (!strcmp(words[i], "-depends-on")) {
            bit = 256;
        } else {
            // reject any unrecognized flag
            reply(p, "ERROR: Unknown submit flag '%s'.", words[i]);
            goto done;
        }

        // check if this flag was already specified
        if (seen & bit) {
            reply(p, "ERROR: Duplicate flag '%s'.", words[i]);
            goto done;
        }

        // record that this flag has been seen
        seen |= bit;

        // -preemptible takes no value, so move directly to the next flag
        if (bit == 128)
            continue;

        // advance to the next token to read the flag value
        // if ++i == count, the flag was given at the end of the line with no value
        if (++i == count) {
            // report that the flag is missing its value
            reply(p, "ERROR: Missing flag value.");
            goto done;
        }

        // -depends-on takes a string list (parsed after the loop) instead of a single integer
        if (bit == 256) {
            dependencies = words[i];
            continue;
        }

        // parse string to number:
        // if zero_allowed is true, use nonnegative_int (>= 0)
        // otherwise use positive_int (>= 1)
        bool valid =
            zero_allowed ? nonnegative_int(words[i], value) : positive_int(words[i], value);
        // check if parsing failed (non-digits, negative numbers, overflow)
        if (!valid) {
            // report invalid numeric value to client
            reply(p, "ERROR: Invalid numeric flag value '%s'.", words[i]);
            goto done;
        }
    }

    // verify that all 4 required flags were provided:
    // required flags are: -cores (1) + -ram (2) + -time (4) + -prio (8) = 15 (binary 01111)
    // (seen & 15) != 15 checks if any required bit is missing
    // also verify priority is at most 3 (positive_int already checked >= 1, so allowed is 1, 2, 3)
    if ((seen & 15) != 15 || spec.priority > 3) {
        // report missing required flags or bad priority range
        reply(p, "ERROR: Required: -cores N -ram MB -time SEC -prio 1|2|3 (positive integers).");
        goto done;
    }

    // cron templates cannot have job dependencies
    if (every && dependencies) {
        reply(p, "ERROR: -every cannot be combined with -depends-on.");
        goto done;
    }

    // resolve dependency job IDs and group snapshots at submit time
    if (dependencies && !parse_dependencies(p, &spec, dependencies))
        goto done;

    // enforce scheduler queue admission limit for ordinary jobs (cron templates take no queue slot):
    // queued_count(s) counts all jobs currently in QUEUED or WAITING states
    // QUEUE_CAPACITY is 1024; at capacity, we reject immediately without creating a job
    if (!every && queued_count(s) >= QUEUE_CAPACITY) {
        // immediately reject submission and tell user to try again later
        reply(p, "QUEUE_FULL: Job queue is full (capacity 1024). Try again later.");
        goto done;
    }

    // a path (anything with a '/') must name a real executable file now, at submit time.
    // otherwise it would fall back to running by PATH and fail later on the worker, inside the
    // job's own folder, with a confusing message. bare names like "ls" are left to the worker's PATH.
    if (strchr(spec.command, '/')) {
        struct stat st;
        // the file does not exist (or a folder on the way is missing)
        if (stat(spec.command, &st)) {
            reply(p, "ERROR: Executable not found: %s", spec.command);
            goto done;
        }
        // a folder, device or other non-regular file cannot be run as a job
        if (!S_ISREG(st.st_mode)) {
            reply(p, "ERROR: Not a regular file: %s", spec.command);
            goto done;
        }
        // the file exists but has no execute permission
        if (access(spec.command, X_OK)) {
            reply(p, "ERROR: File is not executable: %s (try chmod +x)", spec.command);
            goto done;
        }
    }

    // read and cache executable binary if it is a file path, or NULL if system command
    // this ensures future edits to the binary file on disk do not alter this submitted job
    spec.artifact = load_artifact(s, spec.command);

    if (every) {
        // register a recurring cron template without creating a job immediately
        Cron *c = xcalloc(1, sizeof(*c));
        c->id = s->next_cron++;
        c->spec = spec;
        c->interval = every;
        c->due = monotime();
        snprintf(c->user, sizeof(c->user), "%s", p->user);
        c->next = s->crons;
        s->crons = c;
        reply(p, "Cron template registered. Template ID: %d; interval %ds.", c->id, every);
        log_line("SCHEDULER", "Cron %d registered by %s (every %ds)", c->id, p->user, every);
    } else {
        // allocate a new Job struct, assign next sequential ID, and set initial state (QUEUED or WAITING)
        // also logs: "Job <id> SUBMITTED by <user> -> <state>"
        Job *j = create_job(s, &spec, p->user);

        // if the job is WAITING on dependencies, list those job IDs in the submit reply
        char note[256] = "";
        if (j->state == WAITING) {
            size_t len = (size_t)snprintf(note, sizeof(note), " (WAITING on Job");
            for (size_t i = 0; i < j->spec.dependency_count && len < sizeof(note) - 16; i++)
                len += (size_t)snprintf(note + len,
                                        sizeof(note) - len,
                                        "%s %d",
                                        i ? "," : "",
                                        j->spec.dependencies[i]);
            snprintf(note + len, sizeof(note) - len, ")");
        }
        // prints waiting on job 10, 11, 12 

        // send success reply to client with optional WAITING note and assigned job ID
        reply(p, "Job submitted%s. Job ID assigned: %d", note, j->id);
        // immediately promote or cancel if dependencies are already satisfied or failed
        resolve_dependencies(s);
    }

done:
    // clean up dependencies heap memory if anything was allocated
    // (create_job deep-copies dependencies; cron templates always have dependencies == NULL)
    free(spec.dependencies);
}

// format one piece of text and tack it onto a growing Buffer so a whole table goes out as one message
static void appendf(Buffer *b, const char *format, ...) __attribute__((format(printf, 2, 3)));
static void appendf(Buffer *b, const char *format, ...) {
    char text[2048];
    // grab all the printf-style extra arguments after format
    va_list args;
    va_start(args, format);
    int n = vsnprintf(text, sizeof(text), format, args);
    va_end(args);
    // only append the bytes actually written (capped to buffer size if truncated)
    if (n > 0)
        buffer_append(b, text, (size_t)n < sizeof(text) ? (size_t)n : sizeof(text) - 1);
}

// finish the built-up text with '\0', send it as a single M_RESPONSE frame, and free the buffer
static void send_reply(Peer *p, Buffer *b) {
    // append NUL terminator so connection_text can read b->data as a normal C string
    buffer_append(b, "", 1);
    connection_text(&p->connection, M_RESPONSE, (char *)b->data);
    buffer_free(b);
}

// build and send the aligned cluster node table as one single response
static void nodes(Peer *p) {
    Buffer b = {0};
    // table header with padded column widths matching the spec
    appendf(&b,
            "--- Cluster Status ---\n%-6s %-10s %-20s %-20s %-18s %-5s %s\n",
            "ID",
            "Status",
            "Cores (Free/Total)",
            "RAM MB (Free/Total)",
            "GPU (Free/Total)",
            "Jobs",
            "CPU");
    // count how many workers exist so we can sort them oldest-first (ID order: 1001, 1002, ...)
    size_t count = 0;
    for (Worker *w = p->scheduler->workers; w; w = w->next)
        count++;
    // workers are prepended newest-first on registration, so fill the array backwards to flip the order
    Worker **list = xcalloc(count ? count : 1, sizeof(*list));
    size_t n = count;
    for (Worker *w = p->scheduler->workers; w; w = w->next)
        list[--n] = w;
    for (size_t i = 0; i < count; i++) {
        Worker *w = list[i];
        // hide workers that finished draining and already disconnected
        if (w->departed)
            continue;
        int cores, ram, gpu, jobs;
        // derive used resources from currently RUNNING jobs so free counts never drift
        worker_usage(p->scheduler, w, &cores, &ram, &gpu, &jobs);
        // pre-format "free / total" strings so %-20s / %-18s pads the whole column cleanly
        char c[32], r[32], g[32];
        snprintf(c, sizeof(c), "%d / %d", w->cores - cores, w->cores);
        snprintf(r, sizeof(r), "%d / %d", w->ram - ram, w->ram);
        snprintf(g, sizeof(g), "%d / %d", w->gpu - gpu, w->gpu);
        appendf(&b,
                "%-6d %-10s %-20s %-20s %-18s %-5d %.0f%%\n",
                w->id,
                worker_state_name(w->state),
                c,
                r,
                g,
                jobs,
                w->cpu);
    }
    free(list);
    // closing footer line, then ship the whole table in one M_RESPONSE
    appendf(&b, "----------------------");
    send_reply(p, &b);
}

// build and send all status, telemetry, checkpoint, and dependency details for one job as a single response
static void status(Peer *p, Job *j) {
    // format which worker runs/ran this job (or "None" if still waiting in queue)
    char assigned[64];
    if (j->worker)
        snprintf(assigned, sizeof(assigned), "Worker %d", j->worker->id);
    else
        snprintf(assigned, sizeof(assigned), "None");
    Buffer b = {0};
    // basic job header: ID, current state, owner username, and command
    appendf(&b, "Job %d [%s]\n  User: %s\n  Command: %s\n", j->id, job_state_name(j->state),
            j->user, j->spec.command);
    // requested resources, timeout, priority, and fault retry count out of MAX_ATTEMPTS
    appendf(&b,
            "  Resources: %d cores, %dMB RAM, %d GPU; time %ds; priority %d\n  Attempt: %d/%d\n",
            j->spec.cores,
            j->spec.ram,
            j->spec.gpu,
            j->spec.seconds,
            j->spec.priority,
            j->attempts,
            MAX_ATTEMPTS);
    // only show live Current RAM while the job is actively running (finished jobs just show Peak RAM)
    if (j->state == RUNNING)
        appendf(&b, "  - Current RAM: %.1fMB / %dMB Limit\n", j->ram / 1048576.0, j->spec.ram);
    // memory & CPU telemetry reported by worker heartbeats (bytes -> MB, ms -> seconds)
    appendf(&b,
            "  - Peak RAM: %.1fMB\n  - Page Faults: %llu\n  - CPU Time: %.1fs\n",
            j->peak_ram / 1048576.0,
            (unsigned long long)j->faults,
            j->cpu_ms / 1000.0);
    // scheduling flags (group tag, preemptible) and failure/cancel diagnosis
    appendf(&b,
            "  Group: %d; Preemptible: %s\n  Diagnosis: %s\n",
            j->spec.group,
            j->spec.preemptible ? "yes" : "no",
            *j->diagnosis ? j->diagnosis : "None");
    // show latest saved checkpoint number, size, and how many seconds old it is
    if (j->checkpoint_number)
        appendf(&b,
                "  Checkpoint: #%u, %zu bytes, age %.1fs\n",
                j->checkpoint_number,
                j->checkpoint.len,
                monotime() - j->checkpoint_at);
    else
        appendf(&b, "  Checkpoint: None\n");
    // if this job depends on others, list each dependency ID alongside its current state
    if (j->spec.dependency_count) {
        appendf(&b, "  Depends on:");
        for (size_t i = 0; i < j->spec.dependency_count; i++) {
            Job *d = find_job(p->scheduler, j->spec.dependencies[i]);
            appendf(&b, " %d(%s)", j->spec.dependencies[i], d ? job_state_name(d->state) : "?");
        }
        appendf(&b, "\n");
    }
    // closing line showing worker assignment, then send everything together in one M_RESPONSE
    appendf(&b, "[Job %d] Assigned to: %s", j->id, assigned);
    send_reply(p, &b);
}

// stream buffered job output and optionally follow live log updates
static void logs(Peer *p, Job *j, bool follow) {
    // send header showing job id and number of retained output bytes
    reply(p, "--- Job %d output (last %zu bytes) ---", j->id, j->output.len);

    // construct binary message buffer for log frame
    Buffer b = {0};

    // pack 32-bit job ID
    put_u32(&b, j->id);

    // pack raw binary output bytes retained in circular buffer (up to 64KB)
    // binary blob preserves NUL bytes and non-UTF8 binary data safely
    put_blob(&b, j->output.data, j->output.len);

    // send M_LOG message frame to client connection
    connection_send(&p->connection, M_LOG, &b);

    // clean up temporary message buffer
    buffer_free(&b);

    // handle live following if -f flag was requested
    if (follow) {
        // mark this client peer as following this job's ID
        p->following = j->id;

        // log following action to scheduler log file
        log_line("SCHEDULER", "Client '%s' following Job %d logs", p->user, j->id);

        // check if job has already reached a finished/terminal state
        if (job_terminal(j)) {
            // format follow completion footer message
            char footer[128];
            snprintf(footer,
                     sizeof(footer),
                     "-- Job %d finished (%s) --",
                     j->id,
                     job_state_name(j->state));

            // send follow termination frame to client so it stops waiting
            connection_text(&p->connection, M_FOLLOW_END, footer);

            // reset following state back to 0
            p->following = 0;
        }
    }
}

// dispatch client command lines to appropriate handlers
void handle_command(Peer *p, const char *command) {
    // copy the command line since split_command modifies the string in place
    char line[16384];
    snprintf(line, sizeof(line), "%s", command);
    char *words[128];
    int count = split_command(line, words, 128);

    // reject empty command or syntax error with quotes
    if (count <= 0) {
        reply(p, "ERROR: Empty command, unmatched quote, or too many arguments.");
        return;
    }

    // log client command with username
    log_line("SCHEDULER", "Client '%s' command: %s", p->user, command);

    // submit a new job
    if (!strcmp(words[0], "submit")) {
        submit(p, count, words);
        return;
    }

    // list cluster nodes
    if (!strcmp(words[0], "nodes") && count == 1) {
        nodes(p);
        return;
    }

    // show(print) all saved cron templates (how often they run, run count, owner, command, active or cancelled)
    if (!strcmp(words[0], "crons") && count == 1) {
        // send table header first, then one reply line per saved cron template
        reply(p, "--- Cron templates: ID Interval Runs User Command State ---");
        for (Cron *c = p->scheduler->crons; c; c = c->next)
            reply(p,
                  "%d %ds %d %s %s %s",
                  c->id,
                  c->interval,
                  c->runs,
                  c->user,
                  c->spec.command,
                  c->cancelled ? "CANCELLED" : "ACTIVE");
        return;
    }

    // parse the positive number after the command (used as a cron ID or a job ID)
    int id;
    if (count < 2 || !positive_int(words[1], &id)) {
        reply(p,
              "ERROR: Expected nodes, submit, status ID, logs ID [-f], cancel ID, migrate ID, "
              "crons, or cancel-cron ID.");
        return;
    }

    // stop a cron template from spawning future jobs (must check before find_job since cron IDs are separate from job IDs)
    if (!strcmp(words[0], "cancel-cron") && count == 2) {
        // search all saved cron templates for the matching template ID
        for (Cron *c = p->scheduler->crons; c; c = c->next) {
            if (c->id != id)
                continue;
            // tell the user if this cron template was already cancelled earlier
            if (c->cancelled)
                reply(p, "ERROR: Cron %d is already cancelled.", id);
            else {
                // mark cancelled so scheduler_timers stops spawning new copies, while already-running jobs finish normally
                c->cancelled = true;
                //  cancelled cron simply stays in the list as a permanent CANCELLED history entry
                reply(p, "Cron %d cancelled. Existing jobs continue.", id);
            }
            return;
        }
        // no cron template had that ID
        reply(p, "ERROR: Unknown cron template %d.", id);
        return;
    }

    // look up job in scheduler
    Job *j = find_job(p->scheduler, id);
    if (!j) {
        reply(p, "ERROR: Unknown Job %d.", id);
        return;
    }

    // job status command
    if (!strcmp(words[0], "status") && count == 2)
        status(p, j);
    // job logs command with optional -f follow flag
    else if (!strcmp(words[0], "logs") && (count == 2 || (count == 3 && !strcmp(words[2], "-f"))))
        logs(p, j, count == 3);
    // cancel a job, whether it is still waiting or already running
    else if (!strcmp(words[0], "cancel") && count == 2) {
        // dont cancel a job that has already ended or has a cancel request pending
        if (job_terminal(j) || j->stopping == STOP_CANCEL) {
            reply(p, "ERROR: Job %d is already finished or being cancelled.", id);
            return;
        }
        // remember who asked so the owner can see why the job was cancelled
        char reason[128];
        snprintf(reason, sizeof(reason), "Cancellation requested by %s", p->user);
        snprintf(j->diagnosis, sizeof(j->diagnosis), "%s", reason);
        if (j->state == RUNNING)
            // ask the worker to stop it, the job ends once the worker reports back
            stop_job(j, STOP_CANCEL);
        else {
            // nothing is running yet, so cancel it now and check jobs waiting on it
            job_transition(p->scheduler, j, CANCELLED, reason);
            resolve_dependencies(p->scheduler);
        }
        reply(p, "Cancellation requested for Job %d by %s.", id, p->user);
    } else if (!strcmp(words[0], "migrate") && count == 2) {
        // only running jobs that are not already stopping can be migrated to another worker
        if (j->state != RUNNING || j->stopping != STOP_NONE) {
            reply(p, "ERROR: Job %d is not RUNNING or is already stopping.", id);
            return;
        }
        // ask the worker to stop gracefully (SIGTERM first) so the job can save a final checkpoint before moving:
        // - a random program (like sleep or ls) ignores OSN_CHECKPOINT_DIR and SIGTERM, exits immediately, and restarts from scratch on the new worker
        // - a checkpoint-aware program (like examples/job.c) checks getenv("OSN_CHECKPOINT_DIR"), catches SIGTERM to save one last checkpoint, and resumes from it
        stop_job(j, STOP_MIGRATE);
        reply(p,
              "Migrating Job %d off Worker %d. It will resume from checkpoint #%u (or its final "
              "checkpoint).",
              id,
              j->worker->id,
              j->checkpoint_number);
    }
    // unrecognized command or invalid argument count
    else
        reply(p, "ERROR: Unknown command or invalid arguments.");
}
