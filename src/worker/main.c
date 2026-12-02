#include "worker/worker.h"
#include <pwd.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t drain_requested, exit_requested;

static void on_signal(int number)
{
    if (number == SIGINT)
    {
        if (drain_requested)
        exit_requested = 1; // second Ctrl+C: stop waiting and exit now *
        drain_requested = 1;    //first Ctrl+C: drain 
    }
    else
    exit_requested = 1;     //SIGTERM = exit now 
}

static bool parse_options(WorkerRuntime *w, int argc, char **argv)
{
    int i = 1;
    unsigned seen = 0;
    if (i<argc && argv[i][0] != '-')
    {
        if (i+1 >= argc || strlen(argv[i]) >= sizeof(w->fallback_ip) || !positive_int(argv[i+1], &w->fallback_port) || w->fallback_port > 65535)
        return false;
        snprintf(w->fallback_ip, sizeof(w->fallback_ip), "%s", argv[i]);
        i += 2;
    }
    for (; i < argc; i += 2)
    {
        int *value;
        unsigned bit;
        if (!strcmp(argv[i], "-cores"))
        { 
            value = &w->cores;          
            bit = 1; 
        }
        else if(!strcmp(argv[i], "-ram"))
        { 
            value = &w->ram;            
            bit = 2; 
        }
        else if(!strcmp(argv[i], "-gpu"))            
        { 
            value = &w->gpu;            
            bit = 4; 
        }
        else if(!strcmp(argv[i], "-discovery-port")) 
        { 
            value = &w->discovery_port; 
            bit = 8; 
        }
        else
        return false;

        if ((seen & bit) || i+1 >= argc||!(bit == 4 ? nonnegative_int(argv[i+1], value) : positive_int(argv[i+1], value)))
        return false;

        seen |= bit;
    }
    return (seen & 3) == 3 && w->discovery_port <= 65535;
}

void worker_message(void *context, uint32_t type, Buffer *message) {
    // context is this worker's data, use it to update the worker and its jobs
    WorkerRuntime *w = context;
    // if we havent registered yet, first we need the scheduler to accept us
    if (!w->registered) {
        // anything other than a welcome at this point is an invalid message
        if (type != M_WELCOME) {
            message->bad = true;
            return;
        }
        // scheduler gives us our worker id in the welcome message
        w->id = (int)get_u32(message);
        // check that the whole message was read properly and the id is valid
        if (!buffer_done(message) || w->id <= 0) {
            message->bad = true;
            return;
        }
        // now we are registered, put our id in the tag used for worker logs
        w->registered = true;
        snprintf(w->tag, sizeof(w->tag), "WORKER %d", w->id);
        // print our id and capacity so we know registration went through
        log_line(w->tag,
                 "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
                 w->id,
                 w->cores,
                 w->ram,
                 w->gpu);
        log_line(w->tag, "Heartbeat active. Waiting for jobs...");
        return;
    }
    // scheduler is sending us a saved checkpoint right before M_ASSIGN so the job can resume where it left off
    if (type == M_RESTORE) {
        int id = (int)get_u32(message), generation = (int)get_u32(message);
        size_t size;
        const unsigned char *data = get_blob(message, &size);
        if (!buffer_done(message) || size > MAX_CHECKPOINT || id <= 0 || generation <= 0) {
            message->bad = true;
            return;
        }
        // hold the checkpoint bytes on the Run record for (id, generation) until M_ASSIGN starts it
        Run *run = run_find(w, id, generation, true);
        if (!run->finished && !run->pid) {
            run->restore.len = 0;
            buffer_append(&run->restore, data, size);
            run->restore_present = true;
        }
        return;
    }
    // scheduler is assigning a job to this worker
    if (type == M_ASSIGN) {
        // generation identifies this particular execution of the job, it changes on every dispatch
        int id = (int)get_u32(message), generation = (int)get_u32(message);
        // read how many resources the job needs and how long it is allowed to run
        int cores = (int)get_u32(message), ram = (int)get_u32(message),
            seconds = (int)get_u32(message), gpu = (int)get_u32(message);
        char command[1024], hash[65];
        // command is what to run, hash identifies the executable by its contents
        get_text(message, command, sizeof(command));
        get_text(message, hash, sizeof(hash));
        // transfer means the scheduler included the executable bytes in this message
        bool transfer = get_u32(message) != 0;
        size_t size;
        const unsigned char *bytes = get_blob(message, &size);
        // reject broken messages or invalid job details before changing anything
        // hash is either empty for a command run by path or 64 characters for a cached executable
        if (!buffer_done(message) || id <= 0 || generation <= 0 || cores <= 0 || ram <= 0 ||
            seconds <= 0 || gpu < 0 || !*command || (*hash && strlen(hash) != 64)) {
            message->bad = true;
            return;
        }
        // find the record for this execution, or create one if this is its first assignment
        Run *run = run_find(w, id, generation, true);
        // dont start the same execution twice if the scheduler sends the assignment again
        if (run->finished || run->pid || run->reaped)
            return;
        // save the job details so the runner knows what to execute and its limits
        run->assigned = true;
        run->cores = cores;
        run->ram_limit = ram;
        run->seconds = seconds;
        run->gpu = gpu;
        snprintf(run->command, sizeof(run->command), "%s", command);
        snprintf(run->hash, sizeof(run->hash), "%s", hash);
        // a nonempty hash means this job uses an executable from the cache
        if (*hash) {
            // if bytes came with the message, store them; otherwise look for a cached copy
            CacheEntry *program =
                transfer ? cache_store(w, command, hash, bytes, size) : cache_find(w, hash);
            // if storing failed, dont run it; save the error for the final job report
            if (transfer && !program) {
                snprintf(run->error,
                         sizeof(run->error),
                         "Could not store executable (hash mismatch or cache I/O error)");
                // no child was started, but mark this run ready for failure reporting
                run->reaped = true;
                // 126 is the failure code, shifted to match how wait reports a child's exit
                run->exit_status = 126 << 8;
                return;
            }
            // if the scheduler thought we had it cached, make sure the file is actually on disk and readable
            if (!program || access(program->path, R_OK)) 
            {
                // drop the stale entry so it no longer counts toward the cache size, if externally someone deleted it 
                if (program)
                cache_forget(w, program);

                // tell the scheduler it is missing so it resends the full binary without counting a failure
                Buffer b = {0};
                put_u32(&b, id);
                put_u32(&b, generation);
                put_text(&b, hash);
                connection_send(&w->connection, M_CACHE_MISS, &b);
                buffer_free(&b);
                log_line(w->tag, "Job %d: cached executable missing; requesting full transfer", id);
                return;
            }
            // remember which cached executable belongs to this run
            run->program = program;
        }
        // hand the prepared job to the runner, which sets up its directory and starts the process
        run_start(w, run);
        return;
    }
    // scheduler is asking us to stop a running job (cancel, preempt for urgent work, or migrate)
    if (type == M_CANCEL || type == M_PREEMPT || type == M_MIGRATE) {
        int id = (int)get_u32(message), generation = (int)get_u32(message);
        // ignore broken requests instead of stopping anything with incomplete details
        if (!buffer_done(message))
            return;
        // only look for an existing execution, dont create one for a stop request
        Run *run = run_find(w, id, generation, false);
        // pass the exact stop reason so run_stop picks the right signal (SIGKILL vs SIGTERM grace period)
        if (run)
            run_stop(w,
                     run,
                     type == M_CANCEL    ? STOP_CANCEL
                     : type == M_PREEMPT ? STOP_PREEMPT
                                         : STOP_MIGRATE);
        return;
    }
    // this receiver doesnt handle any other message type yet, so reject it
    message->bad = true;
}

// read local commands so typing drain asks the worker to finish its jobs and leave
static void stdin_commands(bool *enabled) {
    static char line[256];
    static size_t used;
    char input[256];
    ssize_t n = read(STDIN_FILENO, input, sizeof(input));
    if (n <= 0) {
        if (!n || errno != EINTR)
            *enabled = false;
        return;
    }
    for (ssize_t i = 0; i < n; i++) {
        if (input[i] == '\n') {
            line[used] = 0;
            if (!strcmp(line, "drain") || !strcmp(line, "drain\r"))
                drain_requested = 1;
            else if (used)
                log_line("WORKER", "Local command must be: drain");
            used = 0;
        } else if (used + 1 < sizeof(line))
            line[used++] = input[i];
    }
}

int main(int argc, char **argv)
{
    WorkerRuntime w = {.connection.fd = -1, .discovery_port = DEFAULT_DISCOVERY_PORT};
    snprintf(w.tag, sizeof(w.tag), "WORKER");
    if (!parse_options(&w, argc, argv))
    {
        fprintf(stderr, "Usage: ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> " "[-gpu <num>] [-discovery-port <port>]\n");
        return 1;
    }
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    long real_cores = physical_cores();
    uint64_t real_ram = physical_memory()/1048576;
    if (w.cores>real_cores)
    {
        log_line(w.tag, "WARNING: Clamping cores from %d to %ld (physical capacity).", w.cores, real_cores);
        w.cores = (int)real_cores;
    }
    if (real_ram && (uint64_t)w.ram > real_ram)
    {
        log_line(w.tag, "WARNING: Clamping RAM from %dMB to %lluMB (physical capacity).", w.ram, (unsigned long long)real_ram);
        w.ram = (int)real_ram;
    }

    w.root = geteuid()==0;
    if (w.root)
    {
        struct passwd *nobody = getpwnam("nobody");
        if (!nobody || nobody->pw_uid == 0)
        {
            log_line(w.tag, "ERROR: No unprivileged nobody account; refusing to run jobs as root.");
            return 1;
        }
        w.job_uid = nobody->pw_uid;
        w.job_gid = nobody->pw_gid;
    }
    else
    log_line(w.tag, "WARNING: Worker is not root; jobs run without privilege-dropping or chown. " "Use sudo for isolation.");

    // clean up job folders that a killed worker left in /tmp
    runs_cleanup_stale(&w);

    // keep the cache across connections so we can tell each scheduler what we have
    if (!cache_init(&w)) {
        cache_free(&w);
        return 1;
    }
    bool stdin_enabled = true, first_connection = true;
    int result = 0;
    // each pass connects to a scheduler and registers this worker again
    while (!exit_requested) {
        // forget the old registration, the scheduler will give us a new id
        strcpy(w.tag, "WORKER");
        w.registered = false;
        w.id = 0;
        // try discovery first, then the fallback address if discovery fails
        int fd = find_scheduler(w.tag, w.discovery_port, w.fallback_ip, w.fallback_port);
        if (fd < 0) {
            // if we cannot connect at startup, exit with an error
            if (first_connection) {
                result = 1;
                break;
            }
            // after a disconnect, keep retrying unless we were asked to leave
            if (drain_requested)
                break;
            poll(NULL, 0, 1000);
            continue;
        }
        first_connection = false;
        connection_init(&w.connection, fd);
        // send our capacity and cached hashes as the first message
        Buffer registration = {0};
        put_u32(&registration, (uint32_t)w.cores);
        put_u32(&registration, (uint32_t)w.ram);
        put_u32(&registration, (uint32_t)w.gpu);
        cache_inventory(&w, &registration);
        connection_send(&w.connection, M_REGISTER, &registration);
        buffer_free(&registration);
        // give the scheduler ten seconds to accept our registration
        double heartbeat_at = 0, handshake_at = monotime();
        bool drain_sent = false;
        // handle messages and running jobs until this connection ends
        while (!w.connection.failed && !exit_requested) {
            // ctrl+c or the drain command means finish existing jobs and leave
            if (drain_requested && !w.draining) {
                w.draining = true;
                log_line(w.tag, "ALIVE -> DRAINING. Draining initiated locally.");
            }
            // tell the scheduler once so it stops assigning us new jobs
            if (w.draining && w.registered && !drain_sent) {
                connection_send(&w.connection, M_DRAIN, NULL);
                drain_sent = true;
            }
            // watch the scheduler connection and local terminal together
            struct pollfd fds[2] = {{.fd = w.connection.fd, .events = POLLIN},
                                    {.fd = stdin_enabled ? STDIN_FILENO : -1, .events = POLLIN}};
            // only ask to write when we have bytes waiting to be sent
            if (w.connection.output.len > w.connection.sent)
                fds[0].events |= POLLOUT;
            int ready = poll(fds, 2, 100);
            if (ready < 0 && errno != EINTR) {
                w.connection.failed = true;
                break;
            }
            // pass incoming messages to the worker receiver
            if (fds[0].revents & POLLIN)
                connection_read(&w.connection, worker_message, &w);
            if (fds[0].revents & (POLLERR | POLLHUP | POLLNVAL))
                w.connection.failed = true;
            if (fds[1].revents & (POLLIN | POLLHUP))
                stdin_commands(&stdin_enabled);
            // collect finished jobs and send their output and final reports
            runs_tick(&w);
            // keep telling the scheduler we are alive while connected
            if (w.registered && monotime() - heartbeat_at >= HEARTBEAT_SECONDS) {
                send_heartbeat(&w);
                heartbeat_at = monotime();
            }
            // reconnect if the scheduler never replies to our registration
            if (!w.registered && monotime() - handshake_at > 10)
                w.connection.failed = true;
            connection_flush(&w.connection);
            // leave once all jobs are done and their messages have been sent
            if (w.draining && drain_sent && !active_runs(&w) && !w.connection.output.len) {
                log_line(w.tag, "Drain complete (0 active jobs). Exiting gracefully.");
                exit_requested = 1;
            }
        }
        if (exit_requested && active_runs(&w))
            log_line(w.tag, "Exit requested: killing %d active job(s).", active_runs(&w));
        if (!exit_requested)
            log_line(w.tag,
                     "Scheduler connection lost; killing active jobs, then rediscovering and "
                     "registering with a new ID.");
        // kill and reap old jobs before registering again with a new id
        runs_destroy(&w);
        connection_close(&w.connection);
        if (w.draining || drain_requested)
            break;
    }
    // clean up whether we stopped normally or lost the scheduler
    runs_destroy(&w);
    connection_close(&w.connection);
    cache_free(&w);
    return result;
}
