#include "worker/worker.h"
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t drain_requested, exit_requested;

static void on_signal(int number)
{
    if(number == SIGINT)
    drain_requested = 1; //ctrl_c
    else
    exit_requested = 1; //sigterm = exit now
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
            // remember which cached executable belongs to this run
            run->program = program;
        }
        // hand the prepared job to the runner, which sets up its directory and starts the process
        run_start(w, run);
        return;
    }
    // scheduler is asking us to cancel a particular execution of a job
    if (type == M_CANCEL) {
        int id = (int)get_u32(message), generation = (int)get_u32(message);
        // ignore broken requests instead of stopping anything with incomplete details
        if (!buffer_done(message))
            return;
        // only look for an existing execution, dont create one for a cancel request
        Run *run = run_find(w, id, generation, false);
        // if this is an old execution we no longer have, there is nothing to stop
        if (run)
            run_stop(w, run, STOP_CANCEL);
        return;
    }
    // this receiver doesnt handle any other message type yet, so reject it
    message->bad = true;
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

    
    log_line(w.tag, "Capacity: %d cores, %dMB RAM, %d GPU.", w.cores, w.ram, w.gpu);
    (void)drain_requested;
    (void)exit_requested;
    return 0;
}
