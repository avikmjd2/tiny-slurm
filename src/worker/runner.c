#include "worker/worker.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdlib.h>
#include <fcntl.h>
#include <errno.h>
#include <signal.h>
#include <grp.h>
#include <sys/wait.h>
#include <sys/file.h>
#include <dirent.h>
#include <time.h>
#include "common/sha256_stream.h"

#ifdef __linux__
#include <sys/prctl.h>
#include <dirent.h>
#endif

#ifdef __APPLE__
#include <libproc.h>
#endif

static bool job_path(const Run *run, const char *name, char out[PATH_MAX])
{
    return snprintf(out, PATH_MAX, "%s/%s", run->directory, name) < PATH_MAX;
}

Run* run_find(WorkerRuntime *w, int id, int generation, bool create)
{
    //generation is the attempt number
    for(Run* run = w->runs; run; run=run->next)
    {
        if(run->id==id && run->generation ==generation)
        return run;
    }

    if(!create) return NULL;

    Run* run = xcalloc(1,sizeof(*run));
    run->id = id;
    run->generation = generation;
    run->output_fd = -1;
    run->next = w->runs;;
    w->runs = run;
    return run;
}

int active_runs(WorkerRuntime* w)
{
    int count = 0;
    for(Run* run = w->runs; run; run=run->next)
    {
        if(run->assigned && !run->finished)
        count++;

    }
    return count;
}

static int setup_fd = -1;
static void child_report(const char *operation)
{
    int saved = errno;
    char text[256];
    int n = snprintf(text, sizeof(text), "%s: %s", operation, strerror(saved));
    if (n > (int)sizeof(text) - 1)
        n = (int)sizeof(text) - 1;
    if (setup_fd >= 0)
    {
        ssize_t ignored = write(setup_fd, text, (size_t)n);
        (void)ignored;
    }
}
static void child_error(const char *operation)
{
    child_report(operation);
    _exit(126);
}

static void fail_setup(Run *run, const char *operation)
{
    snprintf(run->error, sizeof(run->error), "Job setup failed: %s (%s)", operation, strerror(errno));
    run->reaped = true;
    run->exit_status = 126 << 8;
}


#define JOB_NPROC_LIMIT 64

// RLIMIT_NPROC counts every process (every thread, on Linux) of the real user.
// As root the job runs as nobody and gets exactly JOB_NPROC_LIMIT.
// Without root it shares your account, so give the same headroom on top of what it already uses.
static rlim_t user_task_count(uid_t uid)
{
    rlim_t count = 0;
    #ifdef __linux__
    DIR *proc = opendir("/proc");
    if (!proc)
        return 0;
    struct dirent *entry;
    while ((entry = readdir(proc)))
    {
        if (entry->d_name[0] < '0' || entry->d_name[0] > '9')
            continue;
        char path[300], line[256];
        snprintf(path, sizeof(path), "/proc/%s/status", entry->d_name);
        FILE *file = fopen(path, "r");
        if (!file)
            continue;
        unsigned long real = (unsigned long)-1, threads = 0;
        while (fgets(line, sizeof(line), file))
        {
            if (!strncmp(line, "Uid:", 4))
                sscanf(line + 4, "%lu", &real);
            else if (!strncmp(line, "Threads:", 8))
                sscanf(line + 8, "%lu", &threads);
        }
        fclose(file);
        if (real == (unsigned long)uid)
            count += threads ? threads : 1;
    }
    closedir(proc);
    #elif defined(__APPLE__)
    int bytes = proc_listpids(PROC_UID_ONLY, uid, NULL, 0);
    if (bytes > 0)
    count = (rlim_t)(bytes / (int)sizeof(pid_t));
    #else
    (void)uid;
#endif
    return count;
}

// Is the job's user still at its process limit? Counting /proc can miss processes the kernel counts
// (other namespaces, e.g. on WSL), so ask the kernel instead: a probe runs as the job's user with the
// job's limit and tries one more fork. It fails with EAGAIN exactly when the job's fork would have.
static bool at_process_limit(WorkerRuntime *w, Run *run)
{
    pid_t probe = fork();
    if (probe < 0)
        return false;
    if (!probe)
    {
        if (w->root && (setgroups(0, NULL) || setgid(w->job_gid) || setuid(w->job_uid)))
            _exit(2);
        struct rlimit limit = {.rlim_cur = run->nproc_limit, .rlim_max = run->nproc_limit};
        if (setrlimit(RLIMIT_NPROC, &limit))
            _exit(2);
        pid_t extra = fork();
        if (extra < 0)
            _exit(errno == EAGAIN ? 1 : 2);
        if (!extra)
            _exit(0);
        waitpid(extra, NULL, 0);
        _exit(0);
    }
    int status = 0;
    while (waitpid(probe, &status, 0) < 0 && errno == EINTR);
    return WIFEXITED(status) && WEXITSTATUS(status) == 1;
}

static rlim_t job_nproc_limit(WorkerRuntime *w)
{
    return w->root ? JOB_NPROC_LIMIT : user_task_count(getuid()) + JOB_NPROC_LIMIT;
}

static void apply_limit(int resource, rlim_t soft, rlim_t hard)
{
    struct rlimit inherited;
    if(getrlimit(resource,&inherited))
    child_error("getrlimit");
    if(inherited.rlim_max!=RLIM_INFINITY && hard > inherited.rlim_max)
    hard = inherited.rlim_max;
    if(soft>hard) soft=hard;
    struct rlimit limit = {.rlim_cur = soft, .rlim_max = hard};
    if(setrlimit(resource,&limit))
    child_error("setrlimit");

}

static void child_exec(WorkerRuntime* w, Run* run, const char* program,rlim_t nproc)
{
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);

    if(setpgid(0,0)) //caller becomes leader of its own grp
    child_error("setpgid");

    //kill child all if the worker dies, no macos equivalent
    #ifdef __linux__
    pid_t parent = getppid();
    
    if(prctl(PR_SET_PDEATHSIG,SIGKILL))
    child_error("parent-death signal");
    
    if (parent == 1 || getppid() != parent)
    _exit(126);
    #endif

    char output[PATH_MAX], checkpoint[PATH_MAX], state[PATH_MAX];
    if (!job_path(run, "output.log", output) || !job_path(run, "checkpoint", checkpoint) ||
        !job_path(run, "checkpoint/state", state))
    {
        errno = ENAMETOOLONG;
        child_error("job path");
    }

    int fd = open(output, O_WRONLY|O_APPEND|O_NOFOLLOW);

    if (fd<0|| dup2(fd, STDOUT_FILENO)<0 || dup2(fd, STDERR_FILENO)<0)
    child_error("redirect output");
    if (fd > STDERR_FILENO)
    close(fd);

    fd = open("/dev/null",O_RDONLY);

    if (fd < 0||dup2(fd, STDIN_FILENO) < 0) //redirect stdin from null so it cant read from workers terminal
    child_error("redirect stdin");

    if (fd>STDERR_FILENO)
    close(fd);

    if(chdir(run->directory))
    child_error("chdir");

    if(w->root)
    {
        if(chown(run->directory,w->job_uid,w->job_gid) || chown(output, w->job_uid, w->job_gid) ||
            chown(checkpoint, w->job_uid, w->job_gid)) child_error("chown job directory");
        // a restored checkpoint must belong to the job, so it can replace it
        if(access(state, F_OK) == 0 && chown(state, w->job_uid, w->job_gid))
        child_error("chown restored checkpoint");

        if(setgroups(0,NULL)||setgid(w->job_gid)||setuid(w->job_uid))
        child_error("drop privileges");
        
        
        if (setuid(0) == 0)
        {
            errno = EPERM;
            child_error("privileges were not dropped");
        }
        
        #ifdef __linux__
        // Linux clears PDEATHSIG when setuid changes credentials 
        //do again after dropping priviledges
        if (prctl(PR_SET_PDEATHSIG, SIGKILL) || getppid() != parent)
        _exit(126);
        #endif

    }

    apply_limit(RLIMIT_CPU,(rlim_t)run->seconds,(rlim_t)run->seconds+1);
    #ifdef __linux__
    apply_limit(RLIMIT_AS, (rlim_t)run->ram_limit * 1048576 + ADDRESS_SPACE_SLACK, (rlim_t)run->ram_limit * 1048576 + ADDRESS_SPACE_SLACK);
    #endif
    // apply_limit(RLIMIT_NPROC,64,64);
    apply_limit(RLIMIT_CORE,0,0);
    apply_limit(RLIMIT_FSIZE, OUTPUT_LIMIT_BYTES,OUTPUT_LIMIT_BYTES);
    apply_limit(RLIMIT_NPROC,nproc,nproc);

    // only the child gets this variable, the worker's own environment stays clean
    if (setenv("OSN_CHECKPOINT_DIR", checkpoint, 1))
    child_error("checkpoint environment");

    char *arguments[] = {(char*)program,NULL};
    execvp(program,arguments);
    child_report(program);
    _exit(127);
}

static void request_transfer(WorkerRuntime* w, Run* run, const char* why)
{
    Buffer b = {0};
    put_u32(&b, (uint32_t)run->id);
    put_u32(&b, (uint32_t)run->generation);
    put_text(&b, run->hash);
    connection_send(&w->connection, M_CACHE_MISS, &b);
    buffer_free(&b);
    log_line(w->tag, "Job %d: cached executable %s; requesting full transfer", run->id, why);
    if (run->program)
    cache_forget(w, run->program);
    run->program = NULL;
    if (*run->directory)
    remove_tree(run->directory);
    run->directory[0] = 0;
}

void run_start(WorkerRuntime* w, Run* run)
{
    if (run->finished || run->pid || run->reaped)
    return;
    snprintf(run->directory, sizeof(run->directory), "/tmp/osn_job_%d", run->id);

    if(mkdir(run->directory,0700))
    {
        if(errno!=EEXIST)
        {
            fail_setup(run,"mkdir");
            run->directory[0] = 0;
            return;
        }
        snprintf(run->directory, sizeof(run->directory), "/tmp/osn_job_%d_XXXXXX", run->id);
        if(!mkdtemp(run->directory))
        {
            fail_setup(run, "mkdtemp");
            run->directory[0] = 0;
            return;

        }
    }

    char checkpoint[PATH_MAX], output[PATH_MAX];
    if (!job_path(run, "checkpoint", checkpoint) || !job_path(run, "output.log", output))
    {
        fail_setup(run, "job paths");
        return;
    }

    if (mkdir(checkpoint, 0700) || !write_file(output, NULL, 0, 0600))
    {
        fail_setup(run, "prepare directory");
        return;
    }
    
    // put the saved checkpoint where the job will look for it, before it starts
    if (run->restore_present)
    {
        char state[PATH_MAX];
        if (!job_path(run, "checkpoint/state", state) ||
            !write_file(state, run->restore.data, run->restore.len, 0600))
        {
            fail_setup(run, "restore checkpoint");
            return;
        }
        // mark it as already seen, so it is not uploaded straight back as a new checkpoint
        if (!stat(state, &run->checkpoint_stat))
            run->checkpoint_seen = true;
    }

    char program[PATH_MAX];
    if (!job_path(run, "program", program))
    {
        fail_setup(run, "job paths");
        return;
    }

    if(*run->hash)
    {
        if(!run->program)
        {
            request_transfer(w,run,"not found");
            return;
        }
        if(!copy_file(run->program->path,program,0555))
        {
            if(access(run->program->path,R_OK))
            {
                request_transfer(w, run, "file missing");
                return;
            }
            fail_setup(run,"copy executable");
            return;
        }
        if(!cache_still_verified(run->program))
        {
            char actual[65];
            if (!sha256_file(program, actual) || strcmp(actual, run->hash))
            {
                request_transfer(w, run, "failed its hash check");
                return;
            }
            cache_mark_verified(run->program);
        }

    }

    const char *executable = *run->hash ? program : run->command;


    run->output_fd = open(output,O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
    if(run->output_fd<0)
    {
        fail_setup(run,"open output");
        return;
    }
    // mark the folder as in use by a live worker; the kernel drops the lock if the worker dies (even SIGKILL)
    flock(run->output_fd, LOCK_EX|LOCK_NB);

    int status[2];
    if(pipe(status)|| fcntl(status[0], F_SETFD, FD_CLOEXEC) || fcntl(status[1], F_SETFD, FD_CLOEXEC))// close the read and write end if sucessfull exec
    {
        fail_setup(run,"pipe");
        return;
    }

    rlim_t nproc = job_nproc_limit(w);
    // the child can't raise its limit above what the worker inherited, so remember the value it really gets
    struct rlimit inherited;
    if (!getrlimit(RLIMIT_NPROC, &inherited) && inherited.rlim_max != RLIM_INFINITY && nproc > inherited.rlim_max)
    nproc = inherited.rlim_max;
    run->nproc_limit = nproc;
    pid_t child = fork();

    if(child<0)
    {
        close(status[0]);
        close(status[1]);
        fail_setup(run,"fork");
        return;
    }

    if (!child) //child
    {
        close(status[0]); //close read end
        setup_fd = status[1];
        child_exec(w,run, executable,nproc);
    }

    close(status[1]); //close write end
    setpgid(child,child);

    char reason[200];
    ssize_t got; //ssize is signed
    do
        got = read(status[0], reason, sizeof(reason)-1);
    while (got<0 && errno == EINTR);
    close(status[0]);

    if(got>0)
    {
        reason[got] = 0;
        int wait_status = 0;
        while (waitpid(child, &wait_status, 0)<0 && errno==EINTR);
        // snprintf(run->error, sizeof(run->error), "Job could not start: %s", reason);
                // the child exits 127 when exec fails and 126 when job setup fails; report the code like any other exit
        int code = WIFEXITED(wait_status) ? WEXITSTATUS(wait_status) : 127;
        snprintf(run->error, sizeof(run->error), "Exited with code %d (%s: %s)", code, code == 127 ? "command not found or could not be started" : "job setup failed", reason);
        run->reaped = true;
        run->exit_status = wait_status;
        log_line(w->tag, "Job %d failed to start: %s", run->id, reason);
        return;
    }

    run->pid=child;
    run->started = monotime();
    // the job has started with its checkpoint, the copy is not needed any more
    buffer_free(&run->restore);
    if(run->program)
    {
        run->program->references++;
        cache_touch(run->program);
    }
    Buffer b = {0};
    put_u32(&b, (uint32_t)run->id);
    put_u32(&b, (uint32_t)run->generation);
    put_u32(&b, (uint32_t)child);
    connection_send(&w->connection, M_STARTED, &b);

    buffer_free(&b);
    log_line(w->tag, "Job %d ASSIGNED -> RUNNING (PID %d, directory %s)", run->id, (int)child, run->directory);

}

static bool same_checkpoint(const struct stat *a, const struct stat *b)
{
    #ifdef __APPLE__
    bool same_time = a->st_mtimespec.tv_sec == b->st_mtimespec.tv_sec && a->st_mtimespec.tv_nsec == b->st_mtimespec.tv_nsec;
    #else
    bool same_time = a->st_mtim.tv_sec == b->st_mtim.tv_sec && a->st_mtim.tv_nsec == b->st_mtim.tv_nsec;
    #endif
    return same_time && a->st_size == b->st_size && a->st_ino == b->st_ino;
}

// Upload the job's checkpoint/state to the scheduler when it changed since the last look.
static void send_checkpoint(WorkerRuntime *w, Run *run)
{
    if (!*run->directory)
        return;
    char path[PATH_MAX];
    if (!job_path(run, "checkpoint/state", path))
        return;

    // lstat: a symlink planted by the job is ignored
    struct stat st;
    if (lstat(path, &st) || !S_ISREG(st.st_mode) || st.st_size > MAX_CHECKPOINT)
        return;
    if (run->checkpoint_seen && same_checkpoint(&st, &run->checkpoint_stat))
        return;

    Buffer bytes = {0};
    if (!read_job_file(path, &bytes, MAX_CHECKPOINT))
    {
        buffer_free(&bytes);
        return;
    }
    Buffer message = {0};
    put_u32(&message, (uint32_t)run->id);
    put_u32(&message, (uint32_t)run->generation);
    put_blob(&message, bytes.data, bytes.len);
    connection_send(&w->connection, M_CHECKPOINT, &message);
    buffer_free(&message);
    buffer_free(&bytes);

    run->checkpoint_stat = st;
    run->checkpoint_seen = true;
    log_line(w->tag, "Job %d checkpoint sent (%lld bytes)", run->id, (long long)st.st_size);
}



static bool send_output(WorkerRuntime* w, Run* run)
{
    if (run->output_fd < 0)
    return true;

    unsigned char data[65536];
    size_t budget = 1024 * 1024;

    while(budget && w->connection.output.len-w->connection.sent < 4u*1024u*1024u)
    {
        ssize_t n = pread(run->output_fd,data,sizeof(data), run->output_offset);
        if (n<0 && errno == EINTR)
        continue;
        if (n <= 0)
        return true;

        Buffer b = {0};
        put_u32(&b,(uint32_t)run->id);
        put_u32(&b,(uint32_t)run->generation);
        put_blob(&b,data,(size_t)n);
        connection_send(&w->connection,M_OUTPUT,&b);
        buffer_free(&b);
        run->output_offset+=n;
        budget = budget > (size_t)n ? budget-(size_t)n : 0;
    }
    return false;

}

static void diagnosis(Run *run, char *out, size_t size, bool *success)
{
    *success = false;
    switch (run->stopping)
    {
    case STOP_TIMEOUT:
        snprintf(out, size, "Wall-clock timeout exceeded (%ds limit)", run->seconds);
        return;
    case STOP_MEMORY:
        snprintf(out, size, "Memory limit exceeded (%dMB limit)", run->ram_limit);
        return;
    case STOP_CANCEL:
        snprintf(out, size, "Cancelled by user");
        return;
    case STOP_PREEMPT:
        snprintf(out, size, "Preempted for priority 1 job");
        return;
    case STOP_MIGRATE:
        snprintf(out, size, "Stopped for migration");
        return;
    default:
        break;
    }
    if (*run->error)
    {
        snprintf(out, size, "%s", run->error);
        return;
    }
    if (WIFEXITED(run->exit_status))
    {
        int code = WEXITSTATUS(run->exit_status);
        *success = code == 0;
        if (!code)
            snprintf(out, size, "Completed successfully (exit code 0)");
        else if (run->nproc_hit)
            snprintf(out, size, "Resources exceeded: process limit reached (exited with code %d)", code);
        else
            snprintf(out, size, "Exited with code %d%s", code,
                     code == 127 ? " (command not found or could not be started)"
                     : code == 126 ? " (job setup or permission error)"
                     : "");
    }
    else if (WIFSIGNALED(run->exit_status))
    {
        int number = WTERMSIG(run->exit_status);
        if (number == SIGXCPU)
        {
            snprintf(out, size, "Wall-clock timeout exceeded (%ds limit)", run->seconds);
            return;
        }
        if (number == SIGXFSZ)
        {
            snprintf(out, size, "Output size limit exceeded (%d MB limit)", (int)(OUTPUT_LIMIT_BYTES / (1024 * 1024)));
            return;
        }
        const char *name = number == SIGSEGV ? "SIGSEGV - Segmentation Fault"
                         : number == SIGFPE ? "SIGFPE - Floating Point Exception"
                         : number == SIGKILL ? "SIGKILL - Killed"
                         : number == SIGABRT ? "SIGABRT - Aborted"
                         : number == SIGTERM ? "SIGTERM - Terminated"
                         : strsignal(number);
        snprintf(out, size, "Terminated by signal %d (%s)", number, name ? name : "Unknown signal");
    }
    else
        snprintf(out, size, "Unknown process termination");
}

static void finish_run(WorkerRuntime *w, Run *run)
{
    char detail[512];
    bool success;
    diagnosis(run, detail, sizeof(detail), &success);
    Buffer b = {0};
    put_u32(&b, (uint32_t)run->id);
    put_u32(&b, (uint32_t)run->generation);
    put_u32(&b, success ? 1 : 0);
    put_u32(&b, (uint32_t)run->stopping);
    put_text(&b, detail);
    put_u64(&b, run->peak_ram);
    put_u64(&b, run->faults);
    put_u64(&b, run->cpu_ms);
    connection_send(&w->connection, M_RESULT, &b);
    buffer_free(&b);
    log_line(w->tag, "Job %d RUNNING -> %s. Diagnosis: %s", run->id,
             success                                                          ? "COMPLETED"
             : run->stopping == STOP_CANCEL                                   ? "CANCELLED"
             : run->stopping == STOP_PREEMPT || run->stopping == STOP_MIGRATE ? "QUEUED"
                                                                              : "FAILED",
             detail);
    if (run->output_fd >= 0)
    {
        close(run->output_fd);
        run->output_fd = -1;
    }
    if (run->program && run->pid > 0)
    run->program->references--;
    run->program = NULL;
    run->finished = true;
    buffer_free(&run->restore);
    if (*run->directory)
    {
        if (!remove_tree(run->directory))
        log_line(w->tag, "Job %d: could not fully remove %s", run->id, run->directory);
        run->directory[0] = 0;
    }
    cache_prune(w);
}

void run_stop(WorkerRuntime *w, Run *run, enum StopReason reason)
{
    if (run->finished || run->reaped)
    return;
    // A cancel overrides an earlier migrate or preempt request.
    if (run->stopping != STOP_NONE && reason != STOP_CANCEL)
    return;

    run->stopping = reason;
    log_line(w->tag, "Job %d stopping: %s", run->id,
             reason == STOP_CANCEL ? "cancellation"
             : reason == STOP_PREEMPT ? "preemption"
             : reason == STOP_MIGRATE ? "migration"
             : reason == STOP_MEMORY ? "memory limit"
             : "wall-clock timeout");
        
    if (run->pid > 0)
    {
        kill(-run->pid, reason == STOP_MIGRATE ? SIGTERM : SIGKILL);
        if (reason == STOP_MIGRATE)
        run->kill_at = monotime()+2;
    }
    else
    {
        run->reaped = true;
        run->exit_status = SIGKILL;
    }
}

void runs_tick(WorkerRuntime *w)
{
    double now = monotime();
    for(Run* run = w->runs;run; run=run->next)
    {
        if (!run->assigned||run->finished)
        continue;

        if(run->pid >0 && !run->reaped)
        {
            pid_t done = wait4(run->pid, &run->exit_status, WNOHANG, &run->usage);
            if(done==run->pid)
            {
                run->reaped = true;

                // A job that failed while its user was at the process limit ran out of processes (a fork bomb).
                // Check before the group is killed: the job's children still hold their slots at this moment.
                bool failed = !WIFEXITED(run->exit_status) || WEXITSTATUS(run->exit_status) != 0;
                if (failed && run->stopping == STOP_NONE && run->nproc_limit)
                run->nproc_hit = at_process_limit(w, run);

                kill(-run->pid,SIGKILL);

                uint64_t peak = (uint64_t)run->usage.ru_maxrss;
                #ifndef __APPLE__
                peak *= 1024;
                #endif
                if (peak > run->peak_ram) run->peak_ram = peak;
                
                run->faults = (uint64_t)(run->usage.ru_minflt + run->usage.ru_majflt);
                run->cpu_ms = (uint64_t)(run->usage.ru_utime.tv_sec + run->usage.ru_stime.tv_sec) * 1000 +
                              (uint64_t)(run->usage.ru_utime.tv_usec + run->usage.ru_stime.tv_usec) / 1000;
            }
            else if (done<0 && errno==ECHILD)
            {
                run->reaped = true;
                snprintf(run->error, sizeof(run->error), "Child process disappeared before waitpid");

                //store the data between the heartbeats if process exited
                //the biggest memory the job ever used from ru_maxrss, reports in kb convert to mb
                uint64_t peak = (uint64_t)run->usage.ru_maxrss;
                #ifndef __APPLE__
                peak *= 1024;
                #endif
                if (peak > run->peak_ram)
                run->peak_ram = peak;
                run->faults = (uint64_t)(run->usage.ru_minflt + run->usage.ru_majflt);
                run->cpu_ms = (uint64_t)(run->usage.ru_utime.tv_sec + run->usage.ru_stime.tv_sec) * 1000 +
                              (uint64_t)(run->usage.ru_utime.tv_usec + run->usage.ru_stime.tv_usec) / 1000;
            }
            else if (run->stopping == STOP_MIGRATE && now >= run->kill_at)
            kill(-run->pid, SIGKILL);
            else if (run->stopping == STOP_NONE && now - run->started >= run->seconds)
            run_stop(w, run, STOP_TIMEOUT);
            else if (run->stopping == STOP_NONE)
            {
                if (now - run->memory_checked >= 0.5)
                {
                    read_telemetry(run);
                    run->memory_checked = now;
                }
                if (run->ram > (uint64_t)run->ram_limit * 1048576)
                    run_stop(w, run, STOP_MEMORY);
            }

        }

        send_checkpoint(w, run);

        bool output_sent = send_output(w,run);

        if (run->reaped && output_sent)
        finish_run(w, run);
    }
}

// Remove job folders left behind by a worker that was killed (SIGKILL, power loss).
// A live worker holds a lock on output.log of every job it runs, and the kernel drops that lock when
// the worker dies. So a folder that is ours, whose output.log is not locked and that has not changed
// for a minute, belongs to no running job and is safe to delete, even with other workers on this machine.
void runs_cleanup_stale(WorkerRuntime *w)
{
    DIR *dir = opendir("/tmp");
    if (!dir)
    return;
    uid_t me = getuid(), job_user = w->root ? w->job_uid : me;
    struct dirent *entry;
    while ((entry = readdir(dir)))
    {
        // only our own names: osn_job_<id> or osn_job_<id>_XXXXXX
        if (strncmp(entry->d_name, "osn_job_", 8) || entry->d_name[8] < '0' || entry->d_name[8] > '9')
        continue;
        char path[PATH_MAX], output[PATH_MAX];
        if (snprintf(path, sizeof(path), "/tmp/%s", entry->d_name) >= (int)sizeof(path) ||
            snprintf(output, sizeof(output), "%s/output.log", path) >= (int)sizeof(output))
        continue;

        // a real folder (never a symlink someone planted) that belongs to the worker or its job user
        struct stat st;
        if (lstat(path, &st) || !S_ISDIR(st.st_mode) || (st.st_uid != me && st.st_uid != job_user))
        continue;
        // changed in the last minute: another worker may be setting it up right now
        if (time(NULL) - st.st_mtime < 60)
        continue;

        // still locked: a live worker is running this job
        int fd = open(output, O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
        if (fd >= 0)
        {
            bool in_use = flock(fd, LOCK_EX|LOCK_NB) != 0;
            close(fd);
            if (in_use)
            continue;
        }
        if (remove_tree(path))
        log_line(w->tag, "Removed stale job folder %s (left by a worker that was killed)", path);
    }
    closedir(dir);
}

void runs_destroy(WorkerRuntime *w)
{
    for (Run *run = w->runs; run; run = run->next)
    if (run->pid > 0 && !run->reaped) kill(-run->pid, SIGKILL);
    while (w->runs)
    {
        Run *run = w->runs;
        w->runs = run->next;
        if (run->pid > 0 && !run->reaped)
        while (waitpid(run->pid, NULL, 0)<0 && errno == EINTR);
        
        if (run->program && run->pid > 0)
        run->program->references--;

        if (run->output_fd >= 0)
        close(run->output_fd);
        if (*run->directory)
        remove_tree(run->directory);
        
        buffer_free(&run->restore);
        free(run);
    }
}