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

static void child_exec(Run* run, const char* program)
{
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);

    if(setpgid(0,0)) //caller becomes leader of its own grp
    child_error("setpgid");

    char output[PATH_MAX];
    if (!job_path(run, "output.log", output))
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

    char *arguments[] = {(char*)program,NULL};
    execvp(program,arguments);
    child_report(program);
    _exit(127);
}