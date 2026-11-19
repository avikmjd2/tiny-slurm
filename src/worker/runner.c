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

        return count;
    }
}

static void child_error(const char* operation)
{
    dprintf(STDERR_FILENO, "Job setup failed: %s: %s\n", operation, strerror(errno));
    _exit(126);
}

static void fail_setup(Run *run, const char *operation)
{
    snprintf(run->error, sizeof(run->error), "Job setup failed: %s (%s)", operation, strerror(errno));
    run->reaped = true;
    run->exit_status = 126 << 8;
}