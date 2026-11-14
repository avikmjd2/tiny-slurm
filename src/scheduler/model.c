#include "scheduler/scheduler.h"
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