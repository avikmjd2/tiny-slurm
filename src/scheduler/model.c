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

