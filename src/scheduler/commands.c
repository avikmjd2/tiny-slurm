#include "scheduler/scheduler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

// stubs for commands implemented in later commits
static void submit(Peer *p, int count, char **words) {
    (void)p;
    (void)count;
    (void)words;
}

static void nodes(Peer *p) {
    (void)p;
}

static void status(Peer *p, Job *j) {
    (void)p;
    (void)j;
}

static void logs(Peer *p, Job *j, bool follow) {
    (void)p;
    (void)j;
    (void)follow;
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

    // commands requiring an integer job id
    int id;
    if (count < 2 || !positive_int(words[1], &id)) {
        reply(p,
              "ERROR: Expected nodes, submit, status ID, logs ID [-f], cancel ID, migrate ID, "
              "crons, or cancel-cron ID.");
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
    // unrecognized command or invalid argument count
    else
        reply(p, "ERROR: Unknown command or invalid arguments.");
}
