#include "scheduler/scheduler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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
