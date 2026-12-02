#include "scheduler/scheduler.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>

static volatile sig_atomic_t stopping;
static void on_signal(int signal_number) {
    (void)signal_number;
    stopping = 1;
}

// if its still running, belongs to the worker that sent the report and has same generation
static Job *message_job(Peer *p, Buffer *message){
    // Read two numbers from the message
    int id = (int)get_u32(message);
    int generation = (int)get_u32(message);
    // look for that job in scheduler
    Job *j = find_job(p->scheduler, id);
    return j && j->state == RUNNING && j->worker == p->worker && j->generation == generation?j                                                                                         : NULL;
}

static void receive_heartbeat(Peer *p, Buffer *message){
    uint32_t id = get_u32(message); // worker id
    uint32_t cpu = get_u32(message); // cpus overall load %*100
    uint32_t count = get_u32(message); // how manny job records follow (each 32 bytes)

    if(message->bad || id != (uint32_t)p->worker->id || cpu > 10000 || count > 100000 ||
        message->len - message->pos != (size_t)count * 32){
        message->bad = true;
        return;
    }

    // for each record
    for(uint32_t i = 0; i < count; i++){
        // Check if its still running, belongs to the worker that sent the report and has same generation
        Job *j = message_job(p, message);

        uint64_t ram = get_u64(message);
        uint64_t faults = get_u64(message);
        uint64_t cpu_ms = get_u64(message);
        if(j){
            j->ram = ram;
            if(ram > j->peak_ram)
                j->peak_ram = ram;
            j->faults = faults;
            j->cpu_ms = cpu_ms;
        }
    }

    // Confirms whole messsage consumed with no errors
    if(!buffer_done(message))
        return;

    // Update last heartbeat
    p->worker->heartbeat_at = monotime();
    p->worker->cpu = cpu / 100.0; // Store workers CPU load as percentage
    if(p->worker->state == SUSPECTED)
        worker_transition(p->scheduler, p->worker, p->worker->draining ? DRAINING : ALIVE, "heartbeat received");
}

// recieve the output sent by the worker
static void receive_output(Peer *p, Buffer *message){
    // Validate the chunk sent by the worker
    Job *j = message_job(p, message);
    // Read teh output bytes and it length
    size_t n;
    const unsigned char *data = get_blob(message, &n);
    // if the save message is malformed or job invalidated by msg_job
    if(!buffer_done(message) || !j)
        return;

    // if new chunk is more than 64 Kib, save its last 64Kib
    if(n >= LOG_CAPACITY){
        j->output.len = 0;
        buffer_append(&j->output, data + n - LOG_CAPACITY, LOG_CAPACITY);
    }else{
        // if adding this exceeds space, make room first
        if(j->output.len + n > LOG_CAPACITY){
            size_t remove = j->output.len + n - LOG_CAPACITY;
            // skip the first remove bytes and move the rest bytes to start
            memmove(j->output.data, j->output.data + remove, j->output.len - remove);
            j->output.len -= remove;
        }
        buffer_append(&j->output, data, n);
    }

    // Send the new chunk to clients using log <id> -f 
    Buffer b = {0};
    put_u32(&b, j->id);
    put_blob(&b, data, n);
    for(Peer *client = p->scheduler->peers; client != NULL; client = client->next){
        if(client->role == 1 && client->following == j->id)
            connection_send(&client->connection, M_LOG, &b);
    }
    buffer_free(&b);
}

// Worker completed a run of job (could be completed/failure,stop for cancel, stop for preempt or migrate)
static void receive_result(Peer *p, Buffer *message){
    // message_job returns the job only if its still running, belongs to the worker that sent the report and has same generation
    Job *j = message_job(p, message);

    // Read the report from message
    bool success = get_u32(message) != 0;
    enum StopReason reason = get_u32(message);

    char diagnosis[512];
    get_text(message, diagnosis, sizeof(diagnosis));
    uint64_t peak = get_u64(message);
    uint64_t faults = get_u64(message);
    uint64_t cpu = get_u64(message);

    // if message is malformed or invalidated by message job
    if(!buffer_done(message) || !j)
        return;

    // Save the final details
    if(peak > j->peak_ram)
        j->peak_ram = peak;
    j->ram = peak;
    j->faults = faults;
    j->cpu_ms = cpu;
    j->pid = 0; // clear the pid, process has ended

    // Decide whether the job is finished or should go back in queue

    // A stop request can cross the worker's result in flight
    if(j->stopping == STOP_CANCEL && (reason == STOP_PREEMPT || reason == STOP_MIGRATE)) // does scheduler have a pending stop request for this job
        reason = STOP_CANCEL; // replace reason from workers report with schedulers pending reason

    if(reason == STOP_CANCEL){ // if the job was cancelled
        if(!*j->diagnosis)
            // if nothing in diagnosis, add default message
            snprintf(j->diagnosis, sizeof(j->diagnosis), "Cancelled by user");
        // Mark it cancelled
        job_transition(p->scheduler, j, CANCELLED, j->diagnosis);
    }   // preempted or migrated 
    else if(reason == STOP_PREEMPT || reason == STOP_MIGRATE){
        // tmp string buffer for transition message
        char detail[256];
        if(reason == STOP_MIGRATE) // in case of migration, save old workers id
            j->migrated_from = p->worker->id;

        j->worker = NULL;
        snprintf(detail,sizeof(detail),"%s on Worker %d; resumes from checkpoint #%u; no retry charged",reason == STOP_MIGRATE ? "Migrated" : "Preempted",p->worker->id,j->checkpoint_number);
        job_transition(p->scheduler, j, QUEUED, detail);
    }else{
        // finish the job normally
        snprintf(j->diagnosis, sizeof(j->diagnosis), "%s", diagnosis);
        job_transition(p->scheduler, j, success ? COMPLETED : FAILED, diagnosis);
    }

    // clears the pending stop request
    j->stopping = STOP_NONE;

    resolve_dependencies(p->scheduler);
}

void scheduler_message(void *context, uint32_t type, Buffer *message) {
    // the peer whose connection received this message
    Peer *p = context;
    Scheduler *s = p->scheduler;

    // the other end has not identified itself as a client or worker yet
    if(p->role == 0){
        // a login message means the other end wants to be a client
        if(type == M_LOGIN){
            // read the username into this peer's user array
            get_text(message, p->user, sizeof(p->user));

            // reject a malformed message or an invalid username
            if(!buffer_done(message) || !username_valid(p->user)){
                // mark the message as bad so the connection gets closed
                message->bad = true;
                return;
            }

            // identify this peer as a client
            p->role = 1;

            // queue a welcome message with the accepted username
            connection_text(&p->connection, M_WELCOME, p->user);

            // print the login on the scheduler's side
            log_line("SCHEDULER", "Client '%s' logged in", p->user);
        }else if(type == M_REGISTER){ // Register a worker
            Worker *w = xcalloc(1, sizeof(*w));

            w->cores = (int)get_u32(message);
            w->ram = (int)get_u32(message);
            w->gpu = (int)get_u32(message);

            set_worker_hashes(w, message);

            if(!buffer_done(message) || w->cores <= 0 || w->ram <= 0 || w->gpu < 0){
                free(w->hashes);
                free(w);
                message->bad = true;
                return;
            }

            w->id = s->next_worker++; // assign it id
            w->state = ALIVE; // mark it alive
            w->heartbeat_at = monotime(); // store last heartbeat time
            w->peer = p; // connect it to this peer
            // append it to workers
            w->next = s->workers; 
            s->workers = w;
            // connect peer to worker
            p->worker = w;
            p->role = 2;

            // Send the welcome message
            Buffer b = {0};
            // write the workers id into it
            put_u32(&b, w->id); 
            connection_send(&p->connection, M_WELCOME, &b);
            buffer_free(&b); // release temp

            log_line("SCHEDULER","Worker %d connected -> ALIVE. Cores: %d, RAM: %dMB, GPU: %d; cached programs: %zu",w->id,w->cores,w->ram,w->gpu,w->hash_count);
        }else{
            // any other message type from peer as bad
            message->bad = true;
        }
        return;
    }
    // handle an existing client
    if(p->role == 1){
        // client command message
        if(type == M_COMMAND){
            char command[16384];
            // read the raw command text
            get_text(message, command, sizeof(command));
            // if read successfully, forward to command dispatcher
            if(buffer_done(message))
                handle_command(p, command);
        } else if (type == M_UNFOLLOW && buffer_done(message)) {
            // user pressed ctrl+c, stop sending them live logs and send back "Follow stopped"; the job keeps running
            log_line("SCHEDULER", "Client '%s' stopped following Job %d", p->user, p->following);
            p->following = 0;
            connection_text(&p->connection, M_FOLLOW_END, "-- Follow stopped --");
        }else{
            // reject any invalid message type from client
            message->bad = true;
        }
        return;
    }
    // handle a dead worker
    if(p->worker->state == DEAD){
        message->pos = message->len;
        return;
    }
    // Message from alive workers handled here
    switch(type){
    case M_RESULT: // Worker has finished the run
        receive_result(p, message);
        break;

    case M_STARTED: { // Worker has launched a process
        // Check the reports match the job
        Job *j = message_job(p, message);
        // read the pid
        int pid = (int)get_u32(message);

        if(buffer_done(message) && j){ // if valid report, log it
            j->pid = pid;
            log_line("SCHEDULER", "Job %d started on Worker %d (PID %d)", j->id, p->worker->id, pid);
            // Walks the scheduler’s job list looking for any jobs held for the one that just started
            for(Job *held = s->jobs; held != NULL; held = held->next){
                if(held->hold_for == j->id)
                    held->hold_for = 0;
            }
        }
        break;
    }
    case M_HEARTBEAT:
        receive_heartbeat(p, message);
        break;
    case M_OUTPUT:
        receive_output(p, message);
        break;
    case M_DRAIN: // Let my current jobs finish and dont send me any new messages
        // Checks message has no more extra bytes
        if(buffer_done(message)){
            p->worker->draining = true; // remember that worker asked to drain (now suspected -> draining not alive)
            // Changes workers state, qualifies function requires worker to be alive, so skipped in next scheduling
            worker_transition(s, p->worker, DRAINING, "requested locally");
        }
        break;
    case M_CHECKPOINT: { // When a worker sends a snapshot of a running jobs progress, the scheduler now saves it in that jobs record
        Job *j = message_job(p, message); // identify the job
        size_t size;
        const unsigned char *data = get_blob(message, &size); // Read and validate the snapshot 
        if(size > MAX_CHECKPOINT){ // (larger the MAX_CHECKPOINT)
            message->bad = true;
            break;
        }
        // if j is a valid job and message was fully read without erros
        if(buffer_done(message) && j){ 
            // reset the stored length to 0
            j->checkpoint.len = 0;
            // Copy the new snapshot into jobs buffer (scheduler keeps only the latest snapshot)
            buffer_append(&j->checkpoint, data, size);
            // Record when it arrived (checkpt number and time)
            j->checkpoint_number++;
            j->checkpoint_at = monotime();
            log_line("SCHEDULER", "Job %d checkpoint #%u received (%zu bytes)", j->id, j->checkpoint_number, size);
        }
        break;
    }
    case M_CACHE_LIST:
        // worker sent us an updated list of everything it currently has saved (after adding or deleting a cached program)
        set_worker_hashes(p->worker, message);
        break;
    case M_CACHE_MISS: {
        // worker says the cached program file went missing before running; check its still the same running job
        Job *j = message_job(p, message);
        char hash[65];
        get_text(message, hash, sizeof(hash));
        if (buffer_done(message) && j && j->spec.artifact &&
            !strcmp(hash, j->spec.artifact->hash)) {
            // remove that hash from our list and send the job again with the actual program bytes (doesnt count as a failed attempt)
            worker_forget(p->worker, hash);
            log_line("SCHEDULER",
                     "Job %d: cache missing on Worker %d; retransferring without charging a retry",
                     j->id,
                     p->worker->id);
            send_assignment(s, j, true);
        }
        break;
    }
    default:
        message->bad = true;
    }
}

int main(int argc, char **argv) {
    // Create main scheduler
    Scheduler s = {
        .listener = -1, .discovery = -1, .next_job = 1, .next_worker = 1001, .next_cron = 1
    };

    int discovery_port = DEFAULT_DISCOVERY_PORT;

    // arg validation
    if((argc != 3 && argc != 5) || !positive_int(argv[1], &s.port) || s.port > 65535 || (strcmp(argv[2], "FIFO") && strcmp(argv[2], "PRIORITY")) || (argc == 5 && (strcmp(argv[3], "-discovery-port") || !positive_int(argv[4], &discovery_port) || discovery_port > 65535))) {
        fprintf(stderr, "Usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]\n");
        return 1;
    }

    s.priority = !strcmp(argv[2], "PRIORITY");

    // ignore sigpipe (write to a disconnected peer, so can be handled as write error)
    signal(SIGPIPE, SIG_IGN);
    // Route ctrlc and sigterm to ordinary cleanup path
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    // open TCP listener for connecting clients and workers
    s.listener = tcp_listen(s.port);
    // UDP socket for discovery requests
    s.discovery = discovery_listen(discovery_port);

    // if either failed, error handling
    if(s.listener < 0 || s.discovery < 0){
        perror("scheduler listen");
        if(s.listener >= 0)
            close(s.listener);
        if(s.discovery >= 0)
            close(s.discovery);
        return 1;
    }

    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", s.port, argv[2]);
    log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", discovery_port);
    log_line("SCHEDULER", "Listening for incoming connections...");

    double last_pass = 0;
    while(!stopping){
        size_t count = 2; // two server sockets + one per peer already in s.peers
        for(Peer *p = s.peers; p; p = p->next){
            count++;
        }

        // allocate fds array (poll reads and updates) and peer maps a sockets array slot back to schedulers peer record
        struct pollfd *fds = xcalloc(count, sizeof(*fds));
        Peer **peers = xcalloc(count, sizeof(*peers));

        // Slot 0 watches TCP listener for pending connecton requests
        fds[0] = (struct pollfd){.fd = s.listener, .events = POLLIN};
        // Slot 1 wateches UDP socket for discovery datagram
        fds[1] = (struct pollfd){.fd = s.discovery, .events = POLLIN};

        // starting at slot 2, each peer pointer and its description in same index
        size_t index = 2;
        for(Peer *p = s.peers; p; p = p->next){
            peers[index] = p;
            // All set to pollin, peer also requests pollout when bytes are left to send
            fds[index] = (struct pollfd){.fd = p->connection.fd, .events = POLLIN};
            if(p->connection.output.len > p->connection.sent)
                fds[index].events |= POLLOUT;
            index++;
        }

        // Start poll
        int ready = poll(fds, count, 100);

        bool changed = false;

        // if a signal interrupted poll, the code skips the error
        // if not means error, set stopping, takes affect next iteration
        if(ready < 0 && errno != EINTR) {
            perror("poll");
            stopping = 1;
        }

        // if tcp listener readable
        if(fds[0].revents & POLLIN){
            // try to accept up to 64 connections
            // listener is non blovking
            for(int accepted = 0; accepted < 64; accepted++){
                int fd = tcp_accept(s.listener);
                if(fd < 0)
                    break;
                // Allocate a peer and initialize its connection
                // Give it pointer back to scheduler and record connection time
                // inserts the peer at head of peers list
                // role still 0, peer still has to identify itself
                Peer *p = xcalloc(1, sizeof(*p));
                connection_init(&p->connection, fd);
                p->scheduler = &s;
                p->connected_at = monotime();
                p->next = s.peers;
                s.peers = p;
            }
        }

        // if udp has data, call discovery reply supply schedulers tcp port
        if(fds[1].revents & POLLIN)
            discovery_reply(s.discovery, s.port);

        // iteract over the peers and check for data
        for(index = 2; index < count; index++){
            Peer *p = peers[index];
            // if peer is readable (has send data)
            if(fds[index].revents & POLLIN){
                // call read with scheduler callback and peer as context
                connection_read(&p->connection, scheduler_message, p);
                changed = true;
            }
            // if peer reports to be writable, send its queued bytes
            if(fds[index].revents & POLLOUT)
                connection_flush(&p->connection);
            // if hanguup, sockket error, or invalid descriptor, note error
            if(fds[index].revents & (POLLHUP | POLLERR | POLLNVAL))
                p->connection.failed = true;
        }

        // free the temporary arrays
        free(fds);
        free(peers);

        // check whats due and deal with heartbeats
        scheduler_timers(&s);

        // To remove a peer from list
        Peer **link = &s.peers; // link points to the pointer pointing to current peer
        while(*link){
            Peer *p = *link; // get the current peer
            // if new peer still hasnt identified itself for this long, remove it
            if(p->role == 0 && monotime() - p->connected_at > 10)
                p->connection.failed = true;
            // if not a failed peer move to next
            if(!p->connection.failed){
                link = &p->next;
                continue;
            }

            // If its a worker disconnecting, check if it finished draining
            if(p->worker){
                Worker *w = p->worker; // get the worker attached to this peer
                int cores, ram, gpu, jobs; // worker_usage fills all four, we only need the job count here
                worker_usage(&s, w, &cores, &ram, &gpu, &jobs); // count jobs still running on this worker
                w->peer = NULL; // clear its connection before freeing the peer below

                // Its a clean exit if it asked to drain, has no jobs left and wasnt already marked DEAD
                if(w->draining && !jobs && w->state != DEAD){
                    w->departed = true; // keep the worker record but skip it in quota totals and heartbeat checks
                    // Log that it finished draining and theres no job to rescue
                    log_line("SCHEDULER", "Worker %d finished draining and left the cluster (no jobs to rescue)", w->id);
                }else{
                    // For other disconnects log the workers current state
                    log_line("SCHEDULER", "Worker %d disconnected (%s)", w->id, worker_state_name(w->state));
                }
            }else if(p->role == 1)
                log_line("SCHEDULER", "Client '%s' disconnected", p->user);
            // Update the pointer thats pointing on this peer, to point to the next peer directly
            *link = p->next;
            connection_close(&p->connection);
            free(p);
            changed = true;
        }
        // Run a scheduling pass when, when changed is set (ie a queued job can start on a worker now)
        if(changed || monotime() - last_pass >= 1){
            scheduling_pass(&s);
            last_pass = monotime();
        }
        // Flush anything queued during this iteration (some dont have pollout but could still need flush)
        for(Peer *p = s.peers; p; p = p->next)
            connection_flush(&p->connection);
    }

    // Scheduler loop end
    log_line("SCHEDULER", "Shutting down; workers will terminate their active jobs on disconnect.");
    scheduler_cleanup(&s);
    close(s.listener);
    close(s.discovery);

    return 0;
}
