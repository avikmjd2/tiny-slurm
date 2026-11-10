#ifndef PROTOCOL_H
#define PROTOCOL_H

// Each Frame: big-endian Length, big-endian message type, then payload
// Every variable lenght field will have its own big endian 32 bit length

// To tell reciever how to unpack the payload
enum Message {
    M_LOGIN = 1, // Intial handshake carrying username (1-31 chars)
    M_REGISTER, // Worker Announcing capacity (cores, ram, gpus)
    M_WELCOME, // Scheduler acknowledges registration and provides unique worker ID
    M_COMMAND, // Command line string (submit, status, logs, nodes, cancel etc)
    M_RESPONSE, // Text response to queries like status, nodes or one shot logs
    M_EVENT, // Asynchronous push event sent strictly to jon owner when state changes
    M_LOG, // logs bw client and scheduler
    M_FOLLOW_END, // spec and distribution doc when a followed job ends
    M_UNFOLLOW, // Client telling scheduler user hit ctrl+c
    M_RESTORE, // Scheduler pushing checkpoint state to wroker prior to job launch
    M_ASSIGN, // Scheduler instructing worker to run the Binary 
    M_STARTED, // Worker confirms the process was forked and isolated
    M_CACHE_MISS, // Worker signaling that a referenced binary is not in cache, prompting a full file retransfer
    M_CACHE_LIST, // Worker advertising existing content hashes on disk
    M_OUTPUT, // read by worker from op.log and pushed to scheduler
    M_RESULT, // Final report sent on process termination, includes exit status 
    M_HEARTBEAT, // 2 second periodic packet with CPU load and per job telemetry 
    M_DRAIN, // Worker notifying scheduler that drain mode has begun locally 
    // Scheduler instructing worker to terminate/evict a job
    M_CANCEL,
    M_PREEMPT,
    M_MIGRATE,
    M_CHECKPOINT // worker pushing a new state file capture to scheduler
};


enum StopReason {
    STOP_NONE, // Default unset state when job finishes on its own
    STOP_CANCEL, // User requested termination via cancel
    STOP_PREEMPT, // Scheduler evicted the job for higher priority
    STOP_MIGRATE, // User requested migration
    STOP_TIMEOUT, // Wallclock execution time exceeded, worker watchdog killed process with SIGKILL
    STOP_MEMORY // For MAC when RLIMIT_AS is ignored
};

#define DISCOVERY_MAGIC "CLUSTER_V1" // ignore any datagram that isnt exactly this
#define DEFAULT_DISCOVERY_PORT 9999
#define QUEUE_CAPACITY 1024 // Upper bound for schedulers waiting queue, upon hitting, will reject with QUEUE_FULL
#define MAX_ATTEMPTS 3 // No of retrys, after this terminate as FAILED_PERMANENT
#define LOG_CAPACITY 64*1024 // We keep at most the last 64 KiB of each Jobs op in memory for logs <id>
#define MAX_CHECKPOINT (1024*1024) // 1MiB upper limit for individual job checkpoint
#define MAX_FRAME (256u * 1024u * 1024u) // 256 Mib, largest single message across wire, anything larger is corrupted peer
#define HEARTBEAT_SECONDS 2.0 // ALIVE -> SUSPECTED on 1 miss -> DEAD on 3 consecutive misses

#endif