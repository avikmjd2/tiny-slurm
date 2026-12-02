# Distributed Compute Cluster

A C implementation of the OSN course project. The scheduler accepts jobs and places them on workers. Workers execute jobs in separate processes and report output, resource usage, and checkpoints. Clients submit jobs and monitor them from an interactive prompt.

## Build and run

Build from this directory with a C11 compiler and Make. The source includes Linux and macOS implementations of the OS-specific worker operations.

```sh
make
```

This builds `scheduler`, `worker`, and `client` in the current directory.

| Program | Invocation |
| --- | --- |
| Scheduler | `./scheduler <port> <FIFO\|PRIORITY> [-discovery-port <port>]` |
| Worker | `./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]` |
| Client | `./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]` |

Start the following in three terminals from this directory.

```sh
# Terminal 1
./scheduler 8080 PRIORITY -discovery-port 19099
```

```sh
# Terminal 2
OSN_CACHE_DIR=./cache-1 ./worker 127.0.0.1 8080 -cores 1 -ram 256 -discovery-port 19099
```

```sh
# Terminal 3
./client 127.0.0.1 8080 -user demo -discovery-port 19099
```

For the privilege-dropping path used in grading, run the worker with `sudo env OSN_CACHE_DIR=./cache-1 ./worker 127.0.0.1 8080 -cores 1 -ram 256 -discovery-port 19099` in terminal 2. Use a separate cache folder if you switch between root and non-root workers.

Workers and clients try IPv4 UDP discovery first, including a loopback probe for single-machine runs. By default they use UDP port 9999. They wait up to two seconds per attempt, up to three times. A valid reply takes precedence, and the optional TCP fallback is used when discovery gets no reply. On a shared LAN, use the same dedicated discovery port for your scheduler, workers, and clients. For a remote worker, replace `127.0.0.1` with the scheduler's LAN address. Each worker clamps advertised cores and RAM to the host's reported capacity and logs any clamp. GPU capacity defaults to zero.

## Client commands

At the `client>` prompt, try this on a fresh scheduler.

```text
nodes
submit ls -cores 1 -ram 64 -time 5 -prio 2
status 1
logs 1
```

Use the ID returned by `submit` in subsequent commands. Run `logs` again after the completion event if you queried before the job produced output.

| Command | Behavior |
| --- | --- |
| `nodes` | Lists workers, states, free and total cores/RAM/GPUs, running jobs, and CPU load. |
| `submit <executable> <flags>` | Submits a job or registers a recurring template with `-every`. |
| `status <job_id>` | Shows owner, state, worker, requested resources, attempt count, telemetry, diagnosis, dependencies, and latest checkpoint metadata. |
| `logs <job_id> [-f]` | Prints the retained output. With `-f`, continues streaming until the job reaches a terminal state or the client receives Ctrl+C. |
| `cancel <job_id>` | Cancels a queued or waiting job immediately. For a running job, requests that the worker kill and reap it. |
| `migrate <job_id>` | Requests that a running job stop and requeue with its latest saved checkpoint. |
| `crons` | Lists recurring templates, including interval, run count, owner, command, and state. |
| `cancel-cron <template_id>` | Stops future copies of that template. Existing copies continue. |
| `exit` or `quit` | Exits the local client. |

| Submit flag | Value and behavior |
| --- | --- |
| `-cores <num>` | Required. Positive number of cores to account for on the chosen worker. |
| `-ram <MB>` | Required. Positive memory request and runtime limit. |
| `-time <sec>` | Required. Positive wall-clock limit per run. |
| `-prio <1-3>` | Required. Priority 1 is highest. |
| `-gpu <num>` | Optional. Nonnegative GPU count, default 0. |
| `-depends-on <list>` | Optional. Comma-separated existing job IDs and group references, for example `1,g3`. |
| `-group <id>` | Optional. Positive group ID. |
| `-preemptible` | Optional. Allows the scheduler to stop and requeue this job to make room for urgent work. |
| `-every <sec>` | Optional. Positive recurrence interval in seconds. Incompatible with `-depends-on`. Other submit flags apply to every copy. |

Login accepts 1–31 letters, digits, underscores, hyphens, or periods. The client prompts if a valid name was omitted and reuses the accepted name after reconnecting. Job transitions and affected-worker warnings go to connected sessions using the submitting username. Output is retrieved through `logs`. Each client connection can follow one job at a time and can resubscribe after reconnecting.

## Scheduler and worker behavior

### Scheduling and job states

The scheduler uses a single `poll()` event loop for TCP peers, UDP discovery, timers, and scheduling. Nonblocking sockets and per-connection buffers handle partial reads and writes. The loop services client queries alongside worker traffic and runs scheduling passes on incoming messages, disconnects, or after one second without a pass. Artifact reads and hashing run synchronously during submission.

New ordinary submissions receive `QUEUE_FULL` when there are 1,024 `QUEUED` or `WAITING` jobs. Jobs requeued internally can exceed this admission limit. A dependent job starts `WAITING`. It becomes `QUEUED` after all prerequisites complete successfully. A failed, permanently failed, or cancelled prerequisite causes cancellation to cascade through its dependents. A group reference expands to its current member IDs at submission time. Unknown references are rejected.

For each scheduling pass:

1. Order `QUEUED` jobs by submission ID in FIFO mode. In PRIORITY mode, order by effective priority, then submission ID. Every 10 seconds in the queue improves priority by one level, down to 1. Requeueing starts a new aging period.
2. Skip a preempted job while the urgent job it made room for is still waiting to start. Skip a user holding strictly more than half of the cluster's cores when another user at or below half has a queued job. Cores from suspected or actively draining workers count in the total. Dead workers and workers that have finished draining are excluded.
3. Find connected `ALIVE` workers with sufficient free cores, RAM, and GPUs. For a migrated job, exclude its previous worker if another worker fits.
4. Prefer an idle worker, then a cached executable within the same idle/busy category, then lower reported CPU load. When reported loads are equal, prefer fewer running jobs, then lower worker ID. Workers report CPU load in hundredths of a percentage point.
5. If no worker fits, try preemption for priority 1 work. PRIORITY uses effective priority here, including aging. FIFO uses the submitted priority. FIFO stops the pass at an unmatched job, while PRIORITY checks later jobs.

Preemption chooses eligible victims on one worker, lowest submitted priority first and newest first within a priority. It stops just enough victims in that order to fit the urgent job. Across feasible worker plans, the scheduler first prefers to spare higher-priority victims, then kill fewer jobs, free fewer cores, and use a lower worker ID. Victims return to the queue without using a fault attempt. They remain held until the urgent job confirms launch or reaches a terminal state.

A dispatched job becomes `RUNNING` and holds its requested capacity until it finishes or is requeued. The worker reports the PID after launch. Terminal states are `COMPLETED`, `FAILED`, `CANCELLED`, and `FAILED_PERMANENT`. The scheduler and workers write timestamped state transitions, discovery outcomes, and placement decisions to stdout through the shared `log_line()` helper.

### Heartbeats, failure recovery, and draining

Workers send heartbeats approximately every two seconds. They include machine CPU load and live per-job resident memory, page faults, and CPU time. On Linux, the worker samples `/proc` and smooths CPU busy percentage between heartbeats. Its initial reading and the macOS CPU load use the normalized one-minute load average. Per-job telemetry samples the job's process group using `/proc` on Linux or `libproc` on macOS. Final reports include peak memory and exit diagnosis.

The scheduler marks a silent worker `SUSPECTED` after about 2.3 seconds and `DEAD` after about 6.3 seconds. A heartbeat received while suspected restores its previous operating state. On death, a running job passes through `LOST` and is requeued with its latest checkpoint when available. The third lost attempt ends in `FAILED_PERMANENT`. An ordinary program failure ends in `FAILED`. Each dispatch has a new generation, and the scheduler applies reports only to the current generation on the assigned worker.

A worker that detects a connection loss kills and reaps its jobs before discovering and registering again with a new ID. A client reconnects using the same username. To leave gracefully, type `drain` in the worker terminal or press Ctrl+C once. The worker enters `DRAINING`, keeps sending heartbeats, finishes assigned jobs, flushes final reports, and exits. A clean departure disappears from `nodes` without job recovery.

### Execution, limits, and streamed output

The worker creates `/tmp/osn_job_<id>`, using a unique suffix if that path is occupied. It copies a transferred executable into the directory, forks a child in its own process group, and launches with `execvp()`. The child's stdin comes from `/dev/null` and its stdout and stderr go to the same `output.log`. With root privileges, the worker makes writable job paths accessible to `nobody`, clears supplementary groups, and drops GID and UID before execution. Without root it logs a warning and runs jobs as the worker's user.

The worker applies `RLIMIT_CPU` and independently kills jobs that exceed their wall-clock deadline. Both platforms sample resident memory against the requested RAM limit. Linux additionally applies `RLIMIT_AS` at the requested RAM plus 64 MiB of address-space headroom, subject to the inherited hard limit. Root-run jobs share a default `RLIMIT_NPROC` budget of 64 for the `nobody` account. Non-root workers add 64 to the existing task count for their user, subject to the inherited hard limit. Core dumps are disabled and `RLIMIT_FSIZE` caps each file the job writes at 64 MiB.

Cancellation and preemption send SIGKILL to the job process group. The worker reaps the child, streams remaining output, reports the result, and removes the job directory. Diagnoses include launch errors, nonzero exits, common fatal signals, timeouts, and resource-limit stops. Output is sent incrementally on worker loop ticks. The scheduler keeps the latest 64 KiB per job and sends new bytes to followers as they arrive. Jobs that use buffered stdout should flush when they want output to appear live.

### Recurring jobs and executable caching

Cron templates have a separate ID sequence beginning at 1. The first copy is due immediately, and subsequent copies are due at fixed intervals even if earlier runs overlap. When the queue is full, an overdue copy waits for space. Each copy has a new job ID and inherits the template's executable snapshot, user, and flags.

The scheduler takes a snapshot of each readable executable path at submission and indexes the bytes by SHA-256. The worker receives the full executable on a cache miss and only the hash reference on a hit. Workers verify transferred bytes and store cache entries as `<basename>-<sha256>`. They scan their caches on startup, advertise the inventory when registering, and report changes after storage or eviction. A missing or invalid cached copy can trigger retransmission within the same attempt.

| Worker environment variable | Default | Effect |
| --- | --- | --- |
| `OSN_CACHE_DIR` | `cache` in the worker's starting directory | Location for persistent executable copies. Use a dedicated directory for each worker. |
| `OSN_CACHE_SIZE_MB` | `512` | Positive cache size target in MiB. |

Least-recently-used eviction uses job starts to update recency and preserves entries in use and the most recently stored entry. The cache can exceed its size target while those entries are protected.

### Checkpoints and migration

Each job gets `OSN_CHECKPOINT_DIR`. A checkpoint-aware job reads `$OSN_CHECKPOINT_DIR/state` at startup and publishes updates by writing a temporary file in the same directory and renaming it to `state`. The worker checks for changes on runner ticks and before sending its final result. It uploads regular files up to 1 MiB. The scheduler retains the latest checkpoint in memory and shows its number, size, and age in `status`.

`migrate` sends SIGTERM to the process group and allows up to two seconds for it to exit before SIGKILL. A job can handle SIGTERM to save one final checkpoint. The same job ID goes back to the queue without using a fault attempt. For migration, preemption, or fault recovery, the scheduler sends the saved checkpoint before the assignment and the new worker restores it before launch. A job without a usable checkpoint starts from the beginning.

## Assumptions and limits

- Use a trusted course network and trusted workloads. Login identifies a username without a password or encryption. Duplicate names share event delivery and quota accounting. Any logged-in client can issue supported job and cron commands by ID.
- Clients submitting files and the scheduler need access to the same paths. Submit an absolute path when working directories differ, especially for quoted paths containing spaces. A bare name like `ls` resolves through the worker's `PATH`. An executable path must already exist as a regular executable file on the scheduler. A path whose bytes cannot be read or exceed the transfer limit falls back to execution by path on the worker. The TCP payload limit is 256 MiB, with 8 KiB reserved from that limit when reading an artifact.
- The job interface passes an executable with no command-line arguments. Put arguments or shell logic in an executable script. Transferred binaries must match the worker's OS and CPU architecture. Scripts need the appropriate interpreter on the worker. Libraries and auxiliary files must already be available there.
- Isolation relies on the working directory, process group, UID/GID drop, and resource limits. Jobs retain access to files allowed by their OS account. CPU cores and GPUs are scheduling counters. Wall-clock limits apply separately on each dispatch, and sampled RSS enforcement can miss brief spikes.
- Normal worker shutdown and disconnect handling terminate active process groups. If the worker is killed outright, Linux requests a parent-death signal for the direct child. Descendants can survive a forced worker death, and the macOS implementation relies on orderly worker shutdown for process-group cleanup.
- Scheduler jobs, history, cron templates, logs, and checkpoints are in memory. Restarting the scheduler resets those records and the ID counters. Worker caches persist on disk. Logs retain the available tail across redispatches of the same job.
- A cache directory must be writable by its worker. Job RAM and cache sizes written as MB in the interfaces are calculated in units of 1,048,576 bytes.

## Reproduce a checkpoint migration

Start a second worker in another terminal before submitting the job. Use the same scheduler and a different cache directory.

```sh
OSN_CACHE_DIR=./cache-2 ./worker 127.0.0.1 8080 -cores 1 -ram 256 -discovery-port 19099
```

Create this demo script in the client and scheduler's shared directory.

```sh
cat > demo-job.sh <<'JOB'
#!/bin/sh
state="$OSN_CHECKPOINT_DIR/state"
i=0
[ ! -f "$state" ] || read -r i < "$state"

while [ "$i" -lt 20 ]; do
    i=$((i + 1))
    printf 'step %s\n' "$i"
    printf '%s\n' "$i" > "$state.tmp" && mv "$state.tmp" "$state" || exit 1
    sleep 1
done
JOB
chmod +x demo-job.sh
```

1. Run `submit ./demo-job.sh -cores 1 -ram 64 -time 45 -prio 2` in the client. Use the returned ID in place of `<id>`.
2. Run `logs <id> -f` and wait for a few steps. Press Ctrl+C to return to the prompt and run `status <id>` to check that a checkpoint has arrived.
3. While the job is still running, run `migrate <id>` and then `logs <id> -f`. Look for the new worker ID and continued progress under the same job ID. The follow first replays retained output, then streams new steps.
4. To check fault recovery, submit the script again and stop its assigned worker with SIGTERM after the first checkpoint arrives. Watch for `SUSPECTED`, `DEAD`, and a retry on the remaining worker. For a graceful exit test, type `drain` during a separate run and check that the worker completes its current job before leaving.

For a cache check, submit the same executable path twice, waiting for the first job to finish. Look for a full transfer followed by a cache hit in the scheduler log. With one worker, deleting that cached file between submissions should instead produce a cache miss and retransmission. To try a recurring job, run `submit ls -cores 1 -ram 64 -time 5 -prio 2 -every 10`, observe `crons`, and stop future copies with `cancel-cron <template_id>`.

For a scheduling check, use a single one-core worker. Submit a two-core priority 2 job followed by a one-core priority 2 job. FIFO leaves both queued until the head job is cancelled or a worker can take it. PRIORITY can run the one-core job. To check preemption in PRIORITY mode, start the demo script as a one-core job with `-prio 3 -preemptible`, then submit a one-core `ls` job with `-prio 1`. The demo job should requeue and resume from its latest saved checkpoint after the urgent job starts.

## Source map and wire format

| Location | Responsibility |
| --- | --- |
| `src/client/main.c` | Login, command input, asynchronous responses, log following, and reconnects. |
| `src/scheduler/` | Event loop and peer messages (`main.c`), commands (`commands.c`), state and artifacts (`model.c`), placement and timers (`schedule.c`). |
| `src/worker/` | Registration and controls (`main.c`), execution and checkpoints (`runner.c`), executable cache (`cache.c`), and platform telemetry (`telemetry.c`). |
| `src/common/` | TCP and UDP helpers, frame serialization, message types, file helpers, and SHA-256. |

UDP discovery uses the request `CLUSTER_V1` and reply `CLUSTER_V1 <tcp_port>`. The client or worker takes the scheduler's IPv4 address from the reply's source. Each TCP frame is a 32-bit payload length, a 32-bit message type, and the payload. Integers use network byte order, and strings and blobs carry a 32-bit byte length. `M_LOGIN` and `M_REGISTER` identify the peer's role. Job messages between scheduler and worker carry the job ID and dispatch generation. See [protocol.h](src/common/protocol.h) for message types and bounds.
