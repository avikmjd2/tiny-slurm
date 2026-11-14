# ?= Means assign this value for compiler command only if isnt defined, so we can set like make CC=clang 
CC ?= cc
# Options
CPPFLAGS += -D_DEFAULT_SOURCE -D_DARWIN_C_SOURCE -D_POSIX_C_SOURCE=200809L -Isrc
CFLAGS ?= -std=c11 -O2 -g
CFLAGS += -Wall -Wextra -Wpedantic
LDLIBS += -lm # Math Library
JOB_CFLAGS = -std=c11 -O2 -g -Wall -Wextra -Wpedantic
# sources specific to each program
COMMON = src/common/buffer.c src/common/net.c src/common/util.c src/common/sha256.c
SCHEDULER = src/scheduler/main.c src/scheduler/model.c src/scheduler/commands.c src/scheduler/schedule.c
WORKER = src/worker/main.c src/worker/cache.c src/worker/runner.c src/worker/telemetry.c

.PHONY: all clean test test-ipc test-network sanitize
all: scheduler worker client examples/job
scheduler: $(COMMON) $(SCHEDULER) $(wildcard src/common/*.h src/scheduler/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(COMMON) $(SCHEDULER) $(LDFLAGS) $(LDLIBS) -o $@
worker: $(COMMON) $(WORKER) $(wildcard src/common/*.h src/worker/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(COMMON) $(WORKER) $(LDFLAGS) $(LDLIBS) -o $@
client: $(COMMON) src/client/main.c $(wildcard src/common/*.h)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(COMMON) src/client/main.c $(LDFLAGS) $(LDLIBS) -o $@
examples/job: examples/job.c
	$(CC) $(CPPFLAGS) $(JOB_CFLAGS) $< -o $@
clean:
	rm -f scheduler worker client examples/job tests/acceptance tests/job_fixture
	rm -rf .build