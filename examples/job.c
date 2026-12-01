// A cooperative job: prints progress and saves a checkpoint after every step.
// Set OSN_EXAMPLE_STEPS and OSN_EXAMPLE_DELAY_MS in the worker's environment to tune it.
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t stop;

static void terminate(int number)
{
    (void)number;
    stop = 1;
}

int main(void)
{
    setvbuf(stdout, NULL, _IONBF, 0);
    signal(SIGTERM, terminate);

    const char *directory = getenv("OSN_CHECKPOINT_DIR");
    if (!directory)
    {
        fputs("Missing OSN_CHECKPOINT_DIR\n", stderr);
        return 1;
    }

    char state[4096], temporary[4096];
    snprintf(state, sizeof(state), "%s/state", directory);
    snprintf(temporary, sizeof(temporary), "%s/state.tmp", directory);

    int next = 0;
    FILE *file = fopen(state, "r");
    if (file)
    {
        if (fscanf(file, "%d", &next) != 1)
            next = 0;
        fclose(file);
    }
    printf("resuming from step %d\n", next);

    const char *steps_env = getenv("OSN_EXAMPLE_STEPS");
    const char *delay_env = getenv("OSN_EXAMPLE_DELAY_MS");
    int steps = steps_env ? atoi(steps_env) : 20;
    int delay = delay_env ? atoi(delay_env) : 500;

    while (next < steps)
    {
        printf("step %d\n", next);
        next++;

        // write to a temporary file, then rename: the worker never sees half a checkpoint
        file = fopen(temporary, "w");
        if (!file)
        {
            perror("checkpoint");
            return 2;
        }
        fprintf(file, "%d\n", next);
        if (fclose(file) || rename(temporary, state))
        {
            perror("checkpoint rename");
            return 2;
        }

        if (stop)
            break;
        struct timespec pause = {.tv_sec = delay / 1000, .tv_nsec = (delay % 1000) * 1000000L};
        nanosleep(&pause, NULL);
    }

    if (stop)
    puts("final checkpoint saved for migration");
    else
    puts("all steps completed");
    return 0;
}