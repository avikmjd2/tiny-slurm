#include "worker/worker.h"
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t drain_requested, exit_requested;

static void on_signal(int number)
{
    if(number == SIGINT)
    drain_requested = 1; //ctrl_c
    else
    exit_requested = 1; //sigterm = exit now
}

static bool parse_options(WorkerRuntime *w, int argc, char **argv)
{
    int i = 1;
    unsigned seen = 0;
    if (i<argc && argv[i][0] != '-')
    {
        if (i+1 >= argc || strlen(argv[i]) >= sizeof(w->fallback_ip) || !positive_int(argv[i+1], &w->fallback_port) || w->fallback_port > 65535)
        return false;
        snprintf(w->fallback_ip, sizeof(w->fallback_ip), "%s", argv[i]);
        i += 2;
    }
    for (; i < argc; i += 2)
    {
        int *value;
        unsigned bit;
        if (!strcmp(argv[i], "-cores"))
        { 
            value = &w->cores;          
            bit = 1; 
        }
        else if(!strcmp(argv[i], "-ram"))
        { 
            value = &w->ram;            
            bit = 2; 
        }
        else if(!strcmp(argv[i], "-gpu"))            
        { 
            value = &w->gpu;            
            bit = 4; 
        }
        else if(!strcmp(argv[i], "-discovery-port")) 
        { 
            value = &w->discovery_port; 
            bit = 8; 
        }
        else
        return false;

        if ((seen & bit) || i+1 >= argc||!(bit == 4 ? nonnegative_int(argv[i+1], value) : positive_int(argv[i+1], value)))
        return false;

        seen |= bit;
    }
    return (seen & 3) == 3 && w->discovery_port <= 65535;
}

int main(int argc, char **argv)
{
    WorkerRuntime w = {.connection.fd = -1, .discovery_port = DEFAULT_DISCOVERY_PORT};
    snprintf(w.tag, sizeof(w.tag), "WORKER");
    if (!parse_options(&w, argc, argv))
    {
        fprintf(stderr, "Usage: ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> " "[-gpu <num>] [-discovery-port <port>]\n");
        return 1;
    }
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    long real_cores = physical_cores();
    uint64_t real_ram = physical_memory()/1048576;
    if (w.cores>real_cores)
    {
        log_line(w.tag, "WARNING: Clamping cores from %d to %ld (physical capacity).", w.cores, real_cores);
        w.cores = (int)real_cores;
    }
    if (real_ram && (uint64_t)w.ram > real_ram)
    {
        log_line(w.tag, "WARNING: Clamping RAM from %dMB to %lluMB (physical capacity).", w.ram, (unsigned long long)real_ram);
        w.ram = (int)real_ram;
    }

    w.root = geteuid()==0;
    if (w.root)
    {
        struct passwd *nobody = getpwnam("nobody");
        if (!nobody || nobody->pw_uid == 0)
        {
            log_line(w.tag, "ERROR: No unprivileged nobody account; refusing to run jobs as root.");
            return 1;
        }
        w.job_uid = nobody->pw_uid;
        w.job_gid = nobody->pw_gid;
    }
    else
    log_line(w.tag, "WARNING: Worker is not root; jobs run without privilege-dropping or chown. " "Use sudo for isolation.");

    
    log_line(w.tag, "Capacity: %d cores, %dMB RAM, %d GPU.", w.cores, w.ram, w.gpu);
    (void)drain_requested;
    (void)exit_requested;
    return 0;
}
