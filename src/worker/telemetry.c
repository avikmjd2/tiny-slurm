#include "worker/worker.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#else
#include <dirent.h>

typedef struct
{
    pid_t group;
    uint64_t faults, child_faults, ticks, child_ticks, pages;
} ProcStat;

static bool read_process_stat(const char* name, ProcStat *out)
{
    char path[64], text[4096];
    snprintf(path, sizeof(path), "/proc/%s/stat", name);
    FILE* file = fopen(path,"r");
    if (!file) return false;
    char *line = fgets(text, sizeof(text), file);
    fclose(file);
    
    if(!line ) return false;
    //comm is parenthesized and may itself contain spaces and ')'.
    char *end = strrchr(text, ')');
    if (!end || end[1] != ' ')
    return false;

    memset(out,0,sizeof(*out));
    uint64_t minor = 0, major = 0, child_minor = 0, child_major = 0, user = 0, system = 0;
    long long child_user = 0, child_system = 0, pages = 0;
    char *save = NULL, *token = strtok_r(end+2, " ", &save);

    for(int field = 3;token && field<=24;field++,token=strtok_r(NULL," ",&save))
    {
        switch (field)
        {
            case 5:  out->group = (pid_t)atoi(token); break;
            case 10: minor = strtoull(token, NULL, 10); break;
            case 11: child_minor = strtoull(token, NULL, 10); break;
            case 12: major = strtoull(token, NULL, 10); break;
            case 13: child_major = strtoull(token, NULL, 10); break;
            case 14: user = strtoull(token, NULL, 10); break;
            case 15: system = strtoull(token, NULL, 10); break;
            case 16: child_user = strtoll(token, NULL, 10); break;
            case 17: child_system = strtoll(token, NULL, 10); break;
            case 24: pages = strtoll(token, NULL, 10); break;
            default: break;
        }

    }

    out->faults = minor + major;
    out->child_faults = child_minor + child_major;
    out->ticks = user + system;
    out->child_ticks = (uint64_t)(child_user > 0 ? child_user : 0) + (uint64_t)(child_system > 0 ? child_system : 0);
    out->pages = pages > 0?(uint64_t)pages:0;
    return true;
}
#endif


void read_telemetry(Run* run)
{
    if(run->pid <=0 || run->reaped)
    return ;
    #ifdef __APPLE__
    pid_t pids[1024];
    int bytes = proc_listpids(PROC_PGRP_ONLY, (uint32_t)run->pid, pids, sizeof(pids));
    if (bytes <= 0)
        return;
    uint64_t ram = 0, faults = 0, nanoseconds = 0;
    for (int i = 0; i < bytes / (int)sizeof(pid_t); i++)
    {
        struct proc_taskinfo info;
        if (pids[i] > 0 &&
            proc_pidinfo(pids[i], PROC_PIDTASKINFO, 0, &info, sizeof(info)) == sizeof(info))
        {
            ram += info.pti_resident_size;
            faults += info.pti_faults;
            nanoseconds += info.pti_total_user + info.pti_total_system;
        }
    }
    run->ram = ram;
    run->faults = faults;
    run->cpu_ms = nanoseconds / 1000000;
    #else
    DIR* dir = opendir("/proc");
    if(!dir) return;

    uint64_t pages = 0, faults= 0, ticks = 0;
    bool found = false;
    struct dirent* entry;
    while((entry = readdir(dir)))
    {
        if (entry->d_name[0] < '1' || entry->d_name[0] > '9')
        continue;

        ProcStat stat;
        if (!read_process_stat(entry->d_name, &stat) || stat.group != run->pid)
        continue;

        found = true;
        pages += stat.pages;
        faults += stat.faults;
        ticks += stat.ticks;

        if((pid_t)atoi(entry->d_name)==run->pid)
        {
            faults += stat.child_faults;
            ticks+=stat.child_ticks;
        }
    }

    closedir(dir);
    if (!found)
    return;
    long page_size = sysconf(_SC_PAGESIZE), clock = sysconf(_SC_CLK_TCK);
    run->ram = pages * (uint64_t)(page_size > 0 ? page_size : 4096);
    run->faults = faults;
    if (clock > 0)
    run->cpu_ms = ticks * 1000 / (uint64_t)clock;

    #endif
    if (run->ram > run->peak_ram) run->peak_ram = run->ram;

}

#ifdef __linux__
// Whole machine CPU busy percentage since the previous call, read from /proc/stat.
// Returns -1 when it can't tell yet (first call, or the file can't be read).
static double cpu_busy_percent()
{
    static unsigned long long last_total, last_idle;
    static bool have_last;
    FILE* file = fopen("/proc/stat","r");
    if(!file) return -1;

    // first line: cpu user nice system idle iowait irq softirq steal (in clock ticks, all CPUs together)
    unsigned long long user, nice, system, idle, iowait, irq, softirq, steal;
    int got = fscanf(file, "cpu %llu %llu %llu %llu %llu %llu %llu %llu", &user, &nice, &system, &idle, &iowait, &irq, &softirq, &steal);
    fclose(file);
    if(got!=8) return -1;

    unsigned long long total = user + nice + system + idle + iowait + irq + softirq + steal;
    unsigned long long idle_all = idle + iowait; // waiting for disk counts as idle: the CPU itself is free
    double busy =-1;
    if (have_last && total > last_total && idle_all >= last_idle)
    {
        unsigned long long elapsed = total - last_total, rested = idle_all - last_idle;
        busy = rested >= elapsed ? 0 : 100.0 * (double)(elapsed-rested) / (double)elapsed;
    }
    last_total = total;
    last_idle = idle_all;
    have_last = true;
    return busy;
}
#endif


void send_heartbeat(WorkerRuntime *w)
{
    // double load = 0;
    // //get the average number of processes thatw ere running in the last 1 min
    // if(getloadavg(&load,1)<1)
    // load = 0;

    // double cpu = load/(double)physical_cores() * 100;

    static double smoothed = -1;
    double cpu = -1;
    #ifdef __linux__
    double sample = cpu_busy_percent();
    if (sample >= 0)
    cpu = smoothed = smoothed < 0 ? sample : 0.5 * sample + 0.5 * smoothed;
    #endif

    // first heartbeat, macOS, or /proc/stat unreadable: the 1-minute load average as before
    if (cpu < 0)
    {
        double load = 0;
        if(getloadavg(&load,1)<1)
        load = 0;
        cpu = load/(double)physical_cores() * 100;
    }

    if(cpu>100)
    cpu = 100;
    if(cpu<0)
    cpu = 0;
    Buffer b = {0};
    put_u32(&b, (uint32_t)w->id);
    put_u32(&b, (uint32_t)(cpu * 100));
    put_u32(&b, (uint32_t)active_runs(w));

    for(Run* run = w->runs;run;run=run->next)
    {
        if (run->finished || !run->assigned)
        continue;

        read_telemetry(run);
        put_u32(&b, (uint32_t)run->id);
        put_u32(&b, (uint32_t)run->generation);
        put_u64(&b, run->ram);
        put_u64(&b, run->faults);
        put_u64(&b, run->cpu_ms);
    }

    connection_send(&w->connection,M_HEARTBEAT,&b);
    buffer_free(&b);
}
