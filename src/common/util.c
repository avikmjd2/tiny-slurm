#include <common/util.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

double monotime()
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC,&ts);
    return ts.tv_sec+ts.tv_nsec/1e9;
}

void log_line(const char *tag, const char *format, ...) 
{
    char line[1024];
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);

    int n = (int)strftime(line, sizeof(line), "[%H:%M:%S] ", &tm);
    n += snprintf(line + n, sizeof(line) - n, "[%s] ", tag);

    va_list args;
    va_start(args, format);
    n += vsnprintf(line + n, sizeof(line) - n, format, args);
    va_end(args);

    if (n>(int)sizeof(line)-2)
    n = sizeof(line) - 2;     
    line[n++] = '\n';

    for (int done = 0; done < n;) 
    {
        ssize_t w = write(STDOUT_FILENO, line + done, n - done);
        if (w <= 0)
            break;
        done += (int)w;
    }
}

void *xcalloc(size_t n, size_t size)
{
    void *p = calloc(n,size);
    if (!p) 
    {
        perror("calloc");
        exit(1);
    }
    return p;
}

