#include "common/util.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
#include <stdbool.h>
#include <limits.h>
#include <ctype.h>
#include <string.h>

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

    if (n > (int)sizeof(line)-2)          
    n = (int)sizeof(line)-2;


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

bool nonnegative_int(const char *s, int *out) 
{
    if (!s || !*s)
    return false;
    long long n = 0;
    for (; *s; s++) 
    {
        if (*s <'0'||*s>'9')
        return false;
        n = n*10 +(*s -'0');
        if (n > INT_MAX)
        return false;
    }
    *out = (int)n;
    return true;
}

bool positive_int(const char *s, int *out) 
{
    int n;
    if (!nonnegative_int(s, &n) || n == 0)
        return false;
    *out = n;
    return true;
}

bool username_valid(const char *s)
{
    size_t n = strlen(s);
    if (n<1 || n>31)
    return false;
    for (; *s; s++)
    {
        bool ok = (*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') ||
                  (*s >= '0' && *s <= '9') || *s == '_' || *s == '-' || *s == '.';
        if (!ok)
        return false;
    }
    return true;
}

int split_command(char *s, char **words, int max_words)
{
    int count = 0;
    char *read = s, *write = s;
    while (*read)
    {
        while (isspace((unsigned char)*read)) read++;
        if (!*read) break;

        if (count == max_words) return -1;

        words[count++] = write;
        char quote = 0;
        while (*read)
        {
            char c = *read++;
            if (quote)
            {
                if (c == quote)
                    quote = 0;
                else if (c == '\\' && quote == '"' && *read)
                    *write++ = *read++;
                else
                    *write++ = c;
            }
            else if (c == '\'' || c == '"') quote = c;

            else if (isspace((unsigned char)c)) break;

            else if (c == '\\' && *read) *write++ = *read++;

            else *write++ = c;
        }
        if (quote)
         return -1;
        *write++ = 0;
    }
    return count;
}

