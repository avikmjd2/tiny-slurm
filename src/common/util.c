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
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <sys/stat.h>

#ifdef __APPLE__
    #include <sys/sysctl.h>
#endif


#define REMOVE_DEPTH_LIMIT 128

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

static bool read_file_flags(const char* path, Buffer* out, size_t limit, int flags)
{
    //O_NONBLOCK opening a fifo must not hang the worker, SISERG beloiw rejects it 
    int  fd = open(path,O_RDONLY|O_CLOEXEC|O_NONBLOCK|flags);
    if(fd<0) return false;

    struct stat st;
    if(fstat(fd,&st) || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > limit)
    {
        close(fd);
        return false;
    }
    unsigned char chunk[65536];
    bool ok = true;

    for(;;)
    {
        ssize_t n = read(fd,chunk,sizeof(chunk));
        if (n < 0 && errno == EINTR)
        continue;
        if (n < 0) 
        {
             ok = false; 
             break; 
        }
        if (n == 0)
        break;
        if ((size_t)n > limit - out->len) 
        { 
            ok = false; 
            break; 
        }

        buffer_append(out,chunk,n);
    }
    close(fd);
    return ok;

}

bool read_file(const char *path, Buffer *out, size_t limit)     
{ 
    return read_file_flags(path, out, limit, 0); 
}
bool read_job_file(const char *path, Buffer *out, size_t limit) 
{ 
    return read_file_flags(path, out, limit, O_NOFOLLOW); 
}

bool write_file(const char *path, const void *data, size_t n, mode_t mode)
{
    int fd = open(path, O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_NOFOLLOW,mode);
    if (fd < 0)
    return false;
    const unsigned char *p = data;

    bool ok = true;
    while(n)
    {
        ssize_t done = write(fd,p,n);
        if(done<0 && errno == EINTR)
        continue;

        if(done<=0)
        {
            ok=false;
            break;
        }
        p+=done;
        n-=done;
    }

    if(fchmod(fd,mode)) //open()'s mode is reduced by umask; this sets it exactly
    ok=false;

    if(close(fd))
    ok=false;

    return ok;

}

bool copy_file(const char* src, const char* dst, mode_t mode)
{
    int in = open(src,O_RDONLY|O_CLOEXEC|O_NONBLOCK|O_NOFOLLOW);
    if(in<0)
    return false;

    struct stat st;
    if(fstat(in,&st) || !S_ISREG(st.st_mode))
    {
        close(in);
        return false;
    }

    int out = open(dst, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, mode);
    if (out < 0) { close(in); return false; }

    unsigned char chunk[65536];
    bool ok =true;

    while(ok)
    {
        ssize_t n = read(in,chunk,sizeof(chunk));
        if(n<0 && errno==EINTR) continue;

        if(n<=0)
        {
            ok = (n==0);
            break;
        }
        
        for(ssize_t done=0;done<n;)
        {
            ssize_t w = write(out, chunk+done, n-done);
            if (w < 0 && errno == EINTR)
            continue;
            if (w <= 0) 
            { 
                ok = false; 
                break; 
            }
            done += w;
        }

    }

    if(fchmod(out,mode))
    ok = false;

    if(close(out))
    ok=false;
    
    close(in);
    if(!ok)
    unlink(dst); //never leave a truncated executable 

    return ok;
}


static bool remove_children(int dirfd, int depth);

static bool remove_entry(int parent, const char *name, int depth)
{
    struct stat st;
    if (fstatat(parent, name, &st, AT_SYMLINK_NOFOLLOW))
    return errno == ENOENT;
    if (!S_ISDIR(st.st_mode))
    return unlinkat(parent, name, 0) == 0 || errno == ENOENT;   // files and symlinks, never followed
    if (depth >= REMOVE_DEPTH_LIMIT)
    return false;

    int fd = openat(parent, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    //fchmodat follows symlinks. Only reached on EACCES, which root never gets; in non-root dev mode the job runs as the same user, so there is nothing to escalate.
    if (fd < 0 && errno == EACCES && fchmodat(parent, name, 0700, 0) == 0)
    fd = openat(parent, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
    return false;
    fchmod(fd, 0700);
    bool ok = remove_children(fd, depth+1);   

    if (unlinkat(parent, name, AT_REMOVEDIR) != 0 && errno != ENOENT)
    ok = false;
    return ok;
}

static bool remove_children(int dirfd, int depth)
{
    DIR *dir = fdopendir(dirfd); //takes ownership of dirfd 
    if (!dir)
    {
        close(dirfd);
        return false;
    }
    bool ok = true;
    struct dirent *e;
    while ((e = readdir(dir)))
        if (strcmp(e->d_name, ".") && strcmp(e->d_name, ".."))
            if (!remove_entry(dirfd, e->d_name, depth))
                ok = false;
    closedir(dir);
    return ok;
}

bool remove_tree(const char *path)
{
    struct stat st;
    if (lstat(path, &st))
    return errno == ENOENT;
    if (!S_ISDIR(st.st_mode))
    return unlink(path) == 0 || errno == ENOENT;
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    // chmod follows symlinks, same non-root-only caveat as in remove_entry.
    if (fd < 0 && errno == EACCES && chmod(path, 0700) == 0)
    fd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);

    if (fd < 0)
    return false;

    fchmod(fd, 0700);
    bool ok = remove_children(fd, 0);
    if (rmdir(path) != 0 && errno != ENOENT)
    ok = false;
    return ok;
}

long physical_cores()
{
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    return n > 0 ? n : 1;
}

uint64_t physical_memory()
{
    #ifdef __APPLE__
        uint64_t bytes = 0;
        size_t n =sizeof(bytes);
        if (sysctlbyname("hw.memsize", &bytes, &n, NULL, 0) == 0)
        return bytes;
    #else
        long pages = sysconf(_SC_PHYS_PAGES), size = sysconf(_SC_PAGE_SIZE);
        if(pages > 0 && size >0)
        return (uint64_t)pages * (uint64_t)size;
    #endif
        return 0;

}