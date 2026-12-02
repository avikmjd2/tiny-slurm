#include "worker/worker.h"
#include "common/sha256.h"
#include <ctype.h>
#include<dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static bool hash_valid(const char* hash)
{
    if(strlen(hash)!=64)
    return false;

    for(int i=0;i<64;i++)
    {
        if (!((hash[i] >= '0' && hash[i] <= '9') || (hash[i] >= 'a' && hash[i] <= 'f')))
        return false;
    }

    return true;
}

CacheEntry* cache_find(WorkerRuntime* w, const char* hash)
{
    for (CacheEntry *e = w->cache; e; e = e->next)
    {
        if (!strcmp(e->hash, hash))
        return e;
    }
    return NULL;

}

//algorithm to be implemented
void cache_prune(WorkerRuntime *w)
{
    uint64_t total = 0;
    for(CacheEntry *e = w->cache;e;e=e->next)
    total+=e->size;

    bool changed = false;
    while(total>w->cache_limit)
    {
        CacheEntry **victim = NULL;
        for(CacheEntry **link = &w->cache; *link; link = &(*link)->next)
        {
            CacheEntry *e = *link;
            if (e == w->newest || e->references > 0)
            continue;
            if (!victim ||e->used<(*victim)->used)
            victim = link;

        }

        if(!victim) break;
        CacheEntry *e = *victim;

        if(unlink(e->path)&&errno!=ENOENT)
        break;

        log_line(w->tag, "Cache evicted %s (least recently used)", e->hash);
        total -= e->size;
        *victim = e->next;
        free(e);
        changed = true;
    }
    if(changed)
    cache_notify(w);
}


bool cache_init(WorkerRuntime* w)
{
    const char* directory = getenv("OSN_CACHE_DIR");
    if(!directory || !*directory)
    directory = "cache";

    if(mkdir(directory,0755) && errno!=EEXIST)
    {
        perror("cache dir");
        return false;
    }
    //get the aboslute path (not cannoical one containing of .. .)
    if(!realpath(directory,w->cache_directory))
    {
        perror("cache realpath");
        return false;
    }

    int limit = 512;
    const char* setting = getenv("OSN_CACHE_SIZE_MB");
    if (setting && !positive_int(setting, &limit))
    {
        log_line(w->tag, "ERROR: OSN_CACHE_SIZE_MB must be a positive integer.");
        return false;
    }
    w->cache_limit = (uint64_t)limit * 1048576;

    DIR* dir = opendir(w->cache_directory);
    if (!dir)
    {
        perror("cache directory");
        return false;
    }
    struct dirent *file;

    while((file = readdir(dir)))
    {
        char *dash = strrchr(file->d_name, '-');
        if (!dash || !hash_valid(dash+1) || cache_find(w, dash+1))
        continue;

        char path[PATH_MAX];
        if (snprintf(path, sizeof(path), "%s/%s", w->cache_directory, file->d_name) >= (int)sizeof(path))
        continue;

        struct stat st;

        //check if its a regular file
        if (lstat(path, &st) || !S_ISREG(st.st_mode))
        continue;

        //Lazy verification
        CacheEntry* e = xcalloc(1,sizeof(*e));
        snprintf(e->path, sizeof(e->path), "%s", path);
        snprintf(e->hash, sizeof(e->hash), "%s", dash+1);

        //store the size of the file
        e->size = (uint64_t)st.st_size;

    #ifdef __APPLE__
        e->used = (double)st.st_mtimespec.tv_sec + (double)st.st_mtimespec.tv_nsec / 1e9;
    #else
        e->used = (double)st.st_mtim.tv_sec + (double)st.st_mtim.tv_nsec / 1e9;
    #endif
        
        e->next = w->cache;
        w->cache = e;
    
    
    }
    closedir(dir);
    log_line(w->tag, "Cache: %s (limit %dMB)", w->cache_directory, limit);
    cache_prune(w);
    return true;

}


void cache_inventory(WorkerRuntime* w, Buffer* b)
{
    Buffer hashes = {0};
    uint32_t count =0;
    for(CacheEntry* e = w->cache; e; e=e->next)
    {
        if(access(e->path,R_OK)==0)
        {
            count++;
            put_text(&hashes,e->hash);
        }
    }
    put_u32(b,count);
    buffer_append(b,hashes.data,hashes.len);
    buffer_free(&hashes);
}
//tells the scheduler which executables this worker holds (sent after the cache changes)
void cache_notify(WorkerRuntime* w)
{
    if(!w->registered) return;
    Buffer b = {0};
    cache_inventory(w,&b);
    connection_send(&w->connection,M_CACHE_LIST,&b);
    buffer_free(&b);
}

void cache_free(WorkerRuntime *w)
{
    while (w->cache)
    {
        CacheEntry *e = w->cache;
        w->cache = e->next;
        free(e);
    }
}


// A program counts as used when a job starts from it. The wall clock is stored in the file's modification time too, so a restarted worker recovers the same least recently-used order.
void cache_touch(CacheEntry* entry)
{
    struct timespec now[2];
    clock_gettime(CLOCK_REALTIME, &now[0]);
    now[1] = now[0];
    entry->used = (double)now[0].tv_sec + (double)now[0].tv_nsec/1e9;
    utimensat(AT_FDCWD,entry->path,now,0);
    // touching changes the modification time on purpose, so refresh the verified stamp too
    if(entry->verified)
    cache_mark_verified(entry);
}

static struct timespec file_mtime(const struct stat *st)
{
    #ifdef __APPLE__
    return st->st_mtimespec;
    #else
    return st->st_mtim;
    #endif
}

// The file's hash was just checked: remember its size and modification time at this moment.
void cache_mark_verified(CacheEntry *entry)
{
    struct stat st;
    entry->verified = !stat(entry->path, &st);
    if(entry->verified)
    {
        entry->verified_size = st.st_size;
        entry->verified_mtime = file_mtime(&st);
    }
}

// Lazy hashing checks a file once. If someone changed it since (size or modification time differ),
// it must be hashed again before the next job uses it.
bool cache_still_verified(CacheEntry *entry)
{
    struct stat st;
    if(!entry->verified || stat(entry->path, &st))
    return false;
    struct timespec mtime = file_mtime(&st);
    return st.st_size == entry->verified_size && mtime.tv_sec == entry->verified_mtime.tv_sec &&
           mtime.tv_nsec == entry->verified_mtime.tv_nsec;
}

//verify the recived bytes and the write them atomically (tmp file+rename)
CacheEntry* cache_store(WorkerRuntime *w, const char *name, const char *hash, const void *data, size_t size)
{
    char actual[65];
    sha256_hex(data,size,actual);
    if (!hash_valid(hash) || strcmp(hash, actual))
    {
        log_line(w->tag, "ERROR: Executable hash mismatch.");
        return NULL;
    }
    CacheEntry *e = cache_find(w, hash);

    if(!e)
    {
        e = xcalloc(1,sizeof(*e));
        snprintf(e->hash, sizeof(e->hash), "%s", hash);
        const char *base = strrchr(name, '/');
        base = base ? base+1 : name;
        char safe[81];

        size_t i = 0;
        for (; base[i] && i < sizeof(safe)-1; i++)
        safe[i] = isalnum((unsigned char)base[i]) || base[i] == '.' || base[i] == '_' ? base[i] : '_';
        safe[i] = 0;

        if (!i)
        snprintf(safe, sizeof(safe), "program");
        if (snprintf(e->path, sizeof(e->path), "%s/%s-%s", w->cache_directory, safe, hash) >= (int)sizeof(e->path))
        {
            free(e);
            return NULL;
        }

        e->next = w->cache;
        w->cache = e;
    }

    char temporary[PATH_MAX];
    if (snprintf(temporary, sizeof(temporary), "%s.tmp.%ld", e->path, (long)getpid())>=(int)sizeof(temporary))
    return NULL;
    if (!write_file(temporary, data, size, 0555) || rename(temporary, e->path))
    {
        unlink(temporary);
        return NULL;
    }
    e->size = size;
    e->verified = true; //we just hashed exactly these bytes
    cache_touch(e);
    w->newest = e; // the program just stored is never evicted 
    log_line(w->tag, "Cache stored %s (%zu bytes)", hash, size);
    cache_prune(w);
    cache_notify(w);
    return e;

}


// Drop an entry and delete its file (for a missing or corrupt cached program).
//Does nothing if a running job still uses it.
void cache_forget(WorkerRuntime *w, CacheEntry *entry)
{
    if (entry->references > 0)
    return;
    for (CacheEntry **link = &w->cache; *link; link = &(*link)->next)
        if (*link == entry)
        {
            *link = entry->next;
            break;
        }
    if (w->newest == entry)
    w->newest = NULL;

    unlink(entry->path);
    free(entry);
    cache_notify(w);
}
