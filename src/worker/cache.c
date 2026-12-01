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
    (void)w;
}


bool cache_init(WorkerRuntime* w)
{
    const char* directory = getenv("OSN_CACHE_DIR");
    if(!directory || *directory)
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
