#include "common/buffer.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <limits.h>

// put: number -> big endian wire bytes
// get: big endian wire bytes -> number

// Free the array and zero the struct, so can reuse
void buffer_free(Buffer *b){
    free(b->data);
    memset(b, 0, sizeof(*b));
}

// Adds n bytes to the end, grows if needed 
void buffer_append(Buffer *b, const void *data, size_t n){
    if(n == 0) return;

    // overflow check on b->len+n
    if(n > SIZE_MAX-b->len) abort();

    size_t need = b->len+n;
        
    if(need > b->cap){
        // Start at 256 and then double
        size_t cap = b->cap?b->cap: 256;
        while(cap < need)
            cap = (cap > SIZE_MAX/2)?need:cap*2;

        void *p = realloc(b->data, cap);
        if(!p){
            perror("realloc");
            exit(EXIT_FAILURE);
        }
        b->data = p;
        b->cap = cap;
    }
    memcpy(b->data+b->len, data, n);
    b->len += n;
}

// 0x12345678, 4 bytes 12 34 56 78, 12 is most significant byte
// In big => 12 34 56 78 MSB first
// in little =>  78 56 34 12 LSB first

// Writes a 32 bit integer in big endian (network order) byte by bytes
// Avoids htonl and platform differences
void put_u32(Buffer *b, uint32_t n) {
    unsigned char p[4] = {n >> 24, n >> 16, n >> 8, n};
    buffer_append(b, p, 4);
}

// Writes a 64 bit integer, do two put_32 with high half first
void put_u64(Buffer *b, uint64_t n){
    put_u32(b, n >> 32);
    put_u32(b, (uint32_t)n);
}

// Writes [u32_length][bytes], length prefix for variable sized data
void put_blob(Buffer *b, const void *data, size_t n){
    if(n > UINT32_MAX) abort();

    put_u32(b, (uint32_t)n);
    buffer_append(b, data, n);
}

// Wrapper for put_blob
void put_text(Buffer *b, const char *s){
    put_blob(b, s, strlen(s));
}

// Decode everything network to 
uint32_t get_u32(Buffer *b){
    if(b->bad || b->pos > b->len || b->len-b->pos < 4){
        b->bad = true;
        return 0;
    }
    const unsigned char *p = b->data+b->pos;
    b->pos+=4;
    uint32_t n = ((uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 | (uint32_t)p[2] << 8 | p[3]);
    return n; 
}

uint64_t get_u64(Buffer *b){
    uint64_t hi = (uint64_t)get_u32(b);
    uint64_t lo = (uint64_t)get_u32(b);
    return (hi << 32) | lo;
}

const unsigned char *get_blob(Buffer *b, size_t *n){
    *n = get_u32(b);
    if(b->bad || *n > b->len-b->pos){
        b->bad = true;
        *n = 0;
        return NULL;
    }
    const unsigned char *p = b->data+b->pos;
    b->pos+=*n;
    return p;
}

void get_text(Buffer *b, char *out, size_t capacity){
    size_t n;
    const unsigned char *p = get_blob(b, &n);
    if(b->bad || n >= capacity || (n && memchr(p, 0, n))){
        b->bad = true;
        out[0] = 0;
        return;
    }

    if(n) memcpy(out, p, n);

    out[n] = 0;
}

// One common check for all read (to be done after mutliple reads once)
bool buffer_done(const Buffer *b){
    return (!b->bad && b->pos == b->len);
}