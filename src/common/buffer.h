#ifndef BUFFER_H
#define BUFFER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
    unsigned char * data; // Pointer to heap
    size_t len; // Total size of valid data currently stored
    size_t cap; // Total allocated memory before a realloc is required
    size_t pos; // Read cursor/pointer
    bool bad; // if an extraction tries to read past size, set sticky bad to 1
} Buffer;

void buffer_free(Buffer *b); // Free the data pointer and reset all counters to 0
bool buffer_done(const Buffer *b); // When finished writing a packet and want to finalize it

// Writing/Packing API
void buffer_append(Buffer *b, const void *data, size_t n); 
void put_u32(Buffer *b, uint32_t n);
void put_u64(Buffer *b, uint64_t n);
void put_blob(Buffer *b, const void *data, size_t n);
void put_text(Buffer *b, const char *s);

// Reading/Unpacking API
uint32_t get_u32(Buffer *b);
uint64_t get_u64(Buffer *b);
const unsigned char *get_blob(Buffer *b, size_t *n);
void get_text(Buffer *b, char *out, size_t capacity);


#endif