#ifndef SHA256_STREAM_H
#define SHA256_STREAM_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct
{
    uint32_t state[8];
    unsigned char pending[64];
    size_t used;
    uint64_t total;
} Sha256;

void sha256_init(Sha256 *s);
void sha256_update(Sha256 *s, const void *data, size_t n);
void sha256_final(Sha256 *s, char out[65]);
// Hashes a whole file 64 KB at a time. Returns false if it cannot be read.
bool sha256_file(const char *path, char out[65]);

#endif