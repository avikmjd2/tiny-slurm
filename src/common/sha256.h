#ifndef SHA256_H
#define SHA256_H

#include <stddef.h>

// compute 64-character lowercase hex sha256 digest of buffer data so 
void sha256_hex(const void *data, size_t n, char out[65]);

#endif
