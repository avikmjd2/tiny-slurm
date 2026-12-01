
#include "common/sha256.h"
#include <stdint.h>
#include <string.h>
#include "common/sha256_stream.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>



static uint32_t rotate(uint32_t x, unsigned n)
{
    return (x >> n) | (x << (32 - n));
}

static const uint32_t k[64] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};

static void block(uint32_t h[8], const unsigned char p[64])
{
    uint32_t w[64];
    for (int i = 0; i < 16; i++)
        w[i] = (uint32_t)p[4*i] << 24 | (uint32_t)p[4*i + 1] << 16 |
               (uint32_t)p[4*i + 2] << 8 | p[4*i + 3];
    for (int i = 16; i < 64; i++)
    {
        uint32_t a = w[i - 15], b = w[i - 2];
        w[i] = w[i - 16] + (rotate(a, 7) ^ rotate(a, 18) ^ (a >> 3)) + w[i - 7] +
               (rotate(b, 17) ^ rotate(b, 19) ^ (b >> 10));
    }
    uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4], f = h[5], g = h[6], v = h[7];
    for (int i = 0; i < 64; i++)
    {
        uint32_t t1 = v + (rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25)) + ((e & f) ^ (~e & g)) +
                      k[i] + w[i];
        uint32_t t2 = (rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22)) + ((a & b) ^ (a & c) ^ (b & c));
        v = g;
        g = f;
        f = e;
        e = d + t1;
        d = c;
        c = b;
        b = a;
        a = t1 + t2;
    }
    h[0] += a;
    h[1] += b;
    h[2] += c;
    h[3] += d;
    h[4] += e;
    h[5] += f;
    h[6] += g;
    h[7] += v;
}

void sha256_init(Sha256 *s)
{
    static const uint32_t initial[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
    memcpy(s->state, initial, sizeof(initial));
    s->used = 0;
    s->total = 0;
}

void sha256_update(Sha256 *s, const void *data, size_t n)
{
    const unsigned char *p = data;
    s->total += n;
    if (s->used)
    {
        size_t take = 64-s->used;
        if (take > n)
        take = n;
        memcpy(s->pending + s->used, p, take);
        s->used += take;
        p += take;
        n -= take;
        if (s->used == 64)
        {
            block(s->state, s->pending);
            s->used = 0;
        }
    }
    while (n >= 64)
    {
        block(s->state, p);
        p += 64;
        n -= 64;
    }
    if (n)
    {
        memcpy(s->pending, p, n);
        s->used = n;
    }
}


void sha256_final(Sha256 *s, char out[65])
{
    unsigned char tail[128] = {0};
    memcpy(tail, s->pending, s->used);
    tail[s->used] = 0x80;
    size_t length = s->used < 56 ? 64 : 128;
    uint64_t bits = s->total * 8;
    for (int i = 0; i < 8; i++)
        tail[length-1-i] = (unsigned char)(bits >> (8 * i));
    block(s->state, tail);
    if (length == 128)
        block(s->state, tail+64);
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < 32; i++)
    {
        unsigned byte = (s->state[i/4] >> (24 - 8 * (i%4))) & 255;
        out[2*i] = hex[byte>>4];
        out[2*i+1] = hex[byte&15];
    }
    out[64] = 0;
}

void sha256_hex(const void *data, size_t n, char out[65])
{
    Sha256 s;
    sha256_init(&s);
    sha256_update(&s, data, n);
    sha256_final(&s, out);
}

bool sha256_file(const char *path, char out[65])
{
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
    return false;
    Sha256 s;
    sha256_init(&s);
    unsigned char chunk[65536];
    for (;;)
    {
        ssize_t n = read(fd, chunk, sizeof(chunk));
        if (n < 0 && errno == EINTR)
        continue;
        if (n < 0)
        {
            close(fd);
            return false;
        }
        if (n == 0)
            break;
        sha256_update(&s, chunk, (size_t)n);
    }
    close(fd);
    sha256_final(&s, out);
    return true;
}

