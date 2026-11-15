#ifndef UTIL_H
#define UTIL_H

#include <stddef.h>
#include <stdbool.h>
#include <sys/types.h>
#include "common/buffer.h"

double monotime();
void log_line(const char *tag, const char *format, ...) __attribute__((format(printf, 2, 3)));
void *xcalloc(size_t n, size_t size);

bool nonnegative_int(const char *s, int *out);
bool positive_int(const char *s, int *out);
bool username_valid(const char *s);
int split_command(char *s, char **words, int max_words);

bool read_file(const char *path, Buffer *out, size_t limit);      /* follows symlinks: user-supplied paths */
bool read_job_file(const char *path, Buffer *out, size_t limit);  /* never follows: job-controlled paths  */
bool write_file(const char *path, const void *data, size_t n, mode_t mode);
bool copy_file(const char *src, const char *dst, mode_t mode);
bool remove_tree(const char *path);

long physical_cores();
uint64_t physical_memory();


#endif
