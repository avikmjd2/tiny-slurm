#ifndef UTIL_H
#define UTIL_H

#include <stddef.h>

double monotime();
void log_line(const char *tag, const char *format, ...) __attribute__((format(printf, 2, 3)));
void *xcalloc(size_t n, size_t size);

#endif
