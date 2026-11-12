#ifndef UTIL_H
#define UTIL_H

#include <stddef.h>
#include <stdbool.h>

double monotime();
void log_line(const char *tag, const char *format, ...) __attribute__((format(printf, 2, 3)));
void *xcalloc(size_t n, size_t size);

bool nonnegative_int(const char *s, int *out);
bool positive_int(const char *s, int *out);
bool username_valid(const char *s);
int split_command(char *s, char **words, int max_words);


#endif
