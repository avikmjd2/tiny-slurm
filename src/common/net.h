#ifndef NET_H
#define NET_H
#include "common/buffer.h"
#include <stdbool.h>
#include <stdint.h>
// Each Connection holds one socket and two buffers
// input is bytes recieved but not yet parses into whole frames
// output is the frames queued but not yet written. (if the socket cant swallow the entire buffer during immediatealy, remaining sits here for the next POLLOUT)
// When main programs call connection_send the formatted packet of [len][type][payload] is appended at output 
// sent is how many bytes kernel has already accepted
// failed -> flag for connection is dead, nothing closes socket immediately
// so that the owners event loop sees failed and cleans up at a safe state
typedef struct Connection{
    int fd;
    Buffer input, output;
    size_t sent;
    bool failed;
} Connection;

// Message handler is a pointer to a function that takes 3 arguments and returns nothing
typedef void (*MessageHandler)(void *context, uint32_t type, Buffer* payload);
void connection_init(Connection *c, int fd);
void connection_close(Connection *c);
void connection_send(Connection *c, uint32_t type, const Buffer *payload);
void connection_text(Connection *c, uint32_t type, const char *text);
void connection_read(Connection *c, MessageHandler handler, void *context);
void connection_flush(Connection *c);

int set_nonblocking(int fd);
int tcp_listen(int port);
int tcp_accept(int listener);
int discovery_listen(int port);
void discovery_reply(int fd, int tcp_port);
int find_scheduler(const char *tag, int discovery_port, const char *fallback_ip, int fallback_port);

#endif
