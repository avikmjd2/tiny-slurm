#include "common/net.h"
#include "common/protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <netdb.h>

// Set sockets to non blocking and automatically close the file descriptiors on exec
// When a process calls fork, child inherits parents fd, but when it calls exec
// we dont want the new process to have access to parents sockets
// eg worker creates for a job
int set_nonblocking(int fd){
    int flags = fcntl(fd, F_GETFL,0);
    if(flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0 || fcntl(fd, F_SETFD, FD_CLOEXEC) < 0){
        return -1;
    }
    return 0;
}

void connection_init(Connection *c, int fd){
    memset(c, 0, sizeof(*c));
    c->fd = fd;
    if(set_nonblocking(fd)){
        c->failed = true;
    }
    int yes = 1;
    // Possible level argument
    // IPPROTO_TCP -> Transport Layer options here tcp specific implementations like handshakes, keep alive intervals, congestion control etc
    // IPPROTO_IP -> IP Layer
    // SOL_SOCKET -> Socket Layer, options  manage generic socket behaviour
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    // TCP_NODELAY option controls the Nagles algorithm
    // Nagles aglo intentionally buffers small outgoing packets up to 200ms in the kernel to merge and form single larger TCP segment
    // In our cluster, we need messages to reach peer instantly
}

void connection_close(Connection *c){
    if(c->fd >= 0){
        close(c->fd);
    }
    buffer_free(&c->input);
    buffer_free(&c->output);
    c->fd = -1;
    c->failed = true;
    c->sent = 0;
}

void connection_send(Connection *c, uint32_t type, const Buffer* b){
    size_t n = b?b->len:0;
    if(c->failed || c->fd < 0){
        return;
    }

    if(n > MAX_FRAME || c->output.len - c->sent + n + 8 > 2u*MAX_FRAME){
        c->failed = true;
        return;
    }
    // if already sent some output to kernel, remove sent part from output
    if(c->sent){
        memmove(c->output.data, c->output.data + c->sent, c->output.len - c->sent);
        c->output.len -= c->sent;
        c->sent = 0;
    }
    // append the size and type
    put_u32(&c->output, (uint32_t)n);
    put_u32(&c->output, type);
    if(n){
        buffer_append(&c->output, b->data, n);
    }
}

// Wrapper for connection_Send for main logic to call 
void connection_text(Connection *c, uint32_t type, const char *s){
    // Create Buffer for this text
    Buffer b = {0};
    put_text(&b, s);
    connection_send(c, type, &b);
    buffer_free(&b);
}

void connection_flush(Connection *c){
    size_t budget = 1024*1024; // 1MB we send max, per flush call so the single threaded server can service others
    while(!c->failed && c->sent < c->output.len && budget){
        size_t n = c->output.len-c->sent; // pending to be sent
        if(n > budget){
            n = budget;
        }
        ssize_t done = write(c->fd, c->output.data + c->sent, n);
        if(done < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){ // Both same on Unix, when fd has configured as non blocking, kernels socket buffer full for write
            break;
        }
        if(done < 0 && errno == EINTR){ // Signal interrupt, retry
            continue;
        }
        if(done <= 0){ // Error
            c->failed = true;
            break;
        }
        c->sent += done;
        budget -= done;
    }
    if(c->sent == c->output.len){
        c->output.len = c->sent = 0;
    }
}

// recieve the bytes from kernels buffer and append them to
void connection_read(Connection *c, MessageHandler handler, void *context){
    unsigned char chunk[65536];
    size_t budget = 1024*1024; // 1MB we send max, per read call so the single threaded server can service others
    while(!c->failed && budget){
        ssize_t n = recv(c->fd, chunk, sizeof(chunk), 0);
        if(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){ // Kernel recieve buffer fully drained, stop
            break;
        }
        if(n < 0 && errno == EINTR){ // Signal interrupt, no error, retry
            continue;
        }
        if(n <= 0){ // Peer closed connection, EOF
            c->failed = true;
            break;
        }
        // Succesful read   
        if(c->input.len + (size_t)n > MAX_FRAME + 8u) {
            c->failed = true;
            break;
        }
        buffer_append(&c->input, chunk, n);
        budget -= n;
        // Parse promptly so a stream of short frames never fills the receive cap
        size_t used = 0; // how many bytes from output have been delivered to handler
        while(c->input.len - used >= 8){
            Buffer header = {.data = c->input.data + used, .len = 8}; // temp 8 byte slice to inspect the header
            uint32_t size = get_u32(&header), type = get_u32(&header);
            if(size > MAX_FRAME){
                c->failed = true;
                break;
            }
            if(c->input.len - used < 8u + size){
                break; // incomplete payload
            }
            Buffer payload = {.data = c->input.data + used + 8, .len = size}; // hand the payload to handler
            handler(context, type, &payload);
            used += 8u + size;
            if(payload.bad || !buffer_done(&payload)){
                c->failed = true;
                break;
            }
            if(c->failed){
                break;
            }
        }
        // Once no more messages can be extracted, shift the window by used
        if(used){
            memmove(c->input.data, c->input.data + used, c->input.len - used);
            c->input.len -= used;
        }
    }
}