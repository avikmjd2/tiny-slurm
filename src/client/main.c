#include "common/net.h"
#include "common/protocol.h"
#include "common/util.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>
#include <limits.h>

typedef struct {
    Connection connection; // information about the connection like socket number and so on
    char user[32]; // username
    char fallback_ip[256]; 
    
    // discovery and fallback connection ports
    int discovery_port;
    int fallback_port;
    
    // login, log following, terminal and exit flags
    bool logged_in, following, interactive, quit;

    // time of the last scheduler message
    double last_received;
} Client;

// flags that can be set safely by the signal handler
static volatile sig_atomic_t interrupted, terminated;

static void on_signal(int number) {
    // ctrl+c sets the interrupt flag
    if (number == SIGINT)
        interrupted = 1;
    // sigterm sets the exit flag
    else
        terminated = 1;
}

static void prompt(Client *c) {
    // only show the prompt in a terminal when not following logs
    if (!c->following && c->interactive) {
        fputs("client> ", stdout);
        fflush(stdout);
    }
}

static bool
parse_options(Client *c, int argc, char **argv, char *initial_user, size_t user_capacity) {
    // skip the program name starting from argv[1]
    int i = 1;

    // bit masks: 1 for -user, 2 for -discovery-port
    unsigned seen = 0;

    // is there an optional scheduler address before the flags
    if (i < argc && argv[i][0] != '-') {

        // check address length and require a port from 1 to 65535
        if (i + 1 >= argc || strlen(argv[i]) >= sizeof(c->fallback_ip) ||
            !positive_int(argv[i + 1], &c->fallback_port) || c->fallback_port > 65535)
            return false;
    
        // save the fallback address
        snprintf(c->fallback_ip, sizeof(c->fallback_ip), "%s", argv[i]);
        // skip the address and port
        i += 2;
    }
    // each option takes one value
    for (; i < argc; i += 2) {
        // reject a missing value
        if (i + 1 >= argc)
            return false;
        // match -user and reject duplicates
        if (!strcmp(argv[i], "-user") && !(seen & 1)) {
            
            // save the username for validation later
            snprintf(initial_user, user_capacity, "%s", argv[i + 1]);
            
            // mark -user as used using bitmaksing
            seen |= 1;

        } else if (!strcmp(argv[i], "-discovery-port") && !(seen & 2)) {
            // check the discovery port range
            if (!positive_int(argv[i + 1], &c->discovery_port) || c->discovery_port > 65535)
                return false;
            seen |= 2;
    
        // reject unknown or repeated options
        } else
            return false;
    }

    // all arguments are valid
    return true;
}

// read only the username line so piped commands stay on stdin
static bool read_username(char *out, size_t capacity) {

    // number of characters stored and whether the line is too long
    size_t n = 0;
    bool overflow = false;
    for (;;) {
        char ch;
        // read one character so nothing after the newline gets consumed
        ssize_t got = read(STDIN_FILENO, &ch, 1);
        // retry after a signal unless sigterm asked us to exit
        if (got < 0 && errno == EINTR) {
            if (terminated)
                return false;
            continue;
        }
        // stop if stdin closes or reading fails
        if (got <= 0)
            return false;
        // newline marks the end of the username
        if (ch == '\n')
            break;
        // leave space for the null terminator
        if (n + 1 < capacity)
            out[n++] = ch;
        else
            // keep reading the rest of the line even when it does not fit
            overflow = true;
    }
    // remove the carriage return from windows-style line endings
    if (n && out[n - 1] == '\r')
        n--;
    // terminate the username string
    out[n] = 0;
    // clear an oversized username so validation rejects it
    if (overflow)
        out[0] = 0;
    // the whole line was read
    return true;
}

// handle incoming messages from the scheduler
static void client_message(void *context, uint32_t type, Buffer *message) {
    Client *c = context;
    // record the timestamp of the latest message received
    c->last_received = monotime();

    // raw log stream from a running job
    if (type == M_LOG) {
        // read the job id
        (void)get_u32(message);
        size_t size;
        // get the output bytes chunk
        const unsigned char *data = get_blob(message, &size);
        // write raw logs directly to stdout
        if (buffer_done(message) && size) {
            fwrite(data, 1, size, stdout);
            fflush(stdout);
        }
        return;
    }

    char text[16384];
    // extract message text
    get_text(message, text, sizeof(text));
    if (!buffer_done(message))
        return;

    // login confirmed by scheduler
    if (type == M_WELCOME) {
        c->logged_in = true;
        printf("Logged in as %s.\n", text);
        prompt(c);
    // asynchronous state update or event
    } else if (type == M_EVENT) {
        printf("\n[Event] %s\n", text);
        prompt(c);
    // synchronous reply to a command
    } else if (type == M_RESPONSE) {
        // print multi-line blocks/tables as-is, and put [Client] on single-line replies
        if (strchr(text, '\n'))
            printf("%s\n", text);
        else
            printf("[Client] %s\n", text);
        // stop following logs if there was an error
        if (!strncmp(text, "ERROR:", 6))
            c->following = false;
        prompt(c);
    // follow stream completed or cancelled
    } else if (type == M_FOLLOW_END) {
        c->following = false;
        printf("\n%s\n", text);
        prompt(c);
    // unknown message type; flag error to close connection
    } else
        message->bad = true;
    fflush(stdout);
}

// process a command line typed by the user or piped on stdin
static void command(Client *c, const char *line) {
    // empty command just reprompts
    if (!*line) {
        prompt(c);
        return;
    }

    // handle local exit commands
    if (!strcmp(line, "quit") || !strcmp(line, "exit")) {
        c->quit = true;
        return;
    }

    // copy command line to tokenize in place
    char copy[16384];
    snprintf(copy, sizeof(copy), "%s", line);
    char *words[128];
    int count = split_command(copy, words, 128);

    // check if this is logs with the follow flag so we can suppress prompt
    if (count == 3 && !strcmp(words[0], "logs") && !strcmp(words[2], "-f"))
        c->following = true;

    // turn relative paths (like ./myjob) into full paths so the scheduler finds the file even if started in a different folder
    char absolute[PATH_MAX];
    // only rewrite if: 1) it's a submit command, 2) path has a '/' (so bare "ls" stays a PATH command),
    // 3) it isn't already absolute, 4) realpath finds the file locally, and 5) result has no spaces/quotes/backslashes
    if (count >= 2 && !strcmp(words[0], "submit") && strchr(words[1], '/') &&
        words[1][0] != '/' && realpath(words[1], absolute) && !strpbrk(absolute, " \t\"'\\")) {
        // start rebuilding the command line with "submit <full_path>"
        char rebuilt[16384];
        size_t len = (size_t)snprintf(rebuilt, sizeof(rebuilt), "submit %s", absolute);
        // append all the remaining flags/values (like -cores 1 -ram 64 ...) separated by spaces
        for (int i = 2; i < count && len < sizeof(rebuilt); i++)
            len += (size_t)snprintf(rebuilt + len, sizeof(rebuilt) - len, " %s", words[i]);
        // if the rebuilt command fit inside 16KB, send it; otherwise fall through and send the original line
        if (len < sizeof(rebuilt)) {
            connection_text(&c->connection, M_COMMAND, rebuilt);
            return;
        }
    }

    // send the command line to the scheduler
    connection_text(&c->connection, M_COMMAND, line);
}

int main(int argc, char **argv) {

    // no socket yet, default discovery port, other fields zeroed
    Client c = {.connection.fd = -1, .discovery_port = DEFAULT_DISCOVERY_PORT};
    
    // empty means no username supplied yet
    char initial_user[16384] = "";
    
    // show usage if the arguments are invalid
    if (!parse_options(&c, argc, argv, initial_user, sizeof(initial_user))) {
        fprintf(stderr,
                "Usage: ./client [<scheduler_ip> <scheduler_port>] [-user <username>] "
                "[-discovery-port <port>]\n");
        return 1;
    }
    // check if stdin is a terminal
    c.interactive = isatty(STDIN_FILENO);
    
    // ignore broken-pipe signals so write errors can be handled
    signal(SIGPIPE, SIG_IGN);
    
    // call on_signal when ctrl+c sends SIGINT
    signal(SIGINT, on_signal);
    
    // call on_signal when SIGTERM arrives
    signal(SIGTERM, on_signal);
    
    // check the supplied username format
    if (*initial_user && !username_valid(initial_user)) {
        puts("Invalid username: use 1-31 letters, digits, _, - or .");
        // clear the invalid username so it can be entered again later
        initial_user[0] = 0;
    }

    // buffer for assembling command lines from stdin
    char input[16384];
    size_t used = 0;
    bool overflow = false, eof = false, first = true;
    int result = 0;

    // loop to reconnect whenever connection drops
    while (!terminated && !c.quit) {
        // look for scheduler via discovery or fallback ip
        int fd = find_scheduler("CLIENT", c.discovery_port, c.fallback_ip, c.fallback_port);
        if (fd < 0) {
            // first attempt failure exits with error
            if (first) {
                result = 1;
                break;
            }
            // wait a second before retrying discovery
            poll(NULL, 0, 1000);
            continue;
        }
        first = false;

        // initialize connection on the socket
        connection_init(&c.connection, fd);
        c.logged_in = false;
        // print connection message right away before asking for Username:
        puts("[Client] Connected to Scheduler.");
        fflush(stdout);

        // ask for username if not provided yet
        while (!*c.user && !terminated) {
            if (username_valid(initial_user)) {
                memcpy(c.user, initial_user, strlen(initial_user) + 1);
                break;
            }
            fputs("Username: ", stdout);
            fflush(stdout);
            if (!read_username(initial_user, sizeof(initial_user))) {
                connection_close(&c.connection);
                return 1;
            }
            if (!username_valid(initial_user))
                puts("Invalid username: use 1-31 letters, digits, _, - or .");
        }

        // send username as first message
        connection_text(&c.connection, M_LOGIN, c.user);
        c.last_received = monotime();
        double handshake_at = monotime();
        // event loop while connected
        while (!c.connection.failed && !terminated && !c.quit) {
            // handle ctrl+c signal
            if (interrupted) {
                interrupted = 0;
                used = 0;
                overflow = false;
                // cancel follow if following logs, else show new prompt
                if (c.following) {
                    connection_send(&c.connection, M_UNFOLLOW, NULL);
                    c.following = false;
                } else {
                    putchar('\n');
                    prompt(&c);
                }
            }

            // monitor scheduler socket and stdin
            struct pollfd fds[2] = {
                {.fd = c.connection.fd, .events = POLLIN},
                {.fd = c.logged_in && !eof ? STDIN_FILENO : -1, .events = POLLIN}};

            // check for write readiness if there is unsent data in output buffer
            if (c.connection.output.len > c.connection.sent)
                fds[0].events |= POLLOUT;

            int ready = poll(fds, 2, 100);
            if (ready < 0 && errno != EINTR) {
                c.connection.failed = true;
                break;
            }

            // incoming message from scheduler
            if (fds[0].revents & POLLIN)
                connection_read(&c.connection, client_message, &c);

            // socket error or hangup
            if (fds[0].revents & (POLLERR | POLLHUP | POLLNVAL))
                c.connection.failed = true;

            // user input ready on stdin
            if (fds[1].revents & (POLLIN | POLLHUP)) {
                char data[4096];
                ssize_t n = read(STDIN_FILENO, data, sizeof(data));
                if (!n) {
                    eof = true;
                    c.last_received = monotime();
                    if (used && !overflow) {
                        input[used] = 0;
                        command(&c, input);
                        used = 0;
                    }
                } else if (n < 0 && errno != EINTR)
                    eof = true;
                else
                    // process input bytes and split on newline
                    for (ssize_t i = 0; i < n; i++) {
                        if (data[i] == '\n') {
                            if (used && input[used - 1] == '\r')
                                used--;
                            input[used] = 0;
                            if (overflow)
                                puts("ERROR: Command exceeds 16383 bytes.");
                            else
                                command(&c, input);
                            used = 0;
                            overflow = false;
                        } else if (used + 1 < sizeof(input))
                            input[used++] = data[i];
                        else
                            overflow = true;
                    }
            }

            // flush any outgoing buffered bytes
            connection_flush(&c.connection);

            // timeout if handshake does not complete within 10 seconds
            if (!c.logged_in && monotime() - handshake_at > 10)
                c.connection.failed = true;

            // exit on eof after remaining replies have arrived
            if (eof && !c.following && !c.connection.output.len && monotime() - c.last_received > 1)
                c.quit = true;
        }

        // close connection before reconnecting
        connection_close(&c.connection);
        if (!terminated && !c.quit) {
            puts("[Client] Scheduler disconnected; rediscovering and logging in again.");
            c.following = false;
        }
    }

    connection_close(&c.connection);
    return result;
}
