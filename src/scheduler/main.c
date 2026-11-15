#include "scheduler/scheduler.h"

void scheduler_message(void *context, uint32_t type, Buffer *message) {
    // the peer whose connection received this message
    Peer *p = context;

    // the other end has not identified itself as a client or worker yet
    if (p->role == 0) {
        // a login message means the other end wants to be a client
        if (type == M_LOGIN) {
            // read the username into this peer's user array
            get_text(message, p->user, sizeof(p->user));

            // reject a malformed message or an invalid username
            if (!buffer_done(message) || !username_valid(p->user)) {
                // mark the message as bad so the connection gets closed
                message->bad = true;
                return;
            }

            // identify this peer as a client
            p->role = 1;

            // queue a welcome message with the accepted username
            connection_text(&p->connection, M_WELCOME, p->user);

            // print the login on the scheduler's side
            log_line("SCHEDULER", "Client '%s' logged in", p->user);
        }

    }
}
