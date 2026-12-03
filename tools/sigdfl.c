/* sigdfl: resets SIGINT and SIGQUIT to their default dispositions, then
 * execs the real command.
 *
 * Bash ignores SIGINT/SIGQUIT for background jobs, and the ignored
 * disposition is inherited through exec: a server launched as a shell
 * background job cannot be stopped with kill -INT and its runtime signal
 * registration may misbehave. Running the server via sigdfl restores the
 * signal contract while keeping the same pid (exec chain).
 *
 * cc -O2 -o sigdfl sigdfl.c
 */

#include <signal.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc < 2) {
        return 2;
    }
    signal(SIGINT, SIG_DFL);
    signal(SIGQUIT, SIG_DFL);
    execvp(argv[1], &argv[1]);
    return 127;
}
