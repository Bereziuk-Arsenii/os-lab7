#include "common.h"

#include <unistd.h>
#include <csignal>
#include <cstdio>
#include <string>

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "archive: usage: archive <events.csv> <journal.csv>\n");
        return 2;
    }

    signal(SIGINT, SIG_IGN);
    signal(SIGPIPE, SIG_IGN);

    std::string events_path = argv[1];
    Journal journal;
    if (!journal.open(argv[2], "archive")) {
        fprintf(stderr, "archive: cannot open journal %s\n", argv[2]);
        return 3;
    }

    bool exists = (access(events_path.c_str(), F_OK) == 0);
    FILE* ev = fopen(events_path.c_str(), "a");
    if (!ev) {
        perror("archive: fopen events.csv");
        return 3;
    }
    if (!exists) fprintf(ev, "time,archive_pid,event_id,topic,value,publisher\n");
    fflush(ev);

    fprintf(stderr, "[archive] pid=%d started, file=%s\n", (int)getpid(), events_path.c_str());
    journal.write("-", "-", "START", "pid=" + std::to_string(getpid()));

    LineReader reader(MAX_RES_LINE);
    std::string line;
    int code = 0;
    while (true) {
        int r = reader.read_line(STDIN_FILENO, line);
        if (r == 0) {
            journal.write("-", "-", "EOF", "command pipe closed");
            break;
        }
        if (r < 0) {
            journal.write("-", "-", "READ", "error " + std::to_string(r));
            code = 4;
            break;
        }

        std::vector<std::string> f = split(line, ';');
        std::string reply;
        if (f[0] == "PROBE" && f.size() == 2) {
            reply = "ACK;PROBE;" + f[1];
            journal.write("-", f[1], "PROBE", "ACK");
        } else if (f[0] == "SAVE" && f.size() == 5) {
            fprintf(ev, "%s,%d,%s,%s,%s,%s\n", wall_time().c_str(), (int)getpid(), f[1].c_str(),
                    f[2].c_str(), f[3].c_str(), f[4].c_str());

            bool ok = (fflush(ev) == 0) && (fsync(fileno(ev)) == 0);
            reply = ok ? "ACK;SAVE;" + f[1] : "NAK;IO_ERROR;" + f[1];
            journal.write(f[4], f[1], "SAVE", ok ? "ACK" : "IO_ERROR");
        } else if (f[0] == "END") {
            send_line(STDOUT_FILENO, "ACK;END", false);
            journal.write("-", "-", "END", "exit 0");
            break;
        } else {
            reply = "NAK;BAD_COMMAND";
            journal.write("-", "-", f[0], "BAD_COMMAND");
        }
        if (!send_line(STDOUT_FILENO, reply, false)) {
            journal.write("-", "-", "WRITE", "EPIPE");
            code = 5;
            break;
        }
    }
    fclose(ev);
    fprintf(stderr, "[archive] pid=%d exit code=%d\n", (int)getpid(), code);
    journal.close();
    return code;
}
