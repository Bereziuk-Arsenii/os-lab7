#include "common.h"
#include "archive_link.h"
#include <atomic>
#include <thread>
#include <cstring>
#include <csignal>
#include <fcntl.h>
#include <unistd.h>
#include <sys/wait.h>

namespace {
constexpr int HELPER_TIMEOUT_MS = 5000;
Journal* archive_journal;
std::thread reaper;
struct Helper {
    pid_t pid = -1;
    int cmd_fd = -1;
    int rep_fd = -1;
    std::mutex m;
    std::atomic<bool> alive{false};
    LineReader reader{MAX_RES_LINE};
};
Helper g_helper;

static void log_console(const std::string& s) {
    printf("[broker %s] %s\n", wall_time().c_str() + 11, s.c_str());
    fflush(stdout);
}

} // namespace

bool archive_exchange(const std::string& cmd, const std::string& expected, std::string& why) {
    std::lock_guard<std::mutex> lk(g_helper.m);
    if (!g_helper.alive) { why = "helper not running"; return false; }
    if (!send_line(g_helper.cmd_fd, cmd, false)) {
        why = std::string("write: ") + strerror(errno);
        g_helper.alive = false;
        return false;
    }
    std::string reply;
    int r = g_helper.reader.read_line(g_helper.rep_fd, reply, HELPER_TIMEOUT_MS);
    if (r != 1) {
        why = (r == 0) ? "EOF on reply pipe" : (r == -3) ? "timeout" : "read error";
        g_helper.alive = false;
        return false;
    }
    if (reply != expected) {
        why = "unexpected reply: " + reply;
        g_helper.alive = false;
        return false;
    }
    return true;
}

namespace {
std::string exe_dir() {
    char buf[4096];
    ssize_t n = readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n <= 0) return ".";
    buf[n] = 0;
    std::string p = buf;
    size_t pos = p.rfind('/');
    return pos == std::string::npos ? "." : p.substr(0, pos);
}

bool start_helper(const std::string& run_dir) {
    int command[2], reply[2];
    if (pipe2(command, O_CLOEXEC) == -1) { perror("pipe2 command"); return false; }
    if (pipe2(reply, O_CLOEXEC) == -1) {
        perror("pipe2 reply");
        close(command[0]); close(command[1]);
        return false;
    }
    std::string path = exe_dir() + "/archive";
    std::string events = run_dir + "/events.csv";
    std::string jpath = run_dir + "/journal_archive.csv";

    pid_t pid = fork();
    if (pid == -1) {
        perror("fork");
        close(command[0]); close(command[1]); close(reply[0]); close(reply[1]);
        return false;
    }
    if (pid == 0) {

        if (dup2(command[0], STDIN_FILENO) == -1 || dup2(reply[1], STDOUT_FILENO) == -1) _exit(126);

        sigset_t all;
        sigemptyset(&all);
        sigprocmask(SIG_SETMASK, &all, nullptr);
        char* args[] = {(char*)"archive", (char*)events.c_str(), (char*)jpath.c_str(), nullptr};
        execv(path.c_str(), args);
        fprintf(stderr, "execv %s: %s\n", path.c_str(), strerror(errno));
        _exit(127);
    }

    close(command[0]);
    close(reply[1]);
    g_helper.pid = pid;
    g_helper.cmd_fd = command[1];
    g_helper.rep_fd = reply[0];
    g_helper.alive = true;

    std::string why;
    if (!archive_exchange("PROBE;startup", "ACK;PROBE;startup", why)) {
        fprintf(stderr, "archive did not answer: %s\n", why.c_str());
        return false;
    }
    return true;
}

void reaper_thread() {
    int status = 0;
    pid_t r;
    do { r = waitpid(g_helper.pid, &status, 0); } while (r == -1 && errno == EINTR);
    g_helper.alive = false;
    std::string how;
    if (r == -1) how = std::string("waitpid error: ") + strerror(errno);
    else if (WIFEXITED(status)) how = "exited code=" + std::to_string(WEXITSTATUS(status));
    else if (WIFSIGNALED(status)) how = "killed by signal " + std::to_string(WTERMSIG(status));
    else how = "status=" + std::to_string(status);
    log_console("archive pid=" + std::to_string(g_helper.pid) + " " + how);
    archive_journal->write("-", "-", "HELPER_EXIT", "pid=" + std::to_string(g_helper.pid) + " " + how);
}


} // namespace

bool archive_start(const std::string& run_dir, Journal& journal) {
    archive_journal = &journal;
    if (!start_helper(run_dir)) {
        if (g_helper.pid > 0) {
            kill(g_helper.pid, SIGKILL);
            close(g_helper.cmd_fd);
            close(g_helper.rep_fd);
            while (waitpid(g_helper.pid, nullptr, 0) == -1 && errno == EINTR) {}
        }
        return false;
    }
    reaper = std::thread(reaper_thread);
    return true;
}

ArchiveStatus archive_status() {
    return {g_helper.pid, g_helper.alive.load()};
}

void archive_stop() {
    std::string why;
    if (g_helper.alive) archive_exchange("END", "ACK;END", why);
    close(g_helper.cmd_fd);
    reaper.join();
    close(g_helper.rep_fd);
}
