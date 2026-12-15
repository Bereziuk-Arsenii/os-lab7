#include "common.h"

#include <unistd.h>
#include <poll.h>
#include <sys/socket.h>
#include <cerrno>
#include <cstring>
#include <cstdlib>
#include <ctime>
#include <sys/time.h>

long long mono_ms() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

long long mono_us() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

std::string wall_time() {
    timeval tv;
    gettimeofday(&tv, nullptr);
    tm t;
    localtime_r(&tv.tv_sec, &t);
    char buf[64];
    snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d.%03d",
             t.tm_year + 1900, t.tm_mon + 1, t.tm_mday, t.tm_hour, t.tm_min, t.tm_sec,
             (int)(tv.tv_usec / 1000));
    return buf;
}

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> parts;
    std::string cur;
    for (char c : s) {
        if (c == sep) { parts.push_back(cur); cur.clear(); }
        else cur += c;
    }
    parts.push_back(cur);
    return parts;
}

bool send_all(int fd, const char* buf, size_t len, bool is_socket) {
    while (len > 0) {
        ssize_t n;
        if (is_socket) n = send(fd, buf, len, MSG_NOSIGNAL);
        else n = write(fd, buf, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        buf += n;
        len -= (size_t)n;
    }
    return true;
}

bool send_line(int fd, const std::string& line, bool is_socket) {
    std::string s = line + "\n";
    return send_all(fd, s.data(), s.size(), is_socket);
}

int LineReader::read_line(int fd, std::string& line, int timeout_ms) {
    long long deadline = (timeout_ms >= 0) ? mono_ms() + timeout_ms : 0;
    while (true) {

        size_t pos = buf_.find('\n');
        if (pos != std::string::npos) {
            if (pos + 1 > max_len_) return -2;
            line = buf_.substr(0, pos);
            buf_.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            return 1;
        }
        if (buf_.size() >= max_len_) return -2;

        if (timeout_ms >= 0) {
            long long left = deadline - mono_ms();
            if (left <= 0) return -3;
            pollfd p{};
            p.fd = fd;
            p.events = POLLIN;
            int r = poll(&p, 1, (int)left);
            if (r < 0 && errno == EINTR) continue;
            if (r < 0) return -1;
            if (r == 0) return -3;
        }
        char tmp[1024];
        ssize_t n = read(fd, tmp, sizeof(tmp));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return -1;
        if (n == 0) return 0;
        buf_.append(tmp, (size_t)n);
    }
}

bool Journal::open(const std::string& path, const std::string& role) {
    role_ = role;
    bool exists = (access(path.c_str(), F_OK) == 0);
    f_ = fopen(path.c_str(), "a");
    if (!f_) return false;
    if (!exists) fprintf(f_, "time,pid,role,client_id,req_or_event,op,result\n");
    fflush(f_);
    return true;
}

void Journal::write(const std::string& client_id, const std::string& req, const std::string& op,
                    const std::string& result) {
    std::lock_guard<std::mutex> lk(m_);
    if (!f_) return;
    fprintf(f_, "%s,%d,%s,%s,%s,%s,%s\n", wall_time().c_str(), (int)getpid(), role_.c_str(),
            client_id.c_str(), req.c_str(), op.c_str(), result.c_str());
    fflush(f_);
}

void Journal::close() {
    std::lock_guard<std::mutex> lk(m_);
    if (f_) fclose(f_);
    f_ = nullptr;
}

bool valid_token(const std::string& s, size_t max_len) {
    if (s.empty() || s.size() > max_len) return false;
    for (char c : s) {
        bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                  c == '_' || c == '-' || c == '.';
        if (!ok) return false;
    }
    return true;
}

long long process_cpu_ms() {
    timespec ts;
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

long long process_rss_kb() {
    FILE* f = fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[256];
    long long kb = -1;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "VmRSS:", 6) == 0) {
            kb = atoll(line + 6);
            break;
        }
    }
    fclose(f);
    return kb;
}
