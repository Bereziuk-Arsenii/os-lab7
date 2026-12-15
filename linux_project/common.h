#pragma once

#include <string>
#include <vector>
#include <mutex>
#include <cstdio>

const size_t MAX_REQ_LINE = 512;
const size_t MAX_RES_LINE = 4096;
const int DEFAULT_PORT = 50707;

long long mono_ms();
long long mono_us();

std::string wall_time();

std::vector<std::string> split(const std::string& s, char sep);

bool send_all(int fd, const char* buf, size_t len, bool is_socket);
bool send_line(int fd, const std::string& line, bool is_socket);

class LineReader {
public:
    explicit LineReader(size_t max_len) : max_len_(max_len) {}

    int read_line(int fd, std::string& line, int timeout_ms = -1);
private:
    std::string buf_;
    size_t max_len_;
};

class Journal {
public:
    bool open(const std::string& path, const std::string& role);

    void write(const std::string& client_id, const std::string& req, const std::string& op,
               const std::string& result);
    void close();
private:
    FILE* f_ = nullptr;
    std::string role_;
    std::mutex m_;
};

bool valid_token(const std::string& s, size_t max_len);

long long process_cpu_ms();
long long process_rss_kb();
