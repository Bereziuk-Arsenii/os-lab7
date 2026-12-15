#include "common.h"
#include "archive_link.h"

#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <pthread.h>
#include <csignal>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <cstdlib>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

const int MAX_CONNECTIONS = 16;
const size_t MAX_EVENTS = 1000;
const int SEND_TIMEOUT_MS = 2000;

struct Session {
    int fd = -1;
    std::string peer;
    std::string id;
    long long last_req = 0;
    std::mutex wm;
    bool alive = true;
};

std::mutex g_state_mutex;
std::map<std::string, std::shared_ptr<Session>> g_clients;
std::map<std::string, std::set<std::string>> g_subs;
std::set<std::string> g_accepted;
std::set<std::string> g_pending;
std::map<std::string, int> g_count;
std::vector<std::shared_ptr<Session>> g_sessions;

std::atomic<bool> g_stop(false);
int g_listen_fd = -1;
Journal g_journal;

void log_console(const std::string& s) {
    printf("[broker %s] %s\n", wall_time().c_str() + 11, s.c_str());
    fflush(stdout);
}

bool send_to(const std::shared_ptr<Session>& s, const std::string& line) {
    std::lock_guard<std::mutex> lk(s->wm);
    if (!s->alive) return false;
    if (line.size() + 1 > MAX_RES_LINE) return false;
    if (!send_line(s->fd, line, true)) {
        int e = errno;
        s->alive = false;
        shutdown(s->fd, SHUT_RDWR);
        g_journal.write(s->id.empty() ? "?" : s->id, "-", "SEND", std::string("failed: ") + strerror(e));
        log_console("send to " + (s->id.empty() ? s->peer : s->id) + " failed (" + strerror(e) +
                    "), disconnecting");
        return false;
    }
    return true;
}

bool is_topic(const std::string& t) { return t == "TEMP" || t == "BUILD"; }

bool allowed_id(const std::string& id) {
    if (id == "A" || id == "B" || id == "C") return true;
    for (int i = 1; i <= 10; i++)
        if (id == "L" + std::to_string(i)) return true;
    return false;
}

bool parse_req_id(const std::string& s, long long& out) {
    if (s.empty() || s.size() > 9) return false;
    for (char c : s) if (c < '0' || c > '9') return false;
    out = atoll(s.c_str());
    return out > 0;
}

bool handle_request(const std::shared_ptr<Session>& s, const std::string& line) {
    std::vector<std::string> f = split(line, ';');
    long long rid = 0;
    if (f.size() < 4 || f[0] != "REQ" || !parse_req_id(f[1], rid) || rid <= s->last_req) {
        std::string rs = (f.size() > 1 && parse_req_id(f[1], rid)) ? f[1] : "0";
        send_to(s, "RES;" + rs + ";ERR;BAD_REQUEST");
        g_journal.write(s->id.empty() ? "?" : s->id, rs, "PARSE", "BAD_REQUEST");
        return true;
    }
    s->last_req = rid;
    std::string rs = f[1];
    std::string cid = f[2];
    std::string op = f[3];
    std::vector<std::string> a(f.begin() + 4, f.end());
    std::string who = s->id.empty() ? cid : s->id;

    auto reply = [&](const std::string& body, const std::string& result) {
        send_to(s, "RES;" + rs + ";" + body);
        g_journal.write(who, rs, op, result);
        log_console(who + " #" + rs + " " + op + (a.empty() ? "" : " " + a[0]) + " -> " + result);
    };
    auto err = [&](const std::string& code) { reply("ERR;" + code, "ERR " + code); };

    if (op == "DIAG") {
        if (!a.empty() || cid != (s->id.empty() ? "-" : s->id)) {
            err("BAD_REQUEST");
            return true;
        }
        int clients;
        { std::lock_guard<std::mutex> lk(g_state_mutex); clients = (int)g_clients.size(); }
        const ArchiveStatus archive = archive_status();
        reply("OK;pid=" + std::to_string(getpid()) + ";archive_pid=" + std::to_string(archive.pid) +
              ";archive=" + (archive.alive ? "alive" : "dead") +
              ";cpu_ms=" + std::to_string(process_cpu_ms()) +
              ";rss_kb=" + std::to_string(process_rss_kb()) + ";clients=" + std::to_string(clients),
              "OK");
        return true;
    }

    if (op == "HELLO") {
        if (!a.empty() || !allowed_id(cid)) { err("BAD_REQUEST"); return true; }
        if (!s->id.empty()) { err("BAD_STATE"); return true; }
        bool registered;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            registered = g_clients.emplace(cid, s).second;
            if (registered) s->id = cid;
        }
        if (!registered) {
            err("DUPLICATE");
            return true;
        }
        who = cid;
        reply("OK;WELCOME;" + cid + ";" + std::to_string(getpid()), "OK");
        return true;
    }

    if (s->id.empty()) { err("BAD_STATE"); return true; }
    if (cid != s->id) { err("BAD_REQUEST"); return true; }

    if (op == "SUB" || op == "UNSUB") {
        if (a.size() != 1) { err("BAD_REQUEST"); return true; }
        if (!is_topic(a[0])) { err("NOT_FOUND"); return true; }
        std::string res;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            std::set<std::string>& set = g_subs[a[0]];
            if (op == "SUB") {
                res = set.insert(s->id).second ? "SUBSCRIBED" : "ALREADY";
            } else {
                res = set.erase(s->id) ? "UNSUBSCRIBED" : "";
            }
        }
        if (res.empty()) { err("BAD_STATE"); return true; }
        reply("OK;" + res + ";" + a[0], "OK " + res);
        return true;
    }

    if (op == "PUB") {
        if (a.size() != 3 || !valid_token(a[0], 32) || !valid_token(a[2], 32)) {
            err("BAD_REQUEST");
            return true;
        }
        const std::string& eid = a[0];
        const std::string& topic = a[1];
        const std::string& value = a[2];
        if (!is_topic(topic)) { err("NOT_FOUND"); return true; }
        std::string reservation_error;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            if (g_accepted.count(eid) || g_pending.count(eid)) {
                reservation_error = "DUPLICATE";
            } else if (g_accepted.size() + g_pending.size() >= MAX_EVENTS) {
                reservation_error = "BUSY";
            } else {
                g_pending.insert(eid);
            }
        }
        if (!reservation_error.empty()) {
            err(reservation_error);
            return true;
        }

        std::string why;
        bool saved = archive_exchange("SAVE;" + eid + ";" + topic + ";" + value + ";" + s->id,
                                     "ACK;SAVE;" + eid, why);
        std::vector<std::shared_ptr<Session>> targets;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            g_pending.erase(eid);
            if (saved) {
                g_accepted.insert(eid);
                g_count[topic]++;
                for (const std::string& sid : g_subs[topic]) {
                    auto it = g_clients.find(sid);
                    if (it != g_clients.end()) targets.push_back(it->second);
                }
            }
        }
        if (!saved) {
            g_journal.write(who, eid, "SAVE", "HELPER_ERROR " + why);
            err("HELPER_ERROR");
            return true;
        }

        int delivered = 0;
        std::string evt = "EVT;EVENT;" + eid + ";" + topic + ";" + value;
        for (auto& t : targets) {
            bool ok = send_to(t, evt);
            if (ok) delivered++;
            g_journal.write(t->id, eid, "DELIVER", ok ? "OK " + topic : "FAILED " + topic);
        }
        reply("OK;PUBLISHED;" + eid + ";delivered=" + std::to_string(delivered),
              "OK " + eid + " " + topic + " delivered=" + std::to_string(delivered));
        return true;
    }

    if (op == "STATS") {
        if (!a.empty()) { err("BAD_REQUEST"); return true; }
        std::string counts, subs;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            counts = "TEMP=" + std::to_string(g_count["TEMP"]) + ",BUILD=" + std::to_string(g_count["BUILD"]);
            for (const char* t : {"TEMP", "BUILD"}) {
                for (const std::string& sid : g_subs[t]) {
                    if (!subs.empty()) subs += ",";
                    subs += sid + ":" + t;
                }
            }
        }
        if (subs.empty()) subs = "-";
        reply("OK;" + counts + ";SUBS=" + subs, "OK " + counts);
        return true;
    }

    if (op == "PROBE") {
        if (a.size() != 1 || !valid_token(a[0], 64)) { err("BAD_REQUEST"); return true; }
        std::string why;
        if (!archive_exchange("PROBE;" + a[0], "ACK;PROBE;" + a[0], why)) {
            g_journal.write(who, rs, "PROBE", "HELPER_ERROR " + why);
            err("HELPER_ERROR");
            return true;
        }

        send_to(s, "RES;" + rs + ";OK;PROBE;" + a[0]);
        g_journal.write(who, rs, op, "OK " + a[0]);
        return true;
    }

    if (op == "QUIT") {
        if (!a.empty()) { err("BAD_REQUEST"); return true; }
        reply("OK;BYE", "OK");
        return false;
    }

    err("UNKNOWN_OP");
    return true;
}

void client_thread(std::shared_ptr<Session> s) {
    LineReader reader(MAX_REQ_LINE);
    std::string line;
    std::string reason;
    while (true) {
        int r = reader.read_line(s->fd, line);
        if (r == 1) {
            if (!handle_request(s, line)) { reason = "QUIT"; break; }
            continue;
        }
        if (r == 0) reason = "EOF";
        else if (r == -2) {
            send_to(s, "RES;0;ERR;BAD_REQUEST");
            reason = "frame too long";
        } else reason = std::string("recv error: ") + strerror(errno);
        break;
    }

    std::string id;
    {
        std::lock_guard<std::mutex> lk(g_state_mutex);
        id = s->id;
        if (!id.empty()) {
            auto it = g_clients.find(id);
            if (it != g_clients.end() && it->second == s) {
                g_clients.erase(it);
                for (auto& p : g_subs) p.second.erase(id);
            }
        }
        for (size_t i = 0; i < g_sessions.size(); i++)
            if (g_sessions[i] == s) { g_sessions.erase(g_sessions.begin() + i); break; }
    }
    {
        std::lock_guard<std::mutex> lk(s->wm);
        s->alive = false;
        close(s->fd);
        s->fd = -1;
    }
    std::string name = id.empty() ? s->peer : id;
    if (reason == "QUIT") log_console(name + " disconnected (QUIT)");
    else log_console(name + " connection lost: " + reason + " (без QUIT), resources released");
    g_journal.write(id.empty() ? "?" : id, "-", "DISCONNECT", reason);
}

void signal_thread(sigset_t set) {
    int sig = 0;
    sigwait(&set, &sig);
    g_stop = true;
    log_console(std::string("signal ") + strsignal(sig) + ", shutting down");
    shutdown(g_listen_fd, SHUT_RDWR);
}

int main(int argc, char* argv[]) {
    int port = DEFAULT_PORT;
    std::string run_dir = ".";
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) port = atoi(argv[++i]);
        else if (arg == "--dir" && i + 1 < argc) run_dir = argv[++i];
        else {
            fprintf(stderr, "usage: broker [--port 50707] [--dir RUN_DIR]\n");
            return 2;
        }
    }
    if (port <= 1024 || port > 65535) { fprintf(stderr, "bad port\n"); return 2; }
    mkdir(run_dir.c_str(), 0755);

    signal(SIGPIPE, SIG_IGN);
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &set, nullptr);

    if (!g_journal.open(run_dir + "/journal.csv", "broker")) {
        perror("journal.csv");
        return 3;
    }

    g_listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (g_listen_fd == -1) { perror("socket"); return 3; }
    int yes = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { fprintf(stderr, "inet_pton\n"); return 3; }
    if (bind(g_listen_fd, (const sockaddr*)&addr, sizeof(addr)) == -1) { perror("bind"); return 3; }
    if (listen(g_listen_fd, 16) == -1) { perror("listen"); return 3; }

    if (!archive_start(run_dir, g_journal)) {
        close(g_listen_fd);
        return 4;
    }
    std::thread sig(signal_thread, set);
    sig.detach();

    log_console("pid=" + std::to_string(getpid()) + " archive_pid=" + std::to_string(archive_status().pid) +
                " listening 127.0.0.1:" + std::to_string(port));
    g_journal.write("-", "-", "START", "pid=" + std::to_string(getpid()) + " archive_pid=" +
                    std::to_string(archive_status().pid) + " port=" + std::to_string(port));

    std::vector<std::future<void>> workers;
    while (!g_stop) {
        sockaddr_in peer{};
        socklen_t plen = sizeof(peer);
        int fd = accept4(g_listen_fd, (sockaddr*)&peer, &plen, SOCK_CLOEXEC);
        if (fd == -1) {
            if (errno == EINTR) continue;
            if (g_stop) break;
            perror("accept");
            continue;
        }
        timeval tv{SEND_TIMEOUT_MS / 1000, (SEND_TIMEOUT_MS % 1000) * 1000};
        if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) == -1) {
            perror("setsockopt SO_SNDTIMEO");
            close(fd);
            continue;
        }
        workers.erase(std::remove_if(workers.begin(), workers.end(), [](std::future<void>& worker) {
            return worker.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
        }), workers.end());

        auto s = std::make_shared<Session>();
        s->fd = fd;
        char ip[32];
        inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
        s->peer = std::string(ip) + ":" + std::to_string(ntohs(peer.sin_port));
        bool full;
        {
            std::lock_guard<std::mutex> lk(g_state_mutex);
            full = (int)g_sessions.size() >= MAX_CONNECTIONS;
            if (!full) g_sessions.push_back(s);
        }
        if (full) {
            send_line(fd, "RES;0;ERR;BUSY", true);
            close(fd);
            g_journal.write("?", "-", "ACCEPT", "BUSY " + s->peer);
            continue;
        }
        log_console("connection from " + s->peer);
        workers.push_back(std::async(std::launch::async, client_thread, s));
    }

    std::vector<std::shared_ptr<Session>> remaining;
    {
        std::lock_guard<std::mutex> lk(g_state_mutex);
        remaining = g_sessions;
    }
    for (auto& session : remaining) {
        std::lock_guard<std::mutex> lk(session->wm);
        if (session->fd != -1) shutdown(session->fd, SHUT_RDWR);
    }
    for (auto& worker : workers) worker.get();
    close(g_listen_fd);

    archive_stop();

    log_console("stopped");
    g_journal.write("-", "-", "STOP", "ok");
    g_journal.close();
    return 0;
}
