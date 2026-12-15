#include "load.h"
#include "common.h"

#include <condition_variable>
#include <cstdlib>
#include <thread>
#include <unistd.h>

int connect_broker(int port);

namespace {
constexpr int RES_TIMEOUT_MS = 10000;

struct LoadResult {
    int ok = 0, errors = 0;
    long long rtt_sum_us = 0;
    long long finish_us = 0;
};

std::mutex g_lm;
std::condition_variable g_lcv;
int g_ready = 0;
bool g_go = false, g_may_quit = false;

bool sync_req(int fd, LineReader& rd, const std::string& line, const std::string& rid, std::string& res) {
    if (!send_line(fd, line, true)) return false;
    int r = rd.read_line(fd, res, RES_TIMEOUT_MS);
    return r == 1 && res.rfind("RES;" + rid + ";OK", 0) == 0;
}

void load_worker(int port, int idx, int count, LoadResult* out_res) {
    std::string id = "L" + std::to_string(idx);
    int fd = connect_broker(port);
    LineReader rd(MAX_RES_LINE);
    std::string res;
    bool hello = fd != -1 && sync_req(fd, rd, "REQ;1;" + id + ";HELLO", "1", res);
    {
        std::unique_lock<std::mutex> lk(g_lm);
        g_ready++;
        g_lcv.notify_all();
        g_lcv.wait(lk, [] { return g_go; });
    }
    for (int i = 0; i < count; i++) {
        if (!hello) { out_res->errors++; continue; }
        std::string rid = std::to_string(i + 2);
        std::string tok = id + "-" + std::to_string(i + 1);
        long long t0 = mono_us();
        bool ok = sync_req(fd, rd, "REQ;" + rid + ";" + id + ";PROBE;" + tok, rid, res) &&
                  res == "RES;" + rid + ";OK;PROBE;" + tok;
        long long t1 = mono_us();
        if (ok) { out_res->ok++; out_res->rtt_sum_us += t1 - t0; }
        else out_res->errors++;
    }
    {
        std::unique_lock<std::mutex> lk(g_lm);
        out_res->finish_us = mono_us();
        g_lcv.wait(lk, [] { return g_may_quit; });
    }
    if (fd != -1) {
        if (hello) sync_req(fd, rd, "REQ;" + std::to_string(count + 2) + ";" + id + ";QUIT",
                            std::to_string(count + 2), res);
        close(fd);
    }
}

bool diag(int fd, LineReader& rd, int rid, long long& cpu, long long& rss) {
    std::string res;
    std::string r = std::to_string(rid);
    if (!sync_req(fd, rd, "REQ;" + r + ";-;DIAG", r, res)) return false;
    for (const std::string& f : split(res, ';')) {
        if (f.rfind("cpu_ms=", 0) == 0) cpu = atoll(f.c_str() + 7);
        if (f.rfind("rss_kb=", 0) == 0) rss = atoll(f.c_str() + 7);
    }
    return true;
}

} // namespace

int run_load(int port, int n, int count, const std::string& csv) {
    if (n < 1 || n > 10 || count < 1) { fprintf(stderr, "--load 1..10\n"); return 2; }
    int mon = connect_broker(port);
    if (mon == -1) return 3;
    LineReader mrd(MAX_RES_LINE);

    std::vector<LoadResult> results(n);
    std::vector<std::thread> th;
    for (int i = 0; i < n; i++) th.emplace_back(load_worker, port, i + 1, count, &results[i]);
    {
        std::unique_lock<std::mutex> lk(g_lm);
        g_lcv.wait(lk, [&] { return g_ready == n; });
    }
    long long cpu0 = -1, cpu1 = -1, rss = -1, rss0 = -1;
    bool start_sample_ok = diag(mon, mrd, 1, cpu0, rss0);
    long long t0 = mono_us();
    {
        std::lock_guard<std::mutex> lk(g_lm);
        g_go = true;
    }
    g_lcv.notify_all();

    while (true) {
        bool all = true;
        {
            std::lock_guard<std::mutex> lk(g_lm);
            for (auto& r : results) if (r.finish_us == 0) all = false;
        }
        if (all) break;
        usleep(1000);
    }
    long long t_end = 0;
    for (auto& r : results) if (r.finish_us > t_end) t_end = r.finish_us;
    bool end_sample_ok = diag(mon, mrd, 2, cpu1, rss);
    {
        std::lock_guard<std::mutex> lk(g_lm);
        g_may_quit = true;
    }
    g_lcv.notify_all();
    for (auto& t : th) t.join();
    close(mon);
    if (!start_sample_ok || !end_sample_ok || cpu0 < 0 || cpu1 < cpu0 || rss < 0) {
        fprintf(stderr, "DIAG failed to provide valid CPU or RSS samples\n");
        return 3;
    }

    int S = 0, E = 0;
    long long rtt = 0;
    for (auto& r : results) { S += r.ok; E += r.errors; rtt += r.rtt_sum_us; }
    double T = (t_end - t0) / 1e6;
    double rtt_ms = S ? (rtt / 1000.0) / S : 0;
    double thr = T > 0 ? S / T : 0;
    printf("N=%d S/E=%d/%d T=%.4f s RTT_avg=%.3f ms S/T=%.1f req/s CPU=%lld ms RAM=%lld KB\n",
           n, S, E, T, rtt_ms, thr, cpu1 - cpu0, rss);
    if (!csv.empty()) {
        bool exists = (access(csv.c_str(), F_OK) == 0);
        FILE* f = fopen(csv.c_str(), "a");
        if (f) {
            if (!exists) fprintf(f, "N,S,E,T_s,RTT_ms,thr_rps,cpu_ms,rss_kb\n");
            fprintf(f, "%d,%d,%d,%.4f,%.3f,%.1f,%lld,%lld\n", n, S, E, T, rtt_ms, thr, cpu1 - cpu0, rss);
            fclose(f);
        }
    }
    return E == 0 ? 0 : 1;
}
