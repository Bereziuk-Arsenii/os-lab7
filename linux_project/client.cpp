// Інтерактивний TCP-клієнт EventHub.
// Запуск: ./bin/client --port 50707 --id A [--dir RUN_DIR]
// Режим навантаження: ./bin/client --port 50707 --load N --count C --csv FILE
//
// Два потоки:
//   головний потік читає команди зі stdin, шле REQ і чекає на свій RES;
//   потік читання сам читає сокет, друкує усе, що прийшло, і передає RES головному.
#include "common.h"
#include "load.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

const int RES_TIMEOUT_MS = 10000;  // скільки максимум чекаємо на RES

// Підключення до брокера на 127.0.0.1. Повертає fd або -1.
// Цю функцію використовує і load.cpp.
int connect_broker(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) { perror("socket"); return -1; }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(fd, (const sockaddr*)&addr, sizeof(addr)) == -1) {
        perror("connect");
        close(fd);
        return -1;
    }
    return fd;
}

// ---------- Спільний стан ----------
std::string g_id;                 // ID клієнта: A, B або C
int g_fd = -1;                    // сокет
long long g_next_id = 1;          // ID наступного запиту (лише зростає)
Journal g_journal;                // журнал journal_client_<id>.csv
std::atomic<bool> g_stopping{false};  // true, коли ми самі завершуємо сеанс

std::mutex g_print_mutex;         // щоб рядки двох потоків не змішувалися

std::mutex g_mutex;               // захищає змінні нижче
std::condition_variable g_cv;
std::string g_expect;             // префікс RES, на який чекаємо, напр. "RES;3;"
std::string g_res;                // отримана відповідь (порожньо, поки не прийшла)
bool g_closed = false;            // з'єднання закрите (виставляє потік читання)

// Друкує повний рядок: ">>" надіслано, "<<" отримано, "!!" повідомлення клієнта.
void print_line(const char* dir, const std::string& text) {
    std::lock_guard<std::mutex> lk(g_print_mutex);
    printf("%s %s\n", dir, text.c_str());
    fflush(stdout);
}

// ---------- Потік читання ----------
void reader_thread() {
    LineReader reader(MAX_RES_LINE);
    std::string line;
    while (true) {
        int r = reader.read_line(g_fd, line);
        if (r != 1) {
            // Читати більше не можна: кінець з'єднання, помилка або надто довгий кадр.
            if (!g_stopping) {
                std::string why = (r == 0) ? "EOF" : (r == -2) ? "frame too long" : strerror(errno);
                print_line("!!", "connection closed: " + why);
            }
            std::lock_guard<std::mutex> lk(g_mutex);
            g_closed = true;
            g_cv.notify_all();
            return;
        }

        // Усе, що прийшло, одразу друкуємо: EVT з'являється, навіть коли користувач мовчить.
        print_line("<<", line);

        // Тип кадру визначає перше поле до ';'.
        // RES віддаємо головному потоку, лише якщо це відповідь на поточний запит.
        // EVT тільки друкуємо та пишемо в журнал.
        if (line.rfind("RES;", 0) == 0) {
            std::lock_guard<std::mutex> lk(g_mutex);
            if (!g_expect.empty() && line.rfind(g_expect, 0) == 0) {
                g_res = line;
                g_cv.notify_all();
            }
        } else if (line.rfind("EVT;", 0) == 0) {
            std::vector<std::string> f = split(line, ';');  // EVT;EVENT;id;topic;value
            if (f.size() >= 5) g_journal.write(g_id, f[2], "EVT", f[3] + "=" + f[4]);
        }
    }
}

// ---------- Запити ----------
// Надсилає один REQ і чекає на відповідь з тим самим ID.
// Повертає false, якщо сеанс треба закінчувати (розрив, помилка, тайм-аут).
bool send_request(const std::string& body, std::string& res) {
    res.clear();
    std::string rid = std::to_string(g_next_id);
    std::string line = "REQ;" + rid + ";" + g_id + ";" + body;
    if (line.size() + 1 > MAX_REQ_LINE) {  // +1 бо ще буде LF
        print_line("!!", "request too long, not sent");
        return true;
    }
    g_next_id++;

    {   // Кажемо потоку читання, яку відповідь ми чекаємо
        std::lock_guard<std::mutex> lk(g_mutex);
        g_expect = "RES;" + rid + ";";
        g_res.clear();
        if (g_closed) { print_line("!!", "not connected"); return false; }
    }

    print_line(">>", line);
    if (!send_line(g_fd, line, true)) {
        print_line("!!", std::string("send failed: ") + strerror(errno));
        return false;
    }

    // Чекаємо не довше 10 секунд
    std::unique_lock<std::mutex> lk(g_mutex);
    g_cv.wait_for(lk, std::chrono::milliseconds(RES_TIMEOUT_MS),
                  [] { return !g_res.empty() || g_closed; });
    g_expect.clear();
    if (g_res.empty()) {
        // Відповіді нема: або з'єднання закрилось, або тайм-аут.
        // У обох випадках сеанс закриється, тож пізня відповідь нічого не зламає.
        if (!g_closed) print_line("!!", "#" + rid + " timeout, closing session");
        g_journal.write(g_id, rid, body, "UNKNOWN");
        return false;
    }
    res = g_res;
    g_journal.write(g_id, rid, body, res);
    return true;
}

// "pub e1 TEMP 21" -> "PUB;e1;TEMP;21". Команда стає великими літерами, решта як є.
// Правильність аргументів перевіряє брокер.
std::string make_body(const std::string& cmd) {
    std::istringstream in(cmd);
    std::string word, body;
    while (in >> word) {
        if (body.empty()) {
            for (char& c : word) c = (char)toupper((unsigned char)c);
        } else {
            body += ';';
        }
        body += word;
    }
    return body;
}

// Закриває сеанс і чекає, поки потік читання завершиться.
void finish(std::thread& reader) {
    g_stopping = true;
    shutdown(g_fd, SHUT_RDWR);  // будить read() у потоці читання
    reader.join();
    close(g_fd);
    g_journal.close();
}

// ---------- Інтерактивний режим ----------
int run_interactive(int port, const std::string& dir) {
    g_fd = connect_broker(port);
    if (g_fd == -1) return 3;
    g_journal.open(dir + "/journal_client_" + g_id + ".csv", "client");
    std::thread reader(reader_thread);

    int code = 0;
    std::string res;

    // HELLO шлемо автоматично і перевіряємо WELCOME
    if (!send_request("HELLO", res)) {
        code = 2;
    } else if (res.rfind("RES;1;OK;WELCOME;" + g_id + ";", 0) != 0) {
        print_line("!!", "HELLO rejected");
        code = 4;
    }

    // Читаємо команди зі stdin (з паузою 200 мс, щоб помітити розрив з'єднання)
    LineReader input(MAX_REQ_LINE);
    std::string line;
    while (code == 0) {
        int r = input.read_line(0, line, 200);
        if (r == -3) {  // нічого не введено
            std::lock_guard<std::mutex> lk(g_mutex);
            if (g_closed) { code = 2; }
            continue;
        }
        if (r == -2) { print_line("!!", "input line too long"); code = 2; break; }
        if (r != 1) line = "QUIT";  // EOF або помилка stdin: завершуємося як при QUIT
        if (line.empty()) continue;

        if (line == "!drop") {
            // Службова: розірвати з'єднання без QUIT
            print_line("!!", "drop connection without QUIT");
            g_journal.write(g_id, "-", "!drop", "closed");
            break;
        }
        if (line.rfind("!raw ", 0) == 0) {
            // Службова: надіслати кадр як є, без очікування відповіді
            std::string frame = line.substr(5);
            print_line(">>", frame);
            if (!send_line(g_fd, frame, true)) { code = 2; }
            continue;
        }

        std::string body = make_body(line);
        bool is_quit = (body == "QUIT");
        if (is_quit) g_stopping = true;  // розрив після QUIT очікуваний
        if (!send_request(body, res)) { code = 2; break; }
        if (is_quit) break;
    }

    finish(reader);
    return code;
}

int main(int argc, char** argv) {
    int port = DEFAULT_PORT;
    std::string dir = ".";
    std::string csv = "load.csv";
    int load_clients = 0, count = 50;

    for (int i = 1; i + 1 < argc; i += 2) {
        std::string key = argv[i], val = argv[i + 1];
        if (key == "--port") port = atoi(val.c_str());
        else if (key == "--id") g_id = val;
        else if (key == "--dir") dir = val;
        else if (key == "--load") load_clients = atoi(val.c_str());
        else if (key == "--count") count = atoi(val.c_str());
        else if (key == "--csv") csv = val;
        else { fprintf(stderr, "unknown option %s\n", key.c_str()); return 2; }
    }

    // Навантажувальний режим живе в load.cpp
    if (load_clients > 0) return run_load(port, load_clients, count, csv);

    if (g_id != "A" && g_id != "B" && g_id != "C") {
        fprintf(stderr, "usage: %s --port 50707 --id A|B|C [--dir RUN_DIR]\n", argv[0]);
        return 2;
    }
    return run_interactive(port, dir);
}
