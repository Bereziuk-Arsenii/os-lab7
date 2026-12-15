#pragma once

#include <string>
#include <sys/types.h>

class Journal;

struct ArchiveStatus {
    pid_t pid = -1;
    bool alive = false;
};

// Called before the TCP accept loop. A failed start must release its resources.
bool archive_start(const std::string& run_dir, Journal& journal);

// Concurrent calls must be serialized by the real transport. Return true only
// for the exact expected acknowledgement; on failure set the reason.
bool archive_exchange(const std::string& command, const std::string& expected,
                      std::string& reason);

// Safe to call concurrently with archive_exchange.
ArchiveStatus archive_status();

// Called once the last TCP worker exits, before the journal is closed.
void archive_stop();
