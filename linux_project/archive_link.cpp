#include "archive_link.h"

// Broker-only build. Replace these definitions when adding the Archive process.
bool archive_start(const std::string&, Journal&) {
    return true;
}

bool archive_exchange(const std::string&, const std::string&, std::string& reason) {
    reason = "archive transport unavailable";
    return false;
}

ArchiveStatus archive_status() {
    return {};
}

void archive_stop() {}
