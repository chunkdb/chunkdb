#pragma once

#include <cstdint>
#include <vector>

namespace chunkdb {

struct DirectoryLogPosition {
    std::uint64_t term = 0;
    std::uint64_t index = 0;
    friend bool operator==(const DirectoryLogPosition&, const DirectoryLogPosition&) = default;
};

struct DirectoryLogEntry {
    DirectoryLogPosition position{};
    std::vector<std::uint8_t> payload{};
    friend bool operator==(const DirectoryLogEntry&, const DirectoryLogEntry&) = default;
};

}  // namespace chunkdb
