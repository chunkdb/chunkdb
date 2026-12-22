#pragma once

#include <algorithm>
#include <cstddef>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace chunkdb {
class CommitRequestFingerprint;
namespace server_detail {

struct PendingLineBuffer {
    std::string bytes;
    std::size_t cursor = 0;

    [[nodiscard]] bool empty() const noexcept { return cursor >= bytes.size(); }

    [[nodiscard]] std::size_t unconsumed_size() const noexcept {
        return cursor >= bytes.size() ? 0 : (bytes.size() - cursor);
    }

    void append(const char* data, std::size_t size) {
        if (size == 0) {
            return;
        }
        maybe_compact();
        bytes.append(data, size);
    }

    // The view lasts until the buffer is mutated.
    [[nodiscard]] std::optional<std::string_view> peek_line(std::size_t max_line_bytes) const {
        const auto new_line = bytes.find('\n', cursor);
        if (new_line == std::string::npos) {
            return std::nullopt;
        }

        const std::size_t line_size = new_line - cursor + 1;
        if (line_size > max_line_bytes) {
            throw std::runtime_error("request line exceeds max_line_bytes");
        }
        return std::string_view(bytes.data() + cursor, line_size);
    }

    bool extract_line(std::string* out, std::size_t max_line_bytes) {
        const auto line = peek_line(max_line_bytes);
        if (!line) return false;
        out->assign(*line);
        discard_bytes(line->size());
        return true;
    }

    // Moves up to `max_bytes` already-buffered bytes into `out` (appending)
    // and returns how many were moved. Used for raw payloads that follow a
    // request line, which are not subject to the line-length limit.
    std::size_t extract_bytes(std::size_t max_bytes, std::string* out) {
        const std::size_t take = std::min(max_bytes, unconsumed_size());
        if (take == 0) {
            return 0;
        }
        out->append(bytes.data() + cursor, take);
        cursor += take;
        reset_if_empty();
        maybe_compact();
        return take;
    }

    // The view lasts until the buffer is mutated.
    [[nodiscard]] std::string_view peek_bytes(std::size_t max_bytes) const noexcept {
        return {bytes.data() + cursor, std::min(max_bytes, unconsumed_size())};
    }

    std::size_t discard_bytes(std::size_t max_bytes) {
        const auto take = std::min(max_bytes, unconsumed_size());
        cursor += take;
        reset_if_empty();
        maybe_compact();
        return take;
    }

    void enforce_partial_line_limit(std::size_t max_line_bytes) const {
        if (unconsumed_size() > max_line_bytes) {
            const auto new_line = bytes.find('\n', cursor);
            if (new_line == std::string::npos || (new_line - cursor + 1) > max_line_bytes) {
                throw std::runtime_error("request line exceeds max_line_bytes");
            }
        }
    }

  private:
    void reset_if_empty() {
        if (cursor == bytes.size()) {
            bytes.clear();
            cursor = 0;
        }
    }

    void maybe_compact() {
        if (cursor == 0) {
            return;
        }
        if (cursor < 4096 && cursor * 2 < bytes.size()) {
            return;
        }
        bytes.erase(0, cursor);
        cursor = 0;
    }
};

class ParameterFrameLimitError : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};

// What a request's parameter frames may hold, from PlanPayload.
struct ParameterFrameRules {
    // Frames to read.
    std::size_t frame_count = 0;
    // Per-frame byte bound of kept frames.
    std::span<const std::size_t> limits{};
    // Payload bytes of all frames together.
    std::size_t total_limit = std::numeric_limits<std::size_t>::max();
    // Read every frame and keep none, for a statement refused after its frames.
    bool discard = false;
    // Per frame: read without keeping it (an unknown HELLO option value).
    const std::vector<bool>* opaque = nullptr;
    // Per frame: the reply when the frame is longer than its limit; the
    // frame is then drained instead of refused.
    const std::vector<std::string>* rejections = nullptr;
    // Bytes of all frames read without keeping them.
    std::size_t opaque_limit = std::numeric_limits<std::size_t>::max();
    // With `discard`: takes each frame's header and bytes as they drain.
    CommitRequestFingerprint* transcript = nullptr;
};

struct ParameterFrameProgress {
    std::size_t frame = 0U;
    std::string_view phase{};
    std::size_t body_bytes_received = 0U;
    std::size_t body_bytes_declared = 0U;
    std::size_t buffered_bytes = 0U;

    [[nodiscard]] std::string Describe() const;
};

// Incremental framing owns retained values; its rules refer to the request's
// immutable payload plan, which must outlive the decoder.
class ParameterFrameDecoder {
  public:
    explicit ParameterFrameDecoder(ParameterFrameRules rules,
        std::vector<std::optional<std::string>>&& reuse = {});
    // False means more input or more credit is needed. If kept_bytes() exceeds
    // charged, raise the charge to that total and try again with the same buffer.
    // Otherwise wait for more input. Never blocks or consumes a later request.
    bool Consume(PendingLineBuffer& pending, std::size_t max_line_bytes,
        std::size_t charged = std::numeric_limits<std::size_t>::max());
    [[nodiscard]] bool complete() const noexcept { return frame_ == rules_.frame_count || total_exceeded_; }
    [[nodiscard]] bool total_exceeded() const noexcept { return total_exceeded_; }
    [[nodiscard]] const std::string& rejection() const noexcept { return rejection_; }
    [[nodiscard]] std::vector<std::optional<std::string>> TakeParameters() { return std::move(parameters_); }
    // Grows with each frame header read and each frame finished, so a caller
    // can restart a per-piece deadline when one ends.
    [[nodiscard]] std::size_t pieces() const noexcept { return pieces_; }
    // The bytes held for the frame being read: about twice what has
    // arrived at most, and never more than its header gave.
    [[nodiscard]] std::size_t retained_capacity() const noexcept { return value_.capacity(); }
    // The lengths the headers of kept frames gave so far.
    [[nodiscard]] std::size_t kept_bytes() const noexcept { return kept_; }
    // Uses the existing counters for kept and drained frames.
    [[nodiscard]] ParameterFrameProgress Progress(std::size_t buffered_bytes) const noexcept;
  private:
    enum class Phase { kHeader, kBody, kTerminator };
    void FinishFrame();
    ParameterFrameRules rules_;
    std::vector<std::optional<std::string>> parameters_;
    std::string value_, rejection_;
    Phase phase_ = Phase::kHeader;
    std::size_t frame_ = 0U, remaining_ = 0U, total_ = 0U, opaque_total_ = 0U, pieces_ = 0U, kept_ = 0U;
    bool opaque_ = false, total_exceeded_ = false;
};

}  // namespace server_detail
}  // namespace chunkdb
