#include "request_framing.hpp"

#include "chunkdb/protocol.hpp"
#include "commit_request_fingerprint.hpp"

namespace chunkdb::server_detail {

ParameterFrameDecoder::ParameterFrameDecoder(ParameterFrameRules rules,
    std::vector<std::optional<std::string>>&& reuse) : rules_(rules), parameters_(std::move(reuse)) {
    if ((!rules.discard && rules.limits.size() != rules.frame_count) ||
        (rules.opaque != nullptr && !rules.opaque->empty() && rules.opaque->size() != rules.frame_count) ||
        (rules.rejections != nullptr && !rules.rejections->empty() && rules.rejections->size() != rules.frame_count)) {
        throw std::invalid_argument("parameter frame rules have inconsistent counts");
    }
    parameters_.clear();
    if (!rules.discard) parameters_.reserve(rules.frame_count);
}

void ParameterFrameDecoder::FinishFrame() {
    if (!rules_.discard) {
        if (opaque_) parameters_.emplace_back(std::nullopt);
        else parameters_.emplace_back(std::move(value_));
    }
    value_.clear();
    ++frame_;
    ++pieces_;
    phase_ = Phase::kHeader;
}

std::string ParameterFrameProgress::Describe() const {
    return "frame=" + std::to_string(frame) + " frame_phase=" + std::string(phase) +
        " body_bytes_received=" + std::to_string(body_bytes_received) +
        " body_bytes_declared=" + std::to_string(body_bytes_declared) +
        " buffered_bytes=" + std::to_string(buffered_bytes);
}

ParameterFrameProgress ParameterFrameDecoder::Progress(std::size_t buffered_bytes) const noexcept {
    return {.frame = frame_ + 1U,
        .phase = phase_ == Phase::kHeader ? "header" : phase_ == Phase::kBody ? "body" : "terminator",
        .body_bytes_received = total_ - remaining_, .body_bytes_declared = total_, .buffered_bytes = buffered_bytes};
}

bool ParameterFrameDecoder::Consume(PendingLineBuffer& pending, std::size_t max_line_bytes, std::size_t charged) {
    while (!complete()) {
        if (phase_ == Phase::kHeader) {
            const auto header = pending.peek_line(max_line_bytes);
            if (!header) {
                pending.enforce_partial_line_limit(max_line_bytes);
                return false;
            }
            const auto length = Protocol::ParseFrameHeader(*header);
            pending.discard_bytes(header->size());
            ++pieces_;
            if (rules_.transcript != nullptr) rules_.transcript->BeginParameter(length);
            if (!length) {
                if (!rules_.discard) parameters_.emplace_back(std::nullopt);
                ++frame_;
                continue;
            }
            const bool option_too_long = !rules_.discard && *length > rules_.limits[frame_] &&
                rules_.rejections != nullptr && !rules_.rejections->empty() &&
                !(*rules_.rejections)[frame_].empty();
            if (option_too_long) rejection_ = (*rules_.rejections)[frame_];
            opaque_ = rules_.discard || option_too_long ||
                (rules_.opaque != nullptr && !rules_.opaque->empty() && (*rules_.opaque)[frame_]);
            if (opaque_ && *length > rules_.opaque_limit - opaque_total_)
                throw std::invalid_argument("unparsed parameter bytes exceed the configured limit");
            if (opaque_) opaque_total_ += *length;
            if (!opaque_ && *length > rules_.limits[frame_])
                throw ParameterFrameLimitError("$" + std::to_string(frame_ + 1U) +
                    " is longer than its column holds (" + std::to_string(rules_.limits[frame_]) + " bytes)");
            if (*length > rules_.total_limit - total_) {
                total_exceeded_ = true;
                return true;
            }
            total_ += *length;
            remaining_ = *length;
            if (!opaque_) kept_ += *length;
            phase_ = Phase::kBody;
        }
        if (phase_ == Phase::kBody) {
            if (!opaque_ && charged < kept_) return false;
            // Memory follows the bytes that arrived, doubling up to the length
            // the header gave, so a header alone holds no body buffer.
            if (!opaque_) {
                const auto arrived = value_.size() + std::min(remaining_, pending.unconsumed_size());
                if (arrived > value_.capacity())
                    value_.reserve(std::min(value_.size() + remaining_, std::max(arrived, value_.capacity() * 2U)));
            }
            if (rules_.transcript != nullptr)
                rules_.transcript->ParameterBytes(crypto::Bytes(pending.peek_bytes(remaining_)));
            const auto consumed = opaque_ ? pending.discard_bytes(remaining_) : pending.extract_bytes(remaining_, &value_);
            remaining_ -= consumed;
            if (remaining_ != 0U) return false;
            phase_ = Phase::kTerminator;
        }
        if (phase_ == Phase::kTerminator) {
            const auto terminator = pending.peek_line(max_line_bytes);
            if (!terminator) {
                pending.enforce_partial_line_limit(max_line_bytes);
                return false;
            }
            const bool empty_line = *terminator == "\r\n" || *terminator == "\n";
            pending.discard_bytes(terminator->size());
            if (!empty_line)
                throw std::invalid_argument("a parameter must be followed by an empty line");
            FinishFrame();
        }
    }
    return true;
}

}  // namespace chunkdb::server_detail
