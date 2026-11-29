#pragma once

#include <cstddef>
#include <string>
#include <stdexcept>

namespace chunkdb {
class ReplyAdmissionError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
// Owns the immutable result until a transport has consumed every byte.
class ReplyContinuation {
  public:
    virtual ~ReplyContinuation() = default;
    [[nodiscard]] virtual std::string Next(std::size_t max_bytes) = 0;
    // Reuse the transport buffer after it finishes sending a slice.
    virtual void NextInto(std::string& out, std::size_t max_bytes) { out = Next(max_bytes); }
    [[nodiscard]] virtual bool done() const noexcept = 0;
    [[nodiscard]] virtual std::size_t encoded_size() const noexcept = 0;
};
}  // namespace chunkdb
