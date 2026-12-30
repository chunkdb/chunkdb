#pragma once

// COPY and MOVE of a selection (docs/reference/chunks/copy-area.md): how the
// columns of the two tables pair, which chunks each target chunk takes blocks
// from, and the new state of one target chunk. The caller reads and commits.

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "block_filter.hpp"
#include "block_selection.hpp"
#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/chunk_layout.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/chunk_vars.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/types.hpp"

namespace chunkdb {

// A chunk as it was before the statement, borrowed while its lock or a private
// copy holds it.
struct CopiedChunk {
    std::span<const std::uint8_t> payload{};
    std::span<const std::uint8_t> presence{};
    const ChunkVars* vars = nullptr;
    const ChunkColumnState* chunk_columns = nullptr;
};

struct AreaCopyOptions {
    // The block that takes the lowest corner of the selection's box.
    ChunkCoord at{};
    // The selected blocks leave their place. Both geometries are of one table.
    bool move = false;
    // An absent block of the selection deletes the block at its target.
    bool clear_absent = false;
    std::size_t max_targets = 0U;
};

class AreaCopy {
  public:
    // Throws std::invalid_argument for tables whose columns do not pair and for
    // more than `max_targets` target chunks, and std::out_of_range for a block
    // outside the 64-bit coordinates. `filter`, null without WHERE, and the
    // geometries outlive the copy.
    AreaCopy(const Geometry& source, const Geometry& target, const AreaSelection& selection,
        const AreaCopyOptions& options, BlockFilter* filter);

    // The chunks to load, ascending, and the chunks to write, ascending. A move
    // also writes every chunk it reads.
    [[nodiscard]] const std::vector<ChunkCoord>& sources() const noexcept { return sources_; }
    [[nodiscard]] std::vector<ChunkCoord> Targets() const;
    // What Load keeps of its own for one source chunk.
    [[nodiscard]] std::size_t LoadedBytes() const noexcept;

    // Selects the blocks of one source chunk. Every source is loaded, with its
    // state before the statement, before the first Write.
    void Load(const ChunkCoord& coord, const CopiedChunk& chunk);

    // Makes the new state of target chunk `coord` from `current`. `edit` gives
    // the private copy of `current` and runs only if a block is written.
    // `change` takes each text or bytes value that differs, once per key and in
    // no order; the copy still holds the old values.
    void Write(const ChunkCoord& coord, const CopiedChunk& current, const std::function<ChunkState&()>& edit,
        const std::function<void(VarChange)>& change) const;

  private:
    // Blocks that go from one source chunk to one target chunk, by the local
    // coordinates of their lowest corner.
    struct Piece {
        ChunkCoord source{};
        std::array<std::uint32_t, 3> from{};
        std::array<std::uint32_t, 3> to{};
        std::array<std::uint32_t, 3> size{};
    };
    struct Target {
        std::vector<Piece> pieces{};
        // A move takes blocks out of this chunk.
        bool source = false;
    };
    struct Source {
        CopiedChunk chunk{};
        // The selected blocks: `chunk.presence`, or `own` if fewer.
        std::span<const std::uint8_t> selected{};
        std::vector<std::uint8_t> own{};
    };
    struct FixedPair {
        const ChunkLayout::FixedColumn* from = nullptr;
        const ChunkLayout::FixedColumn* to = nullptr;
        std::string name{};
    };
    struct VarPair {
        std::uint32_t from = 0U;
        std::uint32_t to = 0U;
        bool from_nullable = false;
        bool to_nullable = false;
        std::string name{};
    };
    // A column of the target that the copy does not give, with the DEFAULT that
    // a new block takes.
    struct Default {
        const ChunkLayout::FixedColumn* fixed = nullptr;
        std::uint32_t column_id = 0U;
        std::vector<std::uint8_t> value{};
    };

    void PairColumns();
    [[nodiscard]] Target& AddTarget(const ChunkCoord& coord);
    [[nodiscard]] bool OwnSelection() const noexcept;
    void Place(const Source& source, const CopiedChunk& current, std::size_t from, std::size_t to, std::size_t count,
        ChunkState& next, const std::function<void(VarChange)>& change) const;

    const Geometry& source_;
    const Geometry& target_;
    AreaCopyOptions options_;
    BlockFilter* filter_ = nullptr;
    std::optional<BlockBox> box_;
    std::vector<FixedPair> fixed_{};
    std::vector<VarPair> vars_{};
    std::vector<Default> defaults_{};
    // Of ChunkLayout::commit_time_columns() in the target. No copy gives them.
    std::size_t times_ = 0U;
    std::vector<std::uint32_t> target_vars_{};
    std::vector<ChunkCoord> sources_{};
    std::map<ChunkCoord, Target> targets_{};
    std::map<ChunkCoord, Source> loaded_{};
};

}  // namespace chunkdb
