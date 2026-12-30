#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <functional>
#include <future>
#include <map>
#include <new>
#include <numeric>
#include <set>
#include <system_error>
#include <thread>

#include "chunkdb/logging.hpp"
#include "server_slots_test_utils.hpp"
#include "feed_slots.hpp"
#include "slot_watch.hpp"
#include "server_feed.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "statement_control.hpp"
#include "test_utils.hpp"
#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/bio.h>
#include <openssl/pem.h>
#endif

namespace chunkdb {
struct SlotAckDeadlineTestAccess {
    static bool Publish(SlotWatch& watch, const std::shared_ptr<const FeedEntry>& entry) { return watch.Publish(entry); }
    static auto ProjectArchive(SlotWatch& watch, const std::shared_ptr<const FeedEntry>& entry) {
        return watch.ProjectArchiveChange({entry});
    }
    static void Sent(SlotWatch& watch, std::uint64_t revision, std::chrono::steady_clock::time_point now) {
        watch.SentAt(revision, now);
    }
    static bool Expire(SlotWatch& watch, std::chrono::steady_clock::time_point now) { return watch.ExpireAckDeadline(now); }
    static void Disconnect(SlotWatch& watch, std::chrono::steady_clock::time_point now) { watch.CancelAt(now); }
    static std::shared_ptr<FeedSlotGroup> Group(SlotWatch& watch) { return watch.generation_.lock()->group.lock(); }
    static void UseTransport(SlotWatch& watch) { watch.member_transport_ = true; }
    static std::chrono::steady_clock::time_point DisconnectedAt(SlotWatch& watch) {
        std::lock_guard lock(watch.mutex_);
        return watch.disconnected_at_.value();
    }
    static auto Deadline(const SlotWatch& watch) { return watch.AckDeadline(); }
    static std::size_t Count(const SlotWatch& watch) { std::lock_guard lock(watch.mutex_); return watch.receipts_.size(); }
    static std::size_t Charged(const SlotWatch& watch) { return watch.table_bytes_->load(std::memory_order_acquire); }
    static std::size_t Unsent(const SlotWatch& watch) { std::lock_guard lock(watch.mutex_); return watch.unsent_; }
    static std::size_t Excess(const SlotWatch& watch) { return watch.pool_->bytes.load(std::memory_order_acquire); }
    static constexpr std::size_t kReceipt = SlotWatch::kReceiptBytes;
    static std::size_t PreparedSize(const SlotWatch& watch) { return watch.prepared_ ? watch.prepared_->size : 0U; }
    static FeedSubscription& Live(SlotWatch& watch) { return *watch.live_; }
    static bool WorkBatch(SlotWatch& watch) { return watch.WorkBatch(); }
    static void ObserveBatches(SlotWatch& watch) { watch.metrics_ = std::make_shared<SlotDeliveryMetrics>(); }
    static std::uint64_t BatchChanges(const SlotWatch& watch, bool archived) {
        return watch.metrics_->values[archived ? SlotDeliveryMetrics::kReadyArchiveChanges : SlotDeliveryMetrics::kReadyLiveChanges].load();
    }
    static std::size_t TakeBatch(SlotWatch& watch, std::span<SlotWatch::Output> batch, std::size_t quota) {
        return watch.TakeBatch(batch, quota);
    }
    static const SlotWatch::Output* QueuedOutput(const SlotWatch& watch, std::size_t offset) {
        std::lock_guard lock(watch.mutex_);
        return offset < watch.output_size_ ? &watch.output_[watch.OutputIndex(offset)] : nullptr;
    }
    static std::vector<std::size_t> CacheArchive(SlotWatch& watch, FeedArchiveReader& reader, std::string* wire = nullptr) {
        assert(!watch.joined_);
        if (!watch.archive_history_) watch.archive_history_ = std::make_shared<SlotWatch::ArchiveHistory>();
        watch.StartSharedPass();
        std::vector<std::size_t> sizes;
        while (auto entry = reader.Next()) {
            assert(entry->protocol_frame);
            sizes.push_back(entry->protocol_frame->size());
            if (wire) wire->append(*entry->protocol_frame);
            const bool stored = watch.archive_history_->Append(watch.archive_pass_, {std::move(entry)}, watch.budget());
            assert(stored);
        }
        watch.archive_pass_->can_lower_start = false;
        return sizes;
    }
    // Stands in for other output charged to the table's within-share counter.
    static void ChargeTable(SlotWatch& watch, std::size_t bytes) { watch.table_bytes_->fetch_add(bytes, std::memory_order_acq_rel); }
    static void ReleaseTable(SlotWatch& watch, std::size_t bytes) { watch.table_bytes_->fetch_sub(bytes, std::memory_order_acq_rel); }
    static std::shared_ptr<const std::string> Prepared(const SlotWatch& watch) {
        return watch.prepared_ && watch.prepared_->built ? watch.prepared_->next.back().bytes : nullptr;
    }
    static void Hook(SlotWatch& watch, FeedDeliveryTestHook* hook) { watch.hook_.store(hook, std::memory_order_release); }
    static std::uint64_t Acked(const SlotWatch& watch) { std::lock_guard lock(watch.mutex_); return watch.acknowledged_; }
    // Worker-only: read it between WorkStep calls on the worker's thread.
    static std::uint64_t Cursor(const SlotWatch& watch) { return watch.cursor_.revision; }
    static void ProgressDue(SlotWatch& watch) { watch.next_progress_ = {}; }
};
struct AckDeadlineIoTestAccess {
    static void OpenQueuedArchives(FeedIo& io, std::size_t expected = 1U) {
        assert(io.archive_jobs_.size() == expected);
        io.archive_stop_ = true;
        io.OpenSlotArchives(0U);
        io.archive_stop_ = false;
    }
    static void SharedArchiveFailure(ChunkServer& server, const std::shared_ptr<SlotWatch>& older,
        const std::shared_ptr<SlotWatch>& later, std::uint64_t expected) {
        const auto io = std::make_shared<FeedIo>(server);
        for (const auto& state : {older, later}) {
            auto reservation = io->ReserveSlot();
            assert(reservation);
            reservation->Publish(state);
            assert(state->Activate());
            assert(!state->WorkStep());
        }
        OpenQueuedArchives(*io);
        // Force the later watch to drive the shared reader into the old WAL.
        assert(later->WorkStep() && !later->Finished());
        assert(!later->WorkStep());
        OpenQueuedArchives(*io);
        assert(later->WorkStep() && !later->Finished());
        bool delivered = false;
        while (auto output = later->Take(4096U)) {
            assert(!output->close);
            if (output->revision) {
                assert(!delivered && output->revision == expected);
                delivered = true;
            }
            later->Consumed(output->bytes->size());
        }
        assert(delivered);
        assert(older->WorkStep() && older->Finished());
        const auto terminal = older->Take(4096U, true);
        assert(terminal && terminal->close && terminal->bytes->starts_with("-ERR INTERNAL"));
        older->Consumed(terminal->bytes->size());
        later->Cancel();
        assert(later->WorkStep() && later->Finished());
    }
    static void SharedArchiveJoinLead(ChunkServer& server, const std::shared_ptr<SlotWatch>& older,
        const std::shared_ptr<SlotWatch>& near_watch, const std::shared_ptr<SlotWatch>& far_watch, bool adopt_first, bool descending,
        std::uint64_t expected) {
        const auto io = std::make_shared<FeedIo>(server);
        const auto attach = [&](const std::shared_ptr<SlotWatch>& state) {
            auto reservation = io->ReserveSlot();
            assert(reservation);
            reservation->Publish(state);
            assert(state->Activate());
            return state->WorkStep();
        };
        if (descending) {
            assert(!attach(far_watch));
            assert(!attach(near_watch) && io->archive_jobs_.size() == 1U);
            // The oldest cursor is within 64 of the lowered start. It
            // would leave the first watch more than 64 revisions ahead.
            assert(!attach(older) && io->archive_jobs_.size() == 2U);
        } else {
            assert(!attach(older));
            if (adopt_first) {
                OpenQueuedArchives(*io);
                assert(older->WorkStep() && !older->Finished());
            }
            assert(attach(near_watch) == adopt_first);
            assert(io->archive_jobs_.size() == (adopt_first ? 0U : 1U));
            assert(!attach(far_watch));
            OpenQueuedArchives(*io, adopt_first ? 1U : 2U);
            assert(far_watch->WorkStep() && !far_watch->Finished());
            bool delivered = false;
            while (auto output = far_watch->Take(4096U)) {
                assert(!output->close);
                if (output->revision) {
                    assert(!delivered && output->revision == expected);
                    delivered = true;
                }
                far_watch->Consumed(output->bytes->size());
            }
            assert(delivered);
        }
        for (const auto& state : {older, near_watch, far_watch}) {
            state->Cancel();
            assert(state->WorkStep() && state->Finished());
        }
    }
    static void PartialSlotBatch(ChunkServer& server, const std::shared_ptr<SlotWatch>& slot,
        std::uint64_t first, std::uint64_t second) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.slot_watch = slot;
        const auto bytes = std::make_shared<const std::string>("frame");
        for (const auto revision : {first, second}) {
            auto progress = std::make_shared<FeedEntry>();
            progress->kind = FeedEntry::Kind::kProgress;
            progress->position = {slot->position().epoch, revision};
            progress->protocol_frame = bytes;
            assert(SlotAckDeadlineTestAccess::Publish(*slot, progress));
            io.Pull(watch, slot->budget());
        }
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == 2U * bytes->size());
        io.Advance(watch, bytes->size() + 1U);
        assert(watch.offset == 1U && slot->Ack(first) == SlotWatch::AckResult::kAccepted);
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == bytes->size() - 1U);
        bool rejected = false;
        try { (void)slot->Ack(second); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
        io.Advance(watch, watch.bytes);
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == 0U);
        assert(slot->Ack(second) == SlotWatch::AckResult::kAccepted);
    }
#ifndef _WIN32
    static void ArchiveScatter(ChunkServer& server, const std::shared_ptr<SlotWatch>& slot, FeedArchiveReader& reader,
        std::uint64_t last, int socket, int peer) {
        struct ObserveWrite : FeedDeliveryTestHook {
            std::size_t offered = 0U, limit = 64U * 1024U;
            std::size_t PlainSlotWriteLimit(std::size_t) const noexcept override { return limit; }
            void Run(Point point, std::size_t count) override {
                if (point == Point::kBeforePlainFeedWrite) offered = count;
            }
        } hook;
        const auto io = std::make_shared<FeedIo>(server);
        auto reservation = io->ReserveSlot();
        assert(reservation);
        reservation->Publish(slot);
        assert(slot->Activate());
        std::string expected_wire;
        const auto sizes = SlotAckDeadlineTestAccess::CacheArchive(*slot, reader, &expected_wire);
        assert(slot->WorkStep()); // Establish the schema before queuing the wide prefix.
        while (const auto output = slot->Take(kDefaultFeedBufferBytes)) slot->Consumed(output->bytes->size());

        constexpr std::size_t queued = 80U;
        assert(sizes.size() > queued + 1U);
        const auto prefix = std::span{sizes}.subspan(1U, queued);
        const auto quota = std::accumulate(prefix.begin(), prefix.end(), std::size_t{0U});
        expected_wire.erase(0U, sizes.front());
        slot->SetQuota(quota);
        assert(SlotAckDeadlineTestAccess::WorkBatch(*slot));
        assert(!SlotAckDeadlineTestAccess::WorkBatch(*slot)); // Exhausted byte credit.
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == quota);
        assert(SlotAckDeadlineTestAccess::Cursor(*slot) < last);

        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->socket = socket;
        watch.connection->record = std::make_shared<ConnectionRecord>();
        watch.connection->session.slot_watch = slot;
        watch.read_again = false;
        watch.share = quota + 128U;
        io->hook_.store(&hook, std::memory_order_release);
        auto& [token, work] = *io->slots_.begin();
        auto& table = io->slot_tables_.begin()->second;
        const auto run_notified = [&](bool credit) {
            // Drive the worker only on Serve's signal. This isolated feed
            // owner has no publication, timer or sweep to rescue a missed wake.
            assert(io->catchup_pending_ && work.pending && table.credit == credit);
            io->catchup_pending_ = work.pending = table.credit = false;
            return SlotAckDeadlineTestAccess::WorkBatch(*slot);
        };
        std::array<char, 4096U> buffer{};
        const auto read_bytes = [&](std::size_t bytes, std::string* destination = nullptr) {
            while (bytes != 0U) {
                const auto got = recv(peer, buffer.data(), std::min(bytes, buffer.size()), 0);
                if (got < 0 && errno == EINTR) continue;
                assert(got > 0);
                const auto size = static_cast<std::size_t>(got);
                if (destination) destination->append(buffer.data(), size);
                bytes -= size;
            }
        };

        const int small = 4096;
        assert(setsockopt(socket, SOL_SOCKET, SO_SNDBUF, &small, sizeof(small)) == 0);
        std::size_t filled = 0U;
        for (const auto size : {buffer.size(), std::size_t{1U}}) {
            // Fill any space left by the large sends with single bytes.
            for (;;) {
                const auto sent = send(socket, buffer.data(), size, 0);
                if (sent < 0 && errno == EINTR) continue;
                if (sent < 0) { assert(errno == EAGAIN || errno == EWOULDBLOCK); break; }
                assert(sent > 0);
                filled += static_cast<std::size_t>(sent);
            }
        }
        assert(filled > 0U && io->Serve(watch, token, 0));
        const auto maximum = sysconf(_SC_IOV_MAX);
        const auto expected = maximum > 0 ? std::min(queued, static_cast<std::size_t>(maximum)) : 64U;
        assert(hook.offered == expected && watch.write_blocked && watch.offset == 0U);
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == quota);
        assert(!run_notified(false)); // Pulled queue space, with every byte still charged.

        read_bytes(filled);
        const int large = 65536;
        assert(setsockopt(socket, SOL_SOCKET, SO_SNDBUF, &large, sizeof(large)) == 0);
        hook.limit = 1U;
        assert(io->Serve(watch, token, POLLOUT) && watch.offset == 1U);
        assert(SlotAckDeadlineTestAccess::Unsent(*slot) == quota - 1U);
        std::string received;
        read_bytes(1U, &received);
        assert(!run_notified(true));

        hook.limit = 64U * 1024U;
        while (received.size() < expected_wire.size()) {
            const auto before = SlotAckDeadlineTestAccess::Unsent(*slot);
            assert(io->Serve(watch, token, POLLOUT));
            const auto after = SlotAckDeadlineTestAccess::Unsent(*slot);
            assert(after < before);
            read_bytes(before - after, &received);
            (void)run_notified(true);
        }
        assert(received == expected_wire && SlotAckDeadlineTestAccess::Unsent(*slot) == 0U);
        assert(SlotAckDeadlineTestAccess::Cursor(*slot) == last);
        assert(slot->Ack(last) == SlotWatch::AckResult::kAccepted);
        slot->Unwatch();
        assert(slot->WorkStep() && slot->Finished());
    }
#endif
    static void RebalancingMember(ChunkServer& server, const std::shared_ptr<SlotWatch>& slot,
        const std::function<void()>& fence) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.slot_watch = slot;
        io.Pull(watch, 4096U);
        assert(!watch.output.empty() && watch.offset == 0U);
        const auto deadline = io.WriteDeadline(watch);
        assert(deadline);
        fence();
        assert(slot->Rebalancing() && !slot->Finished());
        io.Pull(watch, 4096U);
        assert(!io.WriteDeadline(watch)); // The poller must not wake for the stale deadline either.
        assert(!io.ExpireStalledWrite(watch, *deadline + std::chrono::seconds(1)) && !watch.dead);
        assert(slot->WorkStep() && slot->Finished());
        io.Pull(watch, 4096U);
        assert(watch.unwatch && watch.return_ready && !watch.close && watch.output.size() == 1U);
        assert(watch.output.front().bytes->starts_with(">3\r\n$9\r\nrebalance\r\n"));
        io.Advance(watch, watch.bytes);
        assert(slot->ReleaseConnectionForReturn());
    }
    static void DrainMemberLeave(ChunkServer& server, const std::shared_ptr<SlotWatch>& slot, std::uint64_t revision) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.slot_watch = slot;
        watch.unwatch = true;
        io.Pull(watch, 4096U);
        assert(!watch.close && watch.return_ready && watch.output.size() >= 2U);
        assert(watch.output[watch.output.size() - 2U].revision == revision);
        assert(*watch.output.back().bytes == "+OK\r\n");
        io.Advance(watch, watch.bytes);
        assert(watch.output.empty() && slot->ReleaseConnectionForReturn());
    }
    static void StalledMember(ChunkServer& server, const std::shared_ptr<SlotWatch>& slot, std::chrono::milliseconds timeout) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.slot_watch = slot;
        io.Pull(watch, slot->budget());
        assert(!watch.output.empty() && watch.excess_frames == 0U && watch.write_progress);
        const auto first = *watch.write_progress;
        io.Advance(watch, 1U);
        assert(watch.offset == 1U && watch.write_progress && *watch.write_progress >= first);
        const auto progress = *watch.write_progress;
        assert(!io.ExpireStalledWrite(watch, progress + timeout - std::chrono::milliseconds(1)));
        assert(io.ExpireStalledWrite(watch, progress + timeout) && watch.dead);
        assert(!io.ReadyToEnd(watch) && slot->WorkStep());
        assert(io.ReadyToEnd(watch));
        slot->SocketClosed(); // Same cancellation and retirement as the real transport.
        io.ReleaseOutput(watch, slot);
        assert(!watch.write_progress);
    }
    static void PendingClose(ChunkServer& server, const std::shared_ptr<SlotWatch>& state, bool partial, bool tls_retry) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>(); watch.connection->session.slot_watch = state;
        while (auto output = state->Take(1024U * 1024U))
            io.Queue(watch, output->bytes, output->revision, output->charged);
        assert(!watch.output.empty());
        if (partial) { watch.offset = 1U; --watch.bytes; state->Consumed(1U); }
        if (tls_retry) watch.write_size = 1; // A pinned buffer must never be replaced, even at offset zero.
        assert(SlotAckDeadlineTestAccess::Expire(*state, std::chrono::steady_clock::now() + std::chrono::hours(1)));
        state->Activate(); state->WorkStep(); assert(state->AckTimedOut());
        io.Pull(watch, 4096U);
        if (partial || tls_retry) { assert(watch.dead); return; }
        assert(watch.close && watch.close_immediate && watch.output.size() == 1U);
        assert(watch.output.front().bytes->starts_with("-ERR TIMEOUT reason=ack_timeout"));
        state->Consumed(watch.output.front().bytes->size());
    }
    // `holder` holds an admitted pool batch; `waiter` waits for the pool with `entry`.
    static void StalledWrite(ChunkServer& server, const std::shared_ptr<SlotWatch>& holder, const std::shared_ptr<SlotWatch>& waiter,
        const std::shared_ptr<const FeedEntry>& entry, std::chrono::milliseconds timeout) {
        using std::chrono::steady_clock;
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>(); watch.connection->session.slot_watch = holder;
        io.Pull(watch, 1024U);
        assert(watch.excess_frames != 0U);
        // Writes spaced half a timeout apart, simulated by moving the last progress
        // back: together they span two timeouts, and each restarts the clock.
        for (int write = 0; write < 4; ++write) {
            *watch.write_progress -= timeout / 2;
            assert(!io.ExpireStalledWrite(watch, steady_clock::now()));
            const auto before = steady_clock::now();
            io.Advance(watch, 1U);
            assert(watch.write_progress && *watch.write_progress >= before);
        }
        const auto progress = *watch.write_progress;
        assert(io.Deadline(watch) == progress + timeout);
        assert(!io.ExpireStalledWrite(watch, progress + timeout - std::chrono::milliseconds(1)) && !watch.dead);
        assert(!SlotAckDeadlineTestAccess::Publish(*waiter, entry)); // The pool is still held.
        // No progress for the whole timeout: the watch is closed once.
        assert(io.ExpireStalledWrite(watch, progress + timeout) && watch.dead);
        assert(!io.ExpireStalledWrite(watch, progress + 2 * timeout));
        io.ReleaseOutput(watch, holder); // As the close path does.
        assert(SlotAckDeadlineTestAccess::Excess(*holder) == 0U);
        assert(SlotAckDeadlineTestAccess::Publish(*waiter, entry));
    }
    // An ordinary CHUNKS watch whose socket has not taken its output merges
    // the next pushes into one frame. `write(value, x)` commits
    // `SET BLOCK x 0 IN t n = value` and returns its revision.
    static void LaggingChunks(ChunkServer& server, Table& table, const std::function<std::uint64_t(unsigned, int)>& write) {
        constexpr std::size_t share = 1024U * 1024U;
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.watch = table.SubscribeFeed({.chunks = true});
        watch.next_progress = std::chrono::steady_clock::now() + std::chrono::hours(1);
        auto reference = table.SubscribeFeed({.chunks = true});
        const auto pull_until = [&](const auto& done) {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            for (;;) {
                io.Pull(watch, share);
                if (done()) return;
                if (std::chrono::steady_clock::now() > deadline) throw std::runtime_error("the CHUNKS watch did not pull its pushes");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
        const auto first = write(1U, 0);
        pull_until([&] { return !watch.output.empty(); });
        const auto first_entry = feed_test::Next(*reference);
        assert(first_entry->position.revision == first && watch.output.size() == 1U);
        assert(*watch.output.front().bytes == *first_entry->protocol_frame);
        // The socket has not taken that frame: two pushes of chunk (0,0) and one of (1,0) merge.
        const auto a = write(2U, 0), b = write(3U, 4), last = write(4U, 1);
        pull_until([&] { return watch.connection->session.watch->position().revision == last; });
        assert(watch.output.size() == 1U && !watch.merge.empty() && !watch.held);
        const auto at_a = feed_test::Next(*reference), at_b = feed_test::Next(*reference), at_last = feed_test::Next(*reference);
        assert(at_a->position.revision == a && at_b->position.revision == b && at_last->position.revision == last);
        FeedEntry expected = *at_a;
        expected.position = at_last->position; expected.commit_time_ms = at_last->commit_time_ms; expected.user = at_last->user;
        expected.chunk_forms = {at_last->chunk_forms.at(0), at_b->chunk_forms.at(0)};
        io.Advance(watch, watch.bytes); // The socket took the first frame.
        io.Pull(watch, share);
        assert(watch.output.size() == 1U && watch.merge.empty());
        assert(*watch.output.front().bytes == EncodeFeedEntry(expected));
        // A watch whose socket keeps up receives each push.
        io.Advance(watch, watch.bytes);
        const auto next = write(5U, 0);
        pull_until([&] { return !watch.output.empty(); });
        const auto own = feed_test::Next(*reference);
        assert(own->position.revision == next && watch.output.size() == 1U && *watch.output.front().bytes == *own->protocol_frame);
    }
    static void OrdinaryBatchBackpressure(ChunkServer& server, Table& table) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.watch = table.SubscribeFeed();
        auto reference = table.SubscribeFeed();
        const auto write = [&](std::uint64_t value) {
            {
                auto lease = table.Acquire();
                lease->store().SetBlock(0, 0, {{"n", value}});
            }
            return feed_test::Next(*reference);
        };
        const auto first = write(1U), second = write(2U), third = write(3U);
        const auto share = first->protocol_frame->size() + second->protocol_frame->size() + third->protocol_frame->size();
        FeedIo::WireBatch frames;
        io.Pull(watch, share, &frames);
        assert(frames.size() == 3U && watch.output.empty() && watch.bytes == 0U);
        assert(frames[0].bytes == first->protocol_frame && frames[1].bytes == second->protocol_frame &&
            frames[2].bytes == third->protocol_frame);
        io.AdvanceOrdinary(watch, frames, first->protocol_frame->size() + 1U);
        assert(watch.output.size() == 2U && watch.offset == 1U && watch.output.front().bytes == second->protocol_frame);
        assert(watch.bytes == share - first->protocol_frame->size() - 1U);
        // A full share cannot accept the fourth push. Finish the partial
        // second push, discard the unsent third push and signal the gap once.
        const auto fourth = write(4U);
        io.Pull(watch, watch.bytes);
        assert(watch.output.size() == 2U && watch.offset == 1U && watch.output.front().bytes == second->protocol_frame);
        const auto& resync = *watch.output.back().bytes;
        assert(resync == EncodeFeedResync(fourth->position, std::nullopt));
        assert(watch.bytes == second->protocol_frame->size() - 1U + resync.size());
        assert(watch.connection->session.watch->position() == fourth->position);
        io.Advance(watch, watch.bytes);
        const auto last = write(5U);
        frames = {};
        io.Pull(watch, share, &frames);
        assert(frames.size() == 1U && frames.front().bytes == last->protocol_frame);
        io.AdvanceOrdinary(watch, frames, last->protocol_frame->size());
        assert(watch.output.empty() && watch.bytes == 0U && !watch.connection->session.watch->Next());
    }
    static void ChannelScanYields(ChunkServer& server, Table& table) {
        constexpr std::size_t share = 1024U * 1024U;
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.watch = table.SubscribeFeed({.channels = {"audit"}});
        watch.next_progress = std::chrono::steady_clock::now() + std::chrono::hours(1);
        auto reference = table.SubscribeFeed();
        const auto write = [&](std::uint64_t value, const FeedMessage* message = nullptr) {
            {
                auto lease = table.Acquire();
                ScopedWriteMessage publishing(message);
                lease->store().SetBlock(0, 0, {{"n", value}});
            }
            return feed_test::Next(*reference);
        };
        for (std::uint64_t value = 1U; value < 64U; ++value) (void)write(value);
        const auto batch_end = write(64U)->position;
        (void)write(65U);
        const FeedMessage audit{"audit", "kept"};
        const auto kept = write(66U, &audit);
        // Every revision is already in the ring. The first batch must leave
        // a local continuation even though it could not produce a frame.
        io.Pull(watch, share);
        assert(watch.connection->session.watch->position() == batch_end && watch.output.empty());
        assert(watch.pull_again);
        watch.pull_again = false; // Serve clears this flag before calling Pull again.
        io.Pull(watch, share);
        assert(watch.connection->session.watch->position() == kept->position);
        assert(watch.output.size() == 1U && *watch.output.front().bytes == *kept->protocol_frame);
        assert(!watch.pull_again);
    }
    static void ChannelCatchUpKeepsRunning(ChunkServer& server, const std::shared_ptr<SlotWatch>& state,
        std::uint64_t revision) {
        const auto io = std::make_shared<FeedIo>(server);
        struct WaitObserver final : FeedDeliveryTestHook {
            std::function<void()> before_wait;
            void Run(Point point, std::size_t) override {
                if (point == Point::kBeforeCatchUpWait) before_wait();
            }
        } observer;
        unsigned waits = 0U;
        bool delivered = false;
        observer.before_wait = [&] {
            if (++waits == 1U) return; // The initial wake starts the worker.
            while (auto output = state->Take(1024U * 1024U)) {
                if (output->revision == revision && output->bytes->ends_with("$5\r\naudit\r\n$4\r\nkept\r\n"))
                    delivered = true;
                state->Consumed(output->bytes->size());
            }
            // End the fixture at the first attempted wait after work began.
            // If a full batch does not reschedule, the matching frame is absent.
            io->catchup_stop_ = true;
        };
        auto reservation = io->ReserveSlot();
        assert(reservation);
        reservation->Publish(state);
        assert(state->Activate());
        // Queue the shared discovery and drain it inline before the isolated
        // catch-up loop starts. Archive readiness supplies its initial wake.
        assert(!state->WorkStep());
        OpenQueuedArchives(*io);
        io->hook_.store(&observer, std::memory_order_release);
        io->CatchUp();
        io->hook_.store(nullptr, std::memory_order_release);
        assert(waits == 2U && delivered);
    }
    static void WatchAreaAfterBufferedChunks(ChunkServer& server, Table& table, bool shrink_share,
        const std::function<std::uint64_t(unsigned, int)>& write) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.watch = table.SubscribeFeed({.areas = {{{0, 0}, {1, 0}}}, .chunks = true});
        watch.share = 1024U * 1024U;
        watch.next_progress = std::chrono::steady_clock::now() + std::chrono::hours(1);
        auto reference = table.SubscribeFeed({.chunks = true});
        const auto commit = [&](unsigned value, int x) {
            const auto revision = write(value, x);
            auto entry = feed_test::Next(*reference);
            assert(entry->position.revision == revision && entry->protocol_frame);
            return entry;
        };
        const auto queued = commit(1U, 0);
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 1U && *watch.output.front().bytes == *queued->protocol_frame);

        (void)commit(2U, 0);
        const auto merged = commit(3U, 0);
        const auto held = commit(4U, 4);
        // Each push fits alone, but there is no room to coalesce both chunks.
        io.Pull(watch, std::max(merged->protocol_frame->size(), held->protocol_frame->size()));
        assert(!watch.merge.empty() && watch.held && watch.held->position == held->position);
        constexpr std::string_view lines = "WATCH AREA 2 0 TO 2 0\r\nUNWATCH\r\n";
        watch.connection->pending.append(lines.data(), lines.size());
        io.Read(watch);
        assert(watch.output.size() == 1U && !watch.unwatch);
        const auto next = commit(5U, 8);
        const auto check_reply = [&] {
            assert(watch.output.front().bytes->starts_with("%2\r\n"));
            assert(watch.output.front().bytes->ends_with("$8\r\nrevision\r\n:" + std::to_string(held->position.revision) + "\r\n"));
        };

        io.Advance(watch, watch.bytes);
        io.Read(watch); // The pipelined UNWATCH still waits behind the replacement.
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 1U && *watch.output.front().bytes == *merged->protocol_frame);
        io.Advance(watch, watch.bytes);
        if (shrink_share) {
            // The held old-area push no longer fits after another watch joins.
            io.Pull(watch, held->protocol_frame->size() - 1U);
            assert(watch.output.size() == 2U);
            check_reply();
            assert(watch.output.back().bytes->starts_with(">5\r\n$6\r\nresync\r\n"));
            return;
        }
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 1U && *watch.output.front().bytes == *held->protocol_frame);
        io.Advance(watch, watch.bytes);
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 1U);
        check_reply();
        io.Advance(watch, watch.bytes);
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 1U && *watch.output.front().bytes == *next->protocol_frame);
        io.Read(watch);
        assert(watch.unwatch && watch.output.size() == 2U && *watch.output.back().bytes == "+OK\r\n");
    }
    static void WatchAreaReplySurvivesResync(ChunkServer& server, Table& table, const std::function<std::uint64_t()>& write) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>();
        watch.connection->session.watch = table.SubscribeFeed();
        watch.share = 128U; // Accept one control, then pause reads until its reply drains.
        auto reference = table.SubscribeFeed();
        constexpr std::string_view line = "WATCH AREA 0 0 TO 0 0\r\n";
        watch.connection->pending.append(line.data(), line.size());
        io.Read(watch);
        assert(watch.output.size() == 1U && watch.output.front().bytes->starts_with("%2\r\n"));
        const auto reply = watch.output.front().bytes;

        const auto revision = write();
        const auto entry = feed_test::Next(*reference);
        assert(entry->position.revision == revision && EncodeFeedEntry(*entry).size() > watch.share);
        io.Pull(watch, watch.share);
        assert(watch.output.size() == 2U && watch.output.front().bytes == reply);
        assert(watch.output.back().bytes->starts_with(">5\r\n$6\r\nresync\r\n"));
    }
#ifdef CHUNKDB_WITH_OPENSSL
    // A server TLS session whose peer is a memory pipe smaller than one record,
    // so SSL_write blocks without any socket or reader scheduling.
    static void TlsWriteCap(ChunkServer& server) {
        auto* server_context = SSL_CTX_new(TLS_server_method());
        auto* client_context = SSL_CTX_new(TLS_client_method());
        const auto& cert_pem = test::TestTls().cert_pem;
        const auto& key_pem = test::TestTls().key_pem;
        auto* cert_bio = BIO_new_mem_buf(cert_pem.data(), static_cast<int>(cert_pem.size()));
        auto* key_bio = BIO_new_mem_buf(key_pem.data(), static_cast<int>(key_pem.size()));
        auto* cert = PEM_read_bio_X509(cert_bio, nullptr, nullptr, nullptr);
        auto* key = PEM_read_bio_PrivateKey(key_bio, nullptr, nullptr, nullptr);
        assert(server_context && client_context && cert && key);
        assert(SSL_CTX_use_certificate(server_context, cert) == 1 && SSL_CTX_use_PrivateKey(server_context, key) == 1);
        auto* server_tls = SSL_new(server_context);
        auto* client_tls = SSL_new(client_context);
        BIO* server_bio = nullptr;
        BIO* client_bio = nullptr;
        assert(BIO_new_bio_pair(&server_bio, 8192, &client_bio, 8192) == 1);
        SSL_set_bio(server_tls, server_bio, server_bio);
        SSL_set_bio(client_tls, client_bio, client_bio);
        SSL_set_accept_state(server_tls); SSL_set_connect_state(client_tls);
        for (int step = 0; step < 100 && !(SSL_is_init_finished(server_tls) && SSL_is_init_finished(client_tls)); ++step) {
            (void)SSL_do_handshake(client_tls); (void)SSL_do_handshake(server_tls);
        }
        assert(SSL_is_init_finished(server_tls) && SSL_is_init_finished(client_tls));
        std::string received;
        const auto drain = [&] {
            std::array<char, 4096> buffer{};
            for (;;) {
                const auto count = SSL_read(client_tls, buffer.data(), static_cast<int>(buffer.size()));
                if (count <= 0) { ERR_clear_error(); return; }
                received.append(buffer.data(), static_cast<std::size_t>(count));
            }
        };
        {
            FeedIo io(server);
            FeedIo::Watch watch;
            watch.connection = std::make_shared<ServerConnection>(); watch.connection->tls = server_tls;
            const auto frame = std::make_shared<const std::string>(64U * 1024U, 'x');
            io.Queue(watch, frame);
            io.Write(watch);
            // The first call passed one record and blocked with that length pinned.
            assert(!watch.dead && watch.offset == 0U && watch.write_size == 16384 && watch.write_wait == POLLOUT);
            for (int round = 0; round < 64 && !watch.output.empty(); ++round) {
                const auto offset = watch.offset;
                drain();
                // OpenSSL refuses a retry with another buffer or length, so success proves both are reused.
                io.Write(watch);
                assert(!watch.dead);
                const auto written = (watch.output.empty() ? frame->size() : watch.offset) - offset;
                assert(written <= 16384U && (watch.output.empty() || watch.write_size == 0 || watch.write_size <= 16384));
            }
            drain();
            assert(watch.output.empty() && received == *frame);
            watch.connection->tls = nullptr;
        }
        SSL_free(server_tls); SSL_free(client_tls);
        SSL_CTX_free(server_context); SSL_CTX_free(client_context);
        X509_free(cert); EVP_PKEY_free(key); BIO_free(cert_bio); BIO_free(key_bio);
    }
#endif
    // `state` holds one admitted excess-pool batch of `size` bytes, nothing else.
    static void ExcessQueue(ChunkServer& server, const std::shared_ptr<SlotWatch>& state, std::size_t size, std::size_t budget) {
        FeedIo io(server);
        FeedIo::Watch watch;
        watch.connection = std::make_shared<ServerConnection>(); watch.connection->session.slot_watch = state;
        // Uncharged replies leave less than the batch of the budget's room.
        const auto reply = budget - size + 1U;
        io.Queue(watch, std::make_shared<const std::string>(reply, 'x'));
        const auto before = std::chrono::steady_clock::now();
        io.Pull(watch, 1024U);
        assert(!state->Take(std::numeric_limits<std::size_t>::max())); // The whole accepted batch was taken.
        assert(watch.output.size() >= 2U && watch.excess_frames == watch.output.size() - 1U);
        assert(watch.write_progress && *watch.write_progress >= before); // The no-progress clock started.
        // A partly written batch dropped with its connection releases the pool at once.
        io.Advance(watch, reply + 1U);
        assert(SlotAckDeadlineTestAccess::Excess(*state) == size - 1U);
        io.ReleaseOutput(watch, state);
        assert(watch.output.empty() && watch.excess_frames == 0U);
        assert(SlotAckDeadlineTestAccess::Excess(*state) == 0U && SlotAckDeadlineTestAccess::Charged(*state) == 0U);
    }
    // A closing watch writes nothing while the worker releases its slot, so
    // its output deadline waits; a lost right leaves no excess frames behind.
    static void ClosingOutputDeadline(ChunkServer& server, const std::filesystem::path& users_dir, std::chrono::milliseconds timeout) {
        FeedIo io(server);
        const auto excess = std::make_shared<const std::string>("excess");
        FeedIo::Watch closing;
        closing.connection = std::make_shared<ServerConnection>();
        io.Queue(closing, excess, {}, false, true);
        const auto progress = *closing.write_progress;
        assert(io.Deadline(closing) == progress + timeout);
        closing.closing = true;
        assert(io.Deadline(closing) == std::chrono::steady_clock::time_point::max());
        assert(!io.ExpireStalledWrite(closing, progress + 2 * timeout) && !closing.dead);
        closing.closing = false; // The worker finished: the deadline applies again.
        assert(io.ExpireStalledWrite(closing, progress + timeout) && closing.dead);
        const auto users = test::MakeUsers(users_dir, "admin", "secret");
        FeedIo::Watch lost;
        lost.connection = std::make_shared<ServerConnection>();
        // An unknown user at a later generation: the next check finds the right gone.
        lost.connection->session.watch_right = std::make_shared<ReadRightCheck>(users, "reader", 0U, "t", users->Generation() + 1U);
        io.Queue(lost, excess, {}, false, true);
        assert(!io.Permitted(lost) && lost.close_immediate && lost.output.size() == 1U && lost.excess_frames == 0U);
        assert(io.Deadline(lost) == std::chrono::steady_clock::time_point::max());
        // Only the reply remains, however long the worker takes to finish.
        assert(!lost.write_progress && !io.ExpireStalledWrite(lost, progress + 2 * timeout) && !lost.dead);
    }
};
std::shared_ptr<SlotWatch> FeedDeliveryTestAccess::Member(ChunkServer& server, std::string_view name) {
    const auto io = server.FeedIoHandle();
    std::lock_guard lock(io->catchup_mutex_);
    const auto found = std::find_if(io->slots_.begin(), io->slots_.end(), [&](const auto& entry) {
        const auto& slot = entry.second.state;
        return slot->options_.member && *slot->options_.member == name && !slot->Finished();
    });
    return found == io->slots_.end() ? nullptr : found->second.state;
}

bool FeedDeliveryTestAccess::Kill(ChunkServer& server, std::uint64_t id) {
    std::shared_ptr<ServerConnection> connection;
    {
        std::lock_guard lock(server.connections_mutex_);
        const auto found = server.connections_.find(id);
        if (found != server.connections_.end()) connection = found->second.lock();
    }
    return connection && connection->session.connection_controls->kill(SessionControlAccess{.admin_all = true}, id);
}

// The peer must have stopped reading. A fixed send buffer turns off
// autotuning, and filler bytes fill it, so the next write blocks on every
// host. The filler corrupts the stream; the peer never reads it again.
std::size_t FeedDeliveryTestAccess::FillPeerSendQueue(ChunkServer& server, std::uint16_t peer_port) {
    std::lock_guard lock(server.active_clients_mutex_);
    for (const auto client : server.active_clients_) {
        const auto socket = static_cast<slot_socket_test::Socket>(client);
        sockaddr_in peer{};
#ifdef _WIN32
        int length = sizeof(peer);
#else
        socklen_t length = sizeof(peer);
#endif
        if (getpeername(socket, reinterpret_cast<sockaddr*>(&peer), &length) != 0 || ntohs(peer.sin_port) != peer_port) continue;
        const int buffer = 65536;
        if (setsockopt(socket, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<const char*>(&buffer), sizeof(buffer)) != 0)
            throw std::runtime_error("send buffer of the feed socket was not set");
        // Feed sockets are nonblocking; a provider may take one send larger than its buffer.
        const std::string filler(1024U * 1024U, 'x');
        std::size_t filled = 0U;
        while (filled < 64U * filler.size()) {
            const auto sent = send(socket, filler.data(), static_cast<int>(filler.size()), 0);
            if (sent > 0) { filled += static_cast<std::size_t>(sent); continue; }
            const auto code = server_detail::CurrentSocketErrorCode();
            if (sent < 0 && server_detail::IsSocketInterruptedError(code)) continue;
            if (sent < 0 && slot_socket_test::WouldBlock(code)) {
                std::cout << "feed send queue filled: bytes=" << filled << std::endl;
                return filled;
            }
            throw std::runtime_error("filling the feed send queue failed");
        }
        throw std::runtime_error("feed send queue did not fill");
    }
    throw std::runtime_error("no server socket for the client port");
}
}

namespace {
using namespace chunkdb;
using namespace chunkdb::slot_socket_test;

template <typename F> class Cleanup {
  public:
    explicit Cleanup(F action) : action_(std::move(action)) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    ~Cleanup() { action_(); }
  private:
    F action_;
};
template <typename F> bool RunGroup(bool tls, std::string_view name, F function) {
    test::FeedPhaseWatchdog watchdog(std::string(tls ? "TLS " : "plain ") + std::string(name));
    std::cout << (tls ? "TLS " : "plain ") << name << std::endl;
    try { function(tls); RethrowBackgroundServerError(); return true; }
    catch (const std::exception& error) {
        std::cerr << "FAILED " << (tls ? "TLS " : "plain ") << name << ": " << error.what() << std::endl;
        if (background_server_error) {
            try { RethrowBackgroundServerError(); }
            catch (const std::exception& background) { std::cerr << "background server: " << background.what() << std::endl; }
        }
        return false;
    }
}

std::uint64_t Set(Client& writer, unsigned value, int x = 0) {
    return Number(writer.Command("SET BLOCK " + std::to_string(x) + " 0 IN t n = " + std::to_string(value)));
}
std::uint64_t SetLabel(Client& writer, unsigned value, std::size_t bytes, char fill) {
    writer.Line("SET BLOCK 0 0 IN t n = " + std::to_string(value) + ", label = $1");
    writer.Send("$" + std::to_string(bytes) + "\r\n" + std::string(bytes, fill) + "\r\n");
    return Number(writer.Read());
}
void Create(Client& client, std::string_view filters = {}) {
    client.Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    client.Ok("CREATE SLOT 'consumer' ON t" + std::string(filters));
}
class TakeoverSchedule : public FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        std::unique_lock lock(mutex);
        if (point == Point::kAfterTakeoverFence) {
            fenced = true; changed.notify_all();
            changed.wait(lock, [&] { return released; });
        } else if (point == Point::kAfterTakeoverClose) {
            closed = true; changed.notify_all();
        } else if (point == Point::kAfterSlotAck) {
            accepted = true; changed.notify_all();
        }
    }
    void Wait(const bool& flag, const char* cause) {
        std::unique_lock lock(mutex);
        if (!changed.wait_for(lock, 10s, [&] { return flag; }))
            throw std::runtime_error(std::string("takeover schedule: ") + cause);
    }
    void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    std::mutex mutex; std::condition_variable changed;
    bool fenced = false, closed = false, released = false, accepted = false;
};
void Takeover(bool tls) {
    TakeoverSchedule schedule;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 7); assert(Change(NextChange(*old)) == first);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    old->Line("ACK " + std::to_string(first)); schedule.Wait(schedule.accepted, "accepted old ACK");
    const auto second = Set(*writer, 8); assert(Change(NextChange(*old)) == second);
    auto replacement = harness.Connect(); replacement->Line("WATCH t SLOT 'consumer' TAKEOVER");
    schedule.Wait(schedule.fenced, "old generation fence");
    // The waiting takeover holds no table lease: metadata and a competing
    // ownership request remain usable while its old socket is still alive.
    auto other = harness.Connect();
    const auto busy = other->Command("WATCH t SLOT 'consumer' TAKEOVER");
    Error(busy, "SLOT_BUSY"); assert(busy.value.find("reason=takeover_pending") != std::string::npos);
    writer->Ok("ALTER TABLE t SET feed_buffer_bytes = 16777216");
    schedule.Release();
    const auto start = Start(replacement->Read());
    schedule.Wait(schedule.closed, "actual old socket close");
    assert(start.second == first && Change(NextChange(*replacement)) == second);
    // The boundary was clear, so the one best-effort terminal frame is valid.
    for (;;) { const auto reply = old->Read(); if (reply.type == '-') { Error(reply, "KILLED"); break; } }
    Closed(*old);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == first);
    replacement->Line("ACK " + std::to_string(second)); Unwatch(*replacement);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == second);
}
void TakeoverBeforeFeedActivation(bool tls) {
    struct Schedule final : TakeoverSchedule {
        void Run(Point point, std::size_t bytes) override {
            if (point != Point::kBeforeIoScan) {
                TakeoverSchedule::Run(point, bytes);
                return;
            }
            std::unique_lock lock(mutex);
            if (scanning) return;
            scanning = true; changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
        bool scanning = false;
    } schedule;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto old = harness.Connect();
    auto replacement = harness.Connect();
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetHook(harness.server(), nullptr); });
    schedule.Wait(schedule.scanning, "feed I/O paused before scanning incoming watches");
    const auto initial = Start(old->Command("WATCH t SLOT 'consumer'"));
    replacement->Line("WATCH t SLOT 'consumer' TAKEOVER");
    // The old WATCH has replied, and feed I/O still cannot activate it.
    // The replacement must fence the claim in this interval.
    schedule.Wait(schedule.fenced, "takeover of the acknowledged watch before feed activation");
    schedule.Release();
    assert(Start(replacement->Read()) == initial);
    const auto terminal = old->Read();
    Error(terminal, "KILLED");
    assert(terminal.value.find("reason=slot_takeover") != std::string::npos);
    Closed(*old);
    Unwatch(*replacement);
}
void TakeoverIdleAdoptionFailure(bool tls) {
    struct Schedule final : TakeoverSchedule {
        void Run(Point point, std::size_t value) override {
            if (point == Point::kBeforeReplyBufferWrite) {
                std::unique_lock lock(mutex);
                if (writing) return;
                writing = true;
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            } else if (point == Point::kBeforeIdleWatchAdoption) {
                std::lock_guard lock(mutex);
                if (failed) return;
                failed = true;
                throw std::bad_alloc();
            } else if (point == Point::kAfterRunningStopPublication && value != 0U) {
                std::lock_guard lock(mutex);
                stopping = true;
                changed.notify_all();
            } else TakeoverSchedule::Run(point, value);
        }
        bool writing = false, failed = false, stopping = false;
    } schedule;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto old = harness.Connect();
    auto replacement = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup release([&] { schedule.Release(); });
    old->Line("WATCH t SLOT 'consumer'");
    // Takeover eligibility is published before the worker attempts the reply.
    // Hold that worker here so idle I/O can dispatch the replacement first.
    schedule.Wait(schedule.writing, "old WATCH reply before idle adoption");
    replacement->Line("WATCH t SLOT 'consumer' TAKEOVER");
    schedule.Wait(schedule.fenced, "takeover fence before idle adoption");
    schedule.Release();
    schedule.Wait(schedule.stopping, "idle adoption failure stopped the server");
    schedule.Wait(schedule.closed, "failed idle adoption closed the displaced socket");
    { std::lock_guard lock(schedule.mutex); assert(schedule.failed); }
    // Restart joins every worker, including the one waiting for the old socket.
    harness.Restart();
    auto next = harness.Connect();
    (void)Start(next->Command("WATCH t SLOT 'consumer'"));
    Unwatch(*next);
}

void SlotWatchReplyEncodingFailure(bool tls) {
    struct Failure final : CommandEngineTestHook {
        void Run(Point point, std::string_view) override {
            if (point == Point::kBeforeSlotWatchReply && !failed.exchange(true)) throw std::bad_alloc();
        }
        std::atomic<bool> failed{false};
    } failure;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 60000ms, 0ms, {}, 1U);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect();
    harness.engine().SetHookForTests(&failure);
    Cleanup clear([&] { harness.engine().SetHookForTests(nullptr); });
    Error(watch->Command("WATCH t SLOT 'consumer'"), "INTERNAL");
    assert(failure.failed.load());
    assert(watch->Command("PING").value == "PONG");
    assert(!Boolean(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "attached")));
    (void)Start(writer->Command("WATCH t SLOT 'consumer'"));
    Unwatch(*writer);
}

void TakeoverFence(bool tls) {
    for (const bool drop : {false, true}) {
        TakeoverSchedule schedule;
        Harness harness(tls);
        auto writer = harness.Connect(); Create(*writer);
        const auto table = harness.catalog->Find("t");
        auto old = SlotWatch::Create(table, "consumer", {});
        try { (void)SlotWatch::Create(table, "consumer", {}, true); assert(false); }
        catch (const FeedSlotBusyError& error) { assert(error.reason() == "takeover_pending"); }
        old->MarkTakeoverReady();
        old->Activate();
        const auto first = Set(*writer, 7), second = Set(*writer, 8);
        FeedSlotTestAccess::Sync(*table);
        old->Sent(second); assert(old->Ack(first) == SlotWatch::AckResult::kAccepted);
        SlotAckDeadlineTestAccess::Hook(*old, &schedule);
        auto replacement = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "consumer", {}, true); });
        Cleanup finish([&] {
            schedule.Release(); old->Cancel(); old->WorkStep(); old->SocketClosed();
            if (replacement.valid()) replacement.wait();
            SlotAckDeadlineTestAccess::Hook(*old, nullptr);
        });
        schedule.Wait(schedule.fenced, "native generation fence");
        assert(old->Ack(second) == SlotWatch::AckResult::kTerminal);
        assert(SlotAckDeadlineTestAccess::Acked(*old) == first);
        assert(!old->ReleaseConnectionForReturn()); // A reserved generation cannot become an ordinary connection.
        try { (void)SlotWatch::Create(table, "consumer", {}, true); assert(false); }
        catch (const FeedSlotBusyError& error) { assert(error.reason() == "takeover_pending"); }
        if (drop) {
            table->DropFeedSlot("consumer");
            const auto fresh = table->CreateFeedSlot("consumer");
            assert(fresh.position.revision >= second);
        }
        schedule.Release();
        old->WorkStep(); assert(old->Finished());
        // Durable publication alone must not release the replacement. Its old
        // accepted socket still owns the connection until CloseClient reports.
        assert(replacement.wait_for(100ms) == std::future_status::timeout);
        old->SocketClosed(); schedule.Release();
        if (drop) {
            try { (void)replacement.get(); assert(false); }
            catch (const FeedSlotLostError&) {}
            assert(table->ListFeedSlots().front().position.revision >= second);
        } else {
            auto next = replacement.get();
            assert(next->position().revision == first);
            next->Cancel(); next->WorkStep();
        }
    }
}

void TakeoverUnwatchReturn(bool tls) {
    struct Reserved : FeedDeliveryTestHook {
        std::mutex mutex; std::condition_variable changed; bool reserved = false, released = false;
        void Run(Point point, std::size_t) override {
            if (point != Point::kAfterTakeoverReserved) return;
            std::unique_lock lock(mutex); reserved = true; changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
        void Wait() {
            std::unique_lock lock(mutex);
            if (!changed.wait_for(lock, 10s, [&] { return reserved; }))
                throw std::runtime_error("takeover did not reserve the old generation");
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } reserved;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 7); assert(Change(NextChange(*old)) == first);
    old->Line("ACK " + std::to_string(first)); WaitAck(*writer, "t", "consumer", first);
    const auto second = Set(*writer, 8); assert(Change(NextChange(*old)) == second);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &reserved);
    Cleanup clear([&] { reserved.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    auto replacement = harness.Connect(); replacement->Line("WATCH t SLOT 'consumer' TAKEOVER");
    reserved.Wait(); // Table/catalog locks have already been released.
    Unwatch(*old); Closed(*old); // A pending reservation must prevent ordinary connection return.
    reserved.Release();
    assert(Start(replacement->Read()).second == first);
    assert(Change(NextChange(*replacement)) == second);
    Unwatch(*replacement);
}

void TakeoverCancellation(bool tls) {
    for (const bool before : {true, false}) {
        for (const bool timeout : {false, true}) {
            struct Reservation : FeedDeliveryTestHook {
                explicit Reservation(bool before) : selected(before ? Point::kBeforeTakeoverReservation :
                    Point::kAfterTakeoverReserved) {}
                const Point selected;
                std::mutex mutex;
                std::condition_variable changed;
                bool reached = false, released = false;
                void Run(Point point, std::size_t) override {
                    if (point != selected) return;
                    std::unique_lock lock(mutex);
                    reached = true;
                    changed.notify_all();
                    changed.wait(lock, [&] { return released; });
                }
                void Wait() {
                    std::unique_lock lock(mutex);
                    assert(changed.wait_for(lock, 10s, [&] { return reached; }));
                }
                void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
            } reservation(before);
            Harness harness(tls);
            auto writer = harness.Connect(); Create(*writer);
            auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'consumer'"));
            const auto first = Set(*writer, 7);
            assert(Change(NextChange(*old)) == first);
            auto replacement = std::make_unique<Client>(harness.port, tls);
            const auto id = Number(Field(replacement->Command(timeout ?
                "HELLO 3 WITH statement_timeout_ms=1000" : "HELLO 3"), "connection_id"));
            FeedDeliveryTestAccess::SetObserverHook(harness.server(), &reservation);
            Cleanup clear([&] { reservation.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
            replacement->Line("WATCH t SLOT 'consumer' TAKEOVER");
            reservation.Wait();
            if (timeout) {
                const auto statement = FeedDeliveryTestAccess::CurrentStatement(harness.server(), id);
                assert(statement && statement->deadline());
                const auto token = statement->StopToken();
                std::mutex timer_mutex;
                std::condition_variable timer;
                std::stop_callback stopped(token, [&] { std::lock_guard lock(timer_mutex); timer.notify_all(); });
                std::unique_lock lock(timer_mutex);
                if (before) {
                    assert(timer.wait_until(lock, *statement->deadline() + 5s, [&] { return token.stop_requested(); }));
                } else {
                    assert(!timer.wait_until(lock, *statement->deadline(), [&] { return token.stop_requested(); }));
                    assert(!statement->RequestStop(StatementStopReason::kTimeout));
                }
            } else {
                const auto reply = writer->Command("CANCEL " + std::to_string(id));
                assert(Boolean(Field(reply, "cancelled")) == before);
            }
            if (!before) {
                old->Line("ACK " + std::to_string(first));
                WaitAck(*writer, "t", "consumer", first);
            }
            reservation.Release();
            if (before) {
                const auto stopped = replacement->Read();
                Error(stopped, timeout ? "TIMEOUT" : "CANCELLED");
                assert(stopped.value.find("applied=false") != std::string::npos);
                const auto next = Set(*writer, 8);
                assert(Change(NextChange(*old)) == next);
                old->Line("ACK " + std::to_string(next));
                Unwatch(*old);
                const auto pong = replacement->Command("PING");
                ExpectType(pong, '+');
                assert(pong.value == "PONG");
            } else {
                assert(Start(replacement->Read()).second == first);
                Error(old->Read(), "KILLED");
                Closed(*old);
                Unwatch(*replacement);
            }
        }
    }
}

void SlotRecordOutcome(bool tls) {
    for (const bool published : {false, true}) {
        Harness harness(tls);
        auto writer = harness.Connect(); Create(*writer);
        {
            txn_test::ScopedEnv failure(published ? "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE"
                : "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
            const auto reply = writer->Command("DROP SLOT 'consumer' ON t");
            Error(reply, published ? "OUTCOME_UNKNOWN" : "INTERNAL");
            if (published) assert(reply.value.find("stage=slot_records") != std::string::npos);
        }
        if (!published) {
            (void)Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer");
            writer->Ok("DROP SLOT 'consumer' ON t");
            assert(Set(*writer, 7) != 0U); // Failure before publication does not poison healthy state.
        } else Error(writer->Command("SET BLOCK 0 0 IN t n=7"), "INTERNAL");
    }
    // An ACK publication failure during takeover must reach the replacement
    // with its original typed outcome; no new claim is installed.
    TakeoverSchedule schedule;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    auto old = SlotWatch::Create(table, "consumer", {});
    old->MarkTakeoverReady();
    old->Activate();
    const auto first = Set(*writer, 7); FeedSlotTestAccess::Sync(*table);
    old->Sent(first); assert(old->Ack(first) == SlotWatch::AckResult::kAccepted);
    SlotAckDeadlineTestAccess::Hook(*old, &schedule);
    auto replacement = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "consumer", {}, true); });
    Cleanup clear([&] {
        schedule.Release(); old->Cancel(); old->WorkStep(); old->SocketClosed();
        if (replacement.valid()) replacement.wait();
        SlotAckDeadlineTestAccess::Hook(*old, nullptr);
    });
    schedule.Wait(schedule.fenced, "takeover ACK publication fence"); schedule.Release();
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        old->WorkStep(); assert(old->Finished());
    }
    old->SocketClosed();
    try { (void)replacement.get(); assert(false); }
    catch (const WriteOutcomeUnknownError& error) { assert(error.stage() == "slot_records"); }
    Error(writer->Command("SET BLOCK 0 0 IN t n=8"), "INTERNAL");
}

void TakeoverRights(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER one");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    for (const auto* user : {"one", "two"}) {
        admin->Ok(std::string("CREATE USER ") + user + " VERIFIER '" + verifier + "'");
        admin->Ok(std::string("GRANT READ ON t TO ") + user);
    }
    Client old(harness.port, tls); old.Login("one", "pw");
    (void)Start(old.Command("WATCH t SLOT 'consumer'"));
    Client other(harness.port, tls); other.Login("two", "pw");
    // SHOW SLOTS names the watch's client to its user and to ADMIN on *, as SHOW CONNECTIONS does.
    const auto peer = [](Client& viewer, char type) {
        const auto listed = viewer.Command("SHOW SLOTS ON t");
        const auto& field = Field(Slot(listed, "t", "consumer"), "peer");
        ExpectType(field, type, &listed);
        return field.value;
    };
    const auto old_peer = "[127.0.0.1]:" + std::to_string(old.LocalPort());
    (void)peer(other, '_');
    assert(peer(*admin, '$') == old_peer);
    {
        Client mine(harness.port, tls); mine.Login("one", "pw");
        assert(peer(mine, '$') == old_peer);
    }
    Error(other.Command("WATCH t SLOT 'consumer' TAKEOVER"), "PERMISSION_DENIED");
    admin->Ok("GRANT ADMIN ON t TO two"); // Table ADMIN is deliberately insufficient.
    Error(other.Command("WATCH t SLOT 'consumer' TAKEOVER"), "PERMISSION_DENIED");
    const auto first = Set(*admin, 7); assert(Change(NextChange(old)) == first);
    Client same(harness.port, tls); same.Login("one", "pw");
    assert(Start(same.Command("WATCH t SLOT 'consumer' TAKEOVER")).second < first);
    Error(old.Read(), "KILLED"); Closed(old); assert(Change(NextChange(same)) == first);
    admin->Ok("GRANT ADMIN ON * TO two");
    (void)Start(other.Command("WATCH t SLOT 'consumer' TAKEOVER"));
    Error(same.Read(), "KILLED"); Closed(same); assert(Change(NextChange(other)) == first);
    Unwatch(other);
}

void Lifecycle(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect();
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer'"));
    auto listed = writer->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(listed, "t", "consumer");
    assert(slot.items.size() == 30U && Field(slot, "epoch").value == initial.first);
    assert(Number(Field(slot, "acked")) == initial.second && !Boolean(Field(slot, "lost")));
    assert(Boolean(Field(slot, "attached")));
    // The watch's client, which has acknowledged nothing yet.
    const auto& peer = Field(slot, "peer");
    ExpectType(peer, '$', &listed);
    assert(peer.value == "[127.0.0.1]:" + std::to_string(watch->LocalPort()));
    ExpectType(Field(slot, "last_ack_ms"), '_', &listed);
    assert(Number(Field(slot, "lag_revisions")) == Number(Field(slot, "revision")) - initial.second);
    auto second = harness.Connect();
    Error(second->Command("WATCH t SLOT 'consumer'"), "SLOT_BUSY");
    // A lone relaxed-mode write must be delivered even without another event.
    const auto first = Set(*writer, 7);
    assert(Change(NextChange(*watch)) == first);
    watch->Line("ACK " + std::to_string(first + 1U)); Error(watch->Read(), "INVALID_ARGUMENT");
    const auto next = Set(*writer, 8);
    assert(Change(NextChange(*watch)) == next); // Invalid ACK does not close the stream.
    watch->Line("ACK " + std::to_string(next));
    WaitAck(*writer, "t", "consumer", next); // No subsequent traffic on the watch.
    const auto acked_list = writer->Command("SHOW SLOTS ON t");
    const auto& acked = Slot(acked_list, "t", "consumer");
    assert(Number(Field(acked, "last_ack_ms")) < 60'000U);
    assert(!watch->Ready(150ms)); // Successful ACK has no reply.
    watch->Send("UNWATCH\r\nPING\r\n");
    const auto unwatch = watch->Read();
    ExpectType(unwatch, '+');
    assert(unwatch.value == "OK");
    const auto pong = watch->Read();
    ExpectType(pong, '+');
    assert(pong.value == "PONG");
    // Without a watch the slot has neither.
    const auto detached_list = writer->Command("SHOW SLOTS ON t");
    const auto& detached = Slot(detached_list, "t", "consumer");
    assert(!Boolean(Field(detached, "attached")));
    ExpectType(Field(detached, "peer"), '_', &detached_list);
    ExpectType(Field(detached, "last_ack_ms"), '_', &detached_list);
    assert(Start(second->Command("WATCH t SLOT 'consumer'")) == std::make_pair(initial.first, next));
    const auto third = Set(*writer, 9);
    assert(Change(NextChange(*second)) == third);
    Unwatch(*second);
    // AFTER represents the consumer's own committed position independently of ACK.
    assert(Start(second->Command("WATCH t SLOT 'consumer' AFTER " + initial.first + " " + std::to_string(third))) ==
        std::make_pair(initial.first, third));
    // The start revision is eligible before the watch sends another push.
    second->Line("ACK " + std::to_string(third));
    Unwatch(*second);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS"), "t", "consumer"), "acked")) == third);
    assert(Start(second->Command("WATCH t SLOT 'consumer'")) == std::make_pair(initial.first, third));
    const auto fourth = Set(*writer, 10); assert(Change(NextChange(*second)) == fourth);
    second->Line("ACK " + std::to_string(fourth)); Unwatch(*second);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS"), "t", "consumer"), "acked")) == fourth);
    assert(Start(second->Command("WATCH t SLOT 'consumer' AFTER " + initial.first + " " + std::to_string(next))) ==
        std::make_pair(initial.first, fourth));
    Unwatch(*second);
    // Epoch mismatch carries the new epoch in a resync rather than replaying old bytes.
    const auto now = Start(second->Command("WATCH t SLOT 'consumer' AFTER ffffffffffffffffffffffffffffffff 0"));
    const auto resync = second->Read();
    ExpectType(resync, '>');
    assert(resync.items.size() >= 2U && resync.items[0].value == "resync" && resync.items[1].value == now.first);
    Unwatch(*second);
    writer->Ok("DROP SLOT 'consumer' ON t");
    assert(writer->Command("SHOW SLOTS ON t").items.empty());
}

// A DROP SLOT step of a migration of several steps ends the claim of a
// watch that holds the slot, so the name can be created and watched again.
void UnitDropsClaimedSlot(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    auto old = SlotWatch::Create(table, "consumer", {}); old->Activate();
    const auto applied = writer->Command("MIGRATE 'drop_unit' ALTER TABLE t ADD COLUMN extra u8 NULL; DROP SLOT 'consumer' ON t");
    ExpectType(applied, '+');
    assert(applied.value == "applied");
    assert(writer->Command("SHOW SLOTS ON t").items.empty() && harness.catalog->Find("t") == table);
    writer->Ok("CREATE SLOT 'consumer' ON t");
    auto fresh = SlotWatch::Create(table, "consumer", {}); fresh->Activate();
    fresh->Unwatch();
}

void UnitDropsPartitionedSlot(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer, " PARTITIONS 2");
    auto zero = harness.Connect(); (void)Start(zero->Command("WATCH t SLOT 'consumer' PARTITION 0"));
    auto one = harness.Connect(); (void)Start(one->Command("WATCH t SLOT 'consumer' PARTITION 1"));
    const auto unmatched = writer->Command(
        "MIGRATE 'mismatch' ALTER TABLE t ADD COLUMN extra u8 NULL; CREATE SLOT IF NOT EXISTS 'consumer' ON t");
    Error(unmatched, "INVALID_ARGUMENT");
    assert(unmatched.value.find("reason=slot_filters") != std::string::npos);
    Error(writer->Command(
        "MIGRATE 'partitioned' ALTER TABLE t ADD COLUMN extra u8 NULL; CREATE SLOT 'next' ON t PARTITIONS 2"),
        "INVALID_ARGUMENT");
    const auto applied = writer->Command(
        "MIGRATE 'drop_unit' ALTER TABLE t ADD COLUMN extra u8 NULL; DROP SLOT 'consumer' ON t");
    ExpectType(applied, '+');
    assert(applied.value == "applied");
    for (auto* watch : {zero.get(), one.get()}) {
        const auto ended = watch->Read();
        ExpectType(ended, '-');
        assert(ended.value.starts_with("ERR SLOT_LOST reason=slot_watch_failed slot_reason=slot_dropped "));
        Closed(*watch);
    }
    writer->Ok("CREATE SLOT 'consumer' ON t PARTITIONS 2");
    (void)Start(writer->Command("WATCH t SLOT 'consumer'")); Unwatch(*writer);
}

void ConditionalObjects(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE IF NOT EXISTS t (n u8) CHUNK 4 x 4");
    const auto table = harness.catalog->Find("t");
    const auto revision = Set(*admin, 7);
    const auto describe = admin->Command("DESCRIBE t");
    assert(Number(Field(describe, "revision")) == revision);
    admin->Ok("CREATE TABLE IF NOT EXISTS t (different i8 DEFAULT 1000) CHUNK 8 x 8 WITH unknown = 1");
    assert(harness.catalog->Find("t") == table && admin->Command("DESCRIBE t") == describe);
    admin->Ok("ALTER TABLE t ADD COLUMN IF NOT EXISTS n i8 DEFAULT 1000");
    admin->Ok("ALTER TABLE t DROP COLUMN IF EXISTS absent");
    assert(admin->Command("DESCRIBE t") == describe);
    admin->Ok("ALTER TABLE t ADD COLUMN IF NOT EXISTS extra u16 DEFAULT 0");
    admin->Ok("ALTER TABLE t DROP COLUMN IF EXISTS extra");
    admin->Ok("CREATE SLOT IF NOT EXISTS 'consumer' ON t");
    auto watch = harness.Connect();
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer'"));
    assert(initial.second >= revision);
    const auto slot_before = Slot(admin->Command("SHOW SLOTS ON t"), "t", "consumer");
    admin->Ok("CREATE SLOT IF NOT EXISTS 'consumer' ON t");
    // Its durable revision and lag follow the table's background sync.
    const auto slot_after = Slot(admin->Command("SHOW SLOTS ON t"), "t", "consumer");
    for (const char* key : {"epoch", "acked", "retained_bytes", "attached", "lost", "lost_reason", "filters", "owner"})
        assert(Field(slot_after, key) == Field(slot_before, key));
    assert(Boolean(Field(slot_after, "attached")));
    const auto next = Set(*admin, 9);
    assert(Change(NextChange(*watch)) == next); // Conditional creation preserves the active claim.
    Unwatch(*watch);
    admin->Ok("DROP SLOT IF EXISTS 'consumer' ON t");
    admin->Ok("DROP SLOT IF EXISTS 'consumer' ON t");
    assert(admin->Command("SHOW SLOTS ON t").items.empty());
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER IF NOT EXISTS reader VERIFIER '" + verifier + "'");
    admin->Ok("CREATE USER IF NOT EXISTS reader VERIFIER 'invalid' MANAGES USERS");
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    for (const auto* command : {
             "CREATE TABLE IF NOT EXISTS t (a u8) CHUNK 4 x 4",
             "CREATE TABLE IF NOT EXISTS absent (a u8) CHUNK 4 x 4",
             "DROP TABLE IF EXISTS t", "DROP TABLE IF EXISTS absent",
             "ALTER TABLE t ADD COLUMN IF NOT EXISTS n u8", "ALTER TABLE absent DROP COLUMN IF EXISTS n",
             "CREATE SLOT IF NOT EXISTS 'consumer' ON t", "DROP SLOT IF EXISTS 'absent' ON t"}) {
        Error(reader.Command(command), command[0] == 'C' && std::string_view(command).starts_with("CREATE TABLE") ?
              "PERMISSION_DENIED" : "NO_TABLE");
    }
    admin->Ok("GRANT READ ON t TO reader");
    for (const auto* command : {"DROP TABLE IF EXISTS t", "ALTER TABLE t ADD COLUMN IF NOT EXISTS n u8",
                               "ALTER TABLE t DROP COLUMN IF EXISTS absent",
                               "CREATE SLOT IF NOT EXISTS 'absent' ON t", "DROP SLOT IF EXISTS 'absent' ON t"})
        Error(reader.Command(command), "PERMISSION_DENIED");
    Error(reader.Command("CREATE USER IF NOT EXISTS reader VERIFIER 'invalid'"), "PERMISSION_DENIED");
    Error(reader.Command("DROP USER IF EXISTS absent"), "PERMISSION_DENIED");
    const auto applied = admin->Command("MIGRATE 'create_again' CREATE TABLE IF NOT EXISTS t (n i8 DEFAULT 1000) CHUNK 8 x 8 WITH unknown = 1");
    ExpectType(applied, '+');
    if (applied.value != "applied")
        throw std::runtime_error("expected applied conditional migration, got " + DescribeReply(applied));
    const auto skipped = admin->Command("MIGRATE 'create_again' CREATE TABLE IF NOT EXISTS t (n i8 DEFAULT 1000) CHUNK 8 x 8 WITH unknown = 1");
    ExpectType(skipped, '+');
    assert(skipped.value == "skipped");
    admin->Ok("DROP USER IF EXISTS reader");
    admin->Ok("DROP USER IF EXISTS reader");
    admin->Ok("DROP TABLE IF EXISTS t");
    admin->Ok("DROP TABLE IF EXISTS t");
}

void Rights(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin);
    admin->Ok("CREATE TABLE hidden (n u8) CHUNK 4 x 4");
    admin->Ok("CREATE SLOT 'private' ON hidden");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    assert(reader.Command("SHOW SLOTS").items.empty());
    Error(reader.Command("SHOW SLOTS ON hidden"), "NO_TABLE");
    Error(reader.Command("WATCH t SLOT 'consumer'"), "NO_TABLE");
    admin->Ok("GRANT READ ON t TO reader");
    auto visible = reader.Command("SHOW SLOTS");
    assert(visible.items.size() == 1U && Field(visible.items[0], "table").value == "t");
    Error(reader.Command("CREATE SLOT 'other' ON t"), "PERMISSION_DENIED");
    Error(reader.Command("DROP SLOT 'consumer' ON t"), "PERMISSION_DENIED");
    Error(reader.Command("WATCH t SLOT 'consumer'"), "PERMISSION_DENIED"); // The slot belongs to admin.
    admin->Ok("GRANT WRITE ON t TO reader");
    Error(reader.Command("CREATE SLOT 'other' ON t"), "PERMISSION_DENIED");
    admin->Ok("GRANT ADMIN ON t TO reader");
    reader.Ok("CREATE SLOT 'other' ON t"); reader.Ok("DROP SLOT 'other' ON t");
    Error(reader.Command("CREATE SLOT '../bad' ON t"), "SYNTAX");
}

// READ holds while a watch streams, not only when it opens. Changes to other
// users and to other rights leave the watches streaming; a REVOKE ends idle
// plain and slot watches with NO_TABLE at once, without a later write, push
// or ACK to carry it (the harness progress interval is 60 s).
void WatchRevoke(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    for (const auto* user : {"reader", "other"}) admin->Ok(std::string("CREATE USER ") + user + " VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client plain(harness.port, tls); plain.Login("reader", "pw"); (void)Start(plain.Command("WATCH t"));
    Client slot(harness.port, tls); slot.Login("reader", "pw"); (void)Start(slot.Command("WATCH t SLOT 'consumer'"));
    admin->Ok("GRANT READ ON t TO other"); admin->Ok("REVOKE READ ON t FROM other");
    admin->Ok("GRANT WRITE ON t TO reader"); admin->Ok("REVOKE WRITE ON t FROM reader"); // READ stays.
    const auto first = Set(*admin, 7);
    assert(Change(NextChange(plain)) == first && Change(NextChange(slot)) == first);
    admin->Ok("REVOKE READ ON t FROM reader");
    Error(plain.Read(), "NO_TABLE"); Closed(plain);
    Error(slot.Read(), "NO_TABLE"); Closed(slot);
}

// Pause the worker before cleanup and again after it publishes Finished().
// The close hook runs on feed I/O, independently of the finish observation.
class ReconnectSchedule : public FeedDeliveryTestHook {
  public:
    enum class FinishObservation { kImmediate, kAfterClose };
    explicit ReconnectSchedule(bool pause_admission, bool pause_cancel, std::size_t minimum = 0U,
                               FinishObservation finish_observation = FinishObservation::kImmediate)
        : pause_admission_(pause_admission), pause_cancel_(pause_cancel), minimum_(minimum),
          finish_observation_(finish_observation) {}
    void Run(Point point, std::size_t bytes) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kAfterAdmission && pause_admission_ && bytes >= minimum_ && !admitted_) {
            admitted_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return admission_released_; });
        } else if (point == Point::kAfterPartialFeedWrite || point == Point::kAfterBlockedFeedWrite) {
            stalled_ = true;
        } else if (point == Point::kAfterSlotCancel) {
            cancelled_ = true; stalled_before_cancel_ = stalled_; changed_.notify_all();
        } else if (point == Point::kBeforeIoScan && pause_cancel_ && cancelled_ && !scanned_) {
            // Cancel's wake follows the scan that decided to close. With the
            // worker held, the next scan observes whether that socket closed.
            scanned_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return io_released_; });
        } else if (point == Point::kBeforeIoPoll && scanned_ && !polled_) {
            polled_ = true; polled_sockets_ = bytes; changed_.notify_all();
        } else if (point == Point::kAfterSlotFinish && !cleanup_reached_) {
            cleanup_reached_ = true; changed_.notify_all();
            // I/O can see Finished() while this callback is still pending.
            if (finish_observation_ == FinishObservation::kAfterClose)
                changed_.wait(lock, [&] { return closed_ || finish_released_; });
            finish_observed_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return finish_released_; });
        } else if (point == Point::kAfterSlotSocketClose && !closed_) {
            closed_ = true; close_observed_first_ = !finish_observed_; changed_.notify_all();
        }
    }
    void WaitAdmission() { Wait(admitted_, "slot admission"); }
    void WaitCleanup() { Wait(cleanup_reached_, "slot cleanup"); }
    void WaitDeferredClose() {
        Wait(scanned_, "scan after slot cancellation");
        std::lock_guard lock(mutex_);
        if (closed_) throw std::runtime_error("slot socket closed before the held catch-up worker released its claim");
    }
    // The scan after cancellation polls only these watch sockets.
    void RequirePolled(std::size_t sockets) {
        Wait(polled_, "poll after slot cancellation");
        std::lock_guard lock(mutex_);
        if (polled_sockets_ != sockets)
            throw std::runtime_error("feed I/O polled " + std::to_string(polled_sockets_) + " watch sockets, expected " + std::to_string(sockets));
    }
    // The output deadline cancels a watch only after its write stalled.
    void RequireStallBeforeCancel() {
        std::lock_guard lock(mutex_);
        if (!stalled_before_cancel_) throw std::runtime_error("slot cancelled before its output stalled");
    }
    void WaitClose() { Wait(closed_, "slot socket close"); }
    void RequireCloseObservedFirst() {
        Wait(finish_observed_, "slot finish observation");
        std::lock_guard lock(mutex_);
        if (!close_observed_first_) throw std::runtime_error("slot finish was observed before socket close");
    }
    void ReleaseAdmission() { std::lock_guard lock(mutex_); admission_released_ = true; changed_.notify_all(); }
    void ReleaseIo() { std::lock_guard lock(mutex_); io_released_ = true; changed_.notify_all(); }
    void Release() {
        std::lock_guard lock(mutex_);
        admission_released_ = io_released_ = finish_released_ = true;
        changed_.notify_all();
    }
  private:
    void Wait(const bool& flag, const char* name) {
        test::FeedPhaseWatchdog::Phase(name);
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, 10s, [&] { return flag; }))
            throw std::runtime_error(std::string("did not reach ") + name);
    }
    const bool pause_admission_, pause_cancel_;
    const std::size_t minimum_;
    const FinishObservation finish_observation_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool admitted_ = false, cancelled_ = false, scanned_ = false, cleanup_reached_ = false, closed_ = false;
    bool admission_released_ = false, io_released_ = false, finish_released_ = false;
    bool finish_observed_ = false, close_observed_first_ = false;
    bool stalled_ = false, stalled_before_cancel_ = false, polled_ = false;
    std::size_t polled_sockets_ = 0U;
};

void ReconnectAfterRevoke(bool tls, ReconnectSchedule::FinishObservation finish_observation) {
    ReconnectSchedule schedule(true, true, 0U, finish_observation);
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client watch(harness.port, tls); watch.Login("reader", "pw");
    const auto initial = Start(watch.Command("WATCH t SLOT 'consumer'"));
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t AREA 100 100 TO 100 100"));
    auto replacement = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    const auto revision = Set(*admin, 7);
    schedule.WaitAdmission();
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    assert(Change(NextChange(watch)) == revision);
    admin->Ok("REVOKE READ ON t FROM reader");
    schedule.WaitDeferredClose();
    if (watch.Ready(0ms)) throw std::runtime_error("slot terminal reply arrived before claim cleanup");
    schedule.ReleaseIo(); FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    // A closing socket waits for the worker's wake; polling it could only spin.
    schedule.RequirePolled(1U);
    Unwatch(*ordinary); // Other feed connections run while the slot worker is held.
    schedule.ReleaseAdmission(); schedule.WaitCleanup();
    // The held worker has not sent its completion wake yet; wake I/O here.
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    Error(watch.Read(), "NO_TABLE");
    // No takeover, retries or worker progress: cleanup still holds the worker.
    assert(Start(replacement->Command("WATCH t SLOT 'consumer'")) == initial);
    schedule.WaitClose(); Closed(watch);
    if (finish_observation == ReconnectSchedule::FinishObservation::kAfterClose)
        schedule.RequireCloseObservedFirst();
    schedule.Release();
    assert(Change(NextChange(*replacement)) == revision);
    Unwatch(*replacement);
}

void ReconnectAfterAckTimeout(bool tls) {
    ReconnectSchedule schedule(false, false);
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect();
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer' ACK TIMEOUT 50"));
    auto replacement = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    const auto revision = Set(*writer, 7);
    assert(Change(NextChange(*watch)) == revision);
    schedule.WaitCleanup(); // ACK timeout already releases its claim before the terminal frame.
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    const auto error = watch->Read(); Error(error, "TIMEOUT");
    assert(error.value.find("reason=ack_timeout") != std::string::npos);
    assert(Start(replacement->Command("WATCH t SLOT 'consumer'")) == initial);
    schedule.WaitClose(); Closed(*watch);
    schedule.Release();
    assert(Change(NextChange(*replacement)) == revision);
    Unwatch(*replacement);
}

void FeedRegistrationFailure(bool tls) {
    struct RefuseNext : FeedDeliveryTestHook {
        void Run(Point, std::size_t) override {}
        bool FailFeedRegistration() noexcept override { return armed.exchange(false); }
        std::atomic<bool> armed{false};
    } hook;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    const auto first = Set(*writer, 1); assert(Change(ordinary->Read()) == first);
    auto rejected = harness.Connect();
    hook.armed = true;
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &hook);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    (void)Start(rejected->Command("WATCH t SLOT 'consumer'"));
    Closed(*rejected);
    assert(!hook.armed.load());
    // EOF follows claim release, so an immediate reconnect can take the same slot.
    auto replacement = harness.Connect();
    (void)Start(replacement->Command("WATCH t SLOT 'consumer'"));
    const auto second = Set(*writer, 2);
    assert(Change(ordinary->Read()) == second);
    Unwatch(*replacement);
    Unwatch(*ordinary);
}

void SlotControlsBeforeHalfClose(bool tls) {
    if (tls) return; // TCP half-close with plain controls.
    struct PauseBeforeWait : FeedDeliveryTestHook {
        void Run(Point point, std::size_t sockets) override {
            if (point != Point::kBeforeIoPoll || sockets == 0U) return;
            std::unique_lock lock(mutex);
            if (entered) return;
            entered = true; changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false, released = false;
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } hook;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto revision = Set(*writer, 1); assert(Change(NextChange(*watch)) == revision);
    FeedDeliveryTestAccess::SetHook(harness.server(), &hook);
    Cleanup clear([&] { hook.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.changed.wait_for(lock, 10s, [&] { return hook.entered; }));
    }
    watch->Send("ACK " + std::to_string(revision) + "\r\nUNWATCH\r\n");
    watch->CloseWrite();
    hook.Release();
    const auto reply = watch->Read();
    assert(reply.type == '+' && reply.value == "OK");
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == revision);
}

void AckDeadlineWakesWorker(bool tls) {
    struct ObserveDeadline : FeedDeliveryTestHook {
        void Run(Point point, std::size_t count) override {
            if (point == Point::kSlotDeadlineDue) { assert(count == 1U); due = true; }
            if (point == Point::kAfterSlotFinish) assert(due);
        }
        std::chrono::milliseconds SlotSweepInterval(std::chrono::milliseconds) const noexcept override { return 1h; }
        bool due = false; // The catch-up worker owns this observation.
    } hook;
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &hook);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    (void)Start(watch->Command("WATCH t SLOT 'consumer' ACK TIMEOUT 1500"));
    const auto revision = Set(*writer, 1);
    assert(Change(NextChange(*watch)) == revision);
    const auto error = watch->Read(5s);
    Error(error, "TIMEOUT");
    assert(error.value.find("reason=ack_timeout") != std::string::npos);
    Closed(*watch);
}

void SlotProgressStaysTargeted(bool tls) {
    struct ObserveProgress : FeedDeliveryTestHook {
        void Run(Point point, std::size_t) override {
            std::lock_guard lock(mutex);
            if (point == Point::kSlotDeadlineDue) due = true;
            if (point == Point::kAfterProgressAdmission && due) published = true;
            if (published && (point == Point::kSlotSweep || point == Point::kSlotTargetedWork) && !followed) {
                // Once a due progress frame leaves the queue, only that slot needs work.
                targeted = point == Point::kSlotTargetedWork;
                followed = true;
                changed.notify_all();
            }
        }
        std::chrono::milliseconds SlotSweepInterval(std::chrono::milliseconds) const noexcept override { return 1h; }
        std::mutex mutex;
        std::condition_variable changed;
        bool due = false, published = false, targeted = false, followed = false;
    } hook;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 250ms);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &hook);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto progress = watch->Read();
    assert(progress.type == '>' && progress.items.at(0).value == "progress");
    std::unique_lock lock(hook.mutex);
    assert(hook.changed.wait_for(lock, 10s, [&] { return hook.followed; }));
    assert(hook.targeted);
}

void ReconnectAfterWriteDeadline(bool tls) {
    ReconnectSchedule schedule(true, true, 1024U * 1024U);
    constexpr std::size_t budget = 4U * 1024U * 1024U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 10ms, budget, {}, 60000ms, 200ms);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label bytes(2097152)) CHUNK 4 x 4");
    writer->Ok("ALTER TABLE t SET var_max_chunk_bytes = 16777216");
    writer->Ok("CREATE SLOT 'consumer' ON t");
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t AREA 100 100 TO 100 100"));
    auto watch = harness.Connect(); watch->SetReceiveBuffer(4096);
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer'"));
    auto replacement = harness.Connect();
    const auto first = Set(*writer, 1); assert(Change(NextChange(*watch)) == first);
    // The client stops reading. Its full send queue blocks the next frame on
    // every host, whatever loopback buffering would otherwise absorb.
    (void)FeedDeliveryTestAccess::FillPeerSendQueue(harness.server(), watch->LocalPort());
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    // This frame exceeds the watch's share; only the excess-output deadline
    // can cancel its blocked write.
    const std::string payload(2U * 1024U * 1024U, 'x');
    writer->Line("SET BLOCK 0 0 IN t label = $1");
    writer->Send("$" + std::to_string(payload.size()) + "\r\n" + payload + "\r\n");
    (void)Number(writer->Read());
    schedule.WaitAdmission(); FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    schedule.WaitDeferredClose();
    schedule.RequireStallBeforeCancel();
    schedule.ReleaseAdmission(); schedule.WaitCleanup();
    schedule.ReleaseIo(); FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    schedule.WaitClose(); // The close hook observes the actual socket close, even with a partial frame.
    assert(Start(replacement->Command("WATCH t SLOT 'consumer'")) == initial);
    schedule.Release();
    assert(Change(NextChange(*replacement)) == first);
    replacement->Close(); watch->Close(); Unwatch(*ordinary);
}

// Watches of a three-dimensional table, of chunk metadata and of chunk forms
// end with the same NO_TABLE when their user loses READ, before a later push.
void WatchRevokeDimensional(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (note text(64) NULL)");
    admin->Ok("CREATE SLOT 'consumer' ON t AREA 0 0 0 TO 1 1 1 OWNER reader");
    admin->Ok("CREATE SLOT 'forms' ON t CHUNKS OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    const auto next = [](Client& client) {
        auto reply = client.Read();
        while (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = client.Read();
        ExpectType(reply, '>');
        assert(!reply.items.empty());
        return reply;
    };
    Client plain(harness.port, tls); plain.Login("reader", "pw"); (void)Start(plain.Command("WATCH t"));
    Client slot(harness.port, tls); slot.Login("reader", "pw"); (void)Start(slot.Command("WATCH t SLOT 'consumer'"));
    Client forms(harness.port, tls); forms.Login("reader", "pw"); (void)Start(forms.Command("WATCH t SLOT 'forms'"));
    const auto first = Number(admin->Command("SET CHUNK 0 0 1 IN t META note = 'first'"));
    for (auto* client : {&plain, &slot}) {
        const auto change = next(*client);
        assert(change.items[0].value == "change" && Number(change.items[2]) == first && change.items[9].items.size() == 1U);
    }
    const auto chunk = next(forms);
    assert(chunk.items[0].value == "chunks" && Number(chunk.items[2]) == first);
    admin->Ok("REVOKE READ ON t FROM reader");
    (void)admin->Command("SET CHUNK 0 0 1 IN t META note = 'second'");
    (void)admin->Command("SET BLOCK 0 0 0 IN t n = 2");
    for (auto* client : {&plain, &slot, &forms}) { Error(client->Read(), "NO_TABLE"); Closed(*client); }
}

// Applies a REVOKE when the feed has read an ACK, before it accepts it.
class RevokeAtAck : public FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point == Point::kBeforeSlotAck && users && !std::exchange(revoked, true)) users->Revoke("reader", "t", Right::kRead);
    }
    std::shared_ptr<UserRegistry> users;
    bool revoked = false; // Only the feed thread runs the hook.
};

// An ACK checked after the REVOKE is applied is refused and never persisted.
void WatchAckRevoke(bool tls) {
    RevokeAtAck revoke;
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client slot(harness.port, tls); slot.Login("reader", "pw"); (void)Start(slot.Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*admin, 7);
    assert(Change(NextChange(slot)) == first);
    slot.Line("ACK " + std::to_string(first));
    WaitAck(*admin, "t", "consumer", first);
    const auto second = Set(*admin, 8);
    assert(Change(NextChange(slot)) == second);
    revoke.users = harness.engine().users();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &revoke);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    slot.Line("ACK " + std::to_string(second));
    Error(slot.Read(), "NO_TABLE"); Closed(slot);
    assert(revoke.revoked);
    // Takeover starts from every ACK the old owner accepted.
    auto next = harness.Connect();
    assert(Start(next->Command("WATCH t SLOT 'consumer' TAKEOVER")).second == first);
    Unwatch(*next);
}

// DROP USER ends the idle watches of its sessions with AUTH_REQUIRED at once,
// even when a user of the same name is created again with READ.
void WatchDroppedUser(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client plain(harness.port, tls); plain.Login("reader", "pw"); (void)Start(plain.Command("WATCH t"));
    Client slot(harness.port, tls); slot.Login("reader", "pw"); (void)Start(slot.Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*admin, 7);
    assert(Change(NextChange(plain)) == first && Change(NextChange(slot)) == first);
    admin->Ok("DROP USER reader");
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    const auto dropped = [](const Reply& reply) {
        Error(reply, "AUTH_REQUIRED");
        assert(reply.value.find("reason=user_dropped") != std::string::npos);
    };
    dropped(plain.Read()); Closed(plain);
    dropped(slot.Read()); Closed(slot);
    // The user created again watches with its own login.
    Client again(harness.port, tls); again.Login("reader", "pw"); (void)Start(again.Command("WATCH t"));
    const auto third = Set(*admin, 9);
    assert(Change(NextChange(again)) == third);
    Unwatch(again);
}

// A slot belongs to its owner: another user with READ cannot attach to it,
// even idle, and its saved position stays where the owner acknowledged it.
// ADMIN on `*` attaches to any slot. Dropping the owner leaves the slot to
// ADMIN on `*` until a user of that name exists again.
void SlotOwners(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    admin->Ok("CREATE SLOT 'implicit' ON t");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    for (const auto* user : {"reader", "other"}) {
        admin->Ok(std::string("CREATE USER ") + user + " VERIFIER '" + verifier + "'");
        admin->Ok(std::string("GRANT READ ON t TO ") + user);
    }
    const auto slots = admin->Command("SHOW SLOTS ON t");
    assert(Field(Slot(slots, "t", "consumer"), "owner").value == "reader");
    assert(Field(Slot(slots, "t", "implicit"), "owner").value == "admin");
    Client owner(harness.port, tls); owner.Login("reader", "pw");
    const auto start = Start(owner.Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*admin, 7);
    assert(Change(NextChange(owner)) == first);
    owner.Line("ACK " + std::to_string(first));
    WaitAck(*admin, "t", "consumer", first);
    Unwatch(owner);
    const auto second = Set(*admin, 8);
    Client other(harness.port, tls); other.Login("other", "pw");
    for (const auto& watch : {std::string("WATCH t SLOT 'consumer'"), std::string("WATCH t SLOT 'consumer' TAKEOVER"),
                              "WATCH t SLOT 'consumer' AFTER " + start.first + " 0", std::string("WATCH t SLOT 'implicit'")})
        Error(other.Command(watch), "PERMISSION_DENIED");
    admin->Ok("GRANT ADMIN ON t TO other"); // Table ADMIN is not enough.
    Error(other.Command("WATCH t SLOT 'consumer'"), "PERMISSION_DENIED");
    assert(Number(Field(Slot(admin->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == first);
    // An owner is shown to the owner itself and to MANAGES USERS only.
    const auto theirs = other.Command("SHOW SLOTS ON t");
    ExpectType(Field(Slot(theirs, "t", "consumer"), "owner"), '_', &theirs);
    ExpectType(Field(Slot(theirs, "t", "implicit"), "owner"), '_', &theirs);
    const auto mine = owner.Command("SHOW SLOTS ON t");
    assert(Field(Slot(mine, "t", "consumer"), "owner").value == "reader");
    ExpectType(Field(Slot(mine, "t", "implicit"), "owner"), '_', &mine);
    assert(Start(owner.Command("WATCH t SLOT 'consumer'")).second == first); Unwatch(owner);
    auto any = harness.Connect(); // admin has ADMIN on *.
    assert(Start(any->Command("WATCH t SLOT 'consumer'")).second == first); Unwatch(*any);
    other.Close();
    // The owner takes over a watch of its own.
    (void)Start(owner.Command("WATCH t SLOT 'consumer'"));
    admin->Ok("GRANT ADMIN ON * TO reader"); admin->Ok("REVOKE ADMIN ON * FROM reader"); // The owner's watch stays.
    assert(Change(NextChange(owner)) == second); // Delivered before the handoff.
    Client again(harness.port, tls); again.Login("reader", "pw");
    (void)Start(again.Command("WATCH t SLOT 'consumer' TAKEOVER"));
    Error(owner.Read(), "KILLED"); Closed(owner); Unwatch(again); again.Close();
    admin->Ok("DROP USER reader");
    assert(Field(Slot(admin->Command("SHOW SLOTS ON t"), "t", "consumer"), "owner").value == "reader");
    Client later(harness.port, tls); later.Login("other", "pw");
    Error(later.Command("WATCH t SLOT 'consumer'"), "PERMISSION_DENIED");
    (void)Start(any->Command("WATCH t SLOT 'consumer'")); Unwatch(*any);
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client created(harness.port, tls); created.Login("reader", "pw");
    assert(Start(created.Command("WATCH t SLOT 'consumer'")).second == first); Unwatch(created);
    // ADMIN on * attaches to another user's slot, and the watch needs that
    // right as long as it lasts; READ on t remains. Closure releases the slot
    // before another authorized user attaches to it.
    admin->Ok("GRANT ADMIN ON * TO other");
    assert(Start(later.Command("WATCH t SLOT 'consumer'")).second == first);
    assert(Change(NextChange(later)) == second);
    admin->Ok("REVOKE ADMIN ON * FROM other");
    Error(later.Read(), "NO_TABLE"); Closed(later);
    assert(Start(any->Command("WATCH t SLOT 'consumer'")).second == first); Unwatch(*any);
}

// A slot without a recorded owner, as CREATE SLOT makes without authentication,
// takes the user of its first authenticated attach. A failed owner write
// starts no watch and records nothing.
void FirstAttachOwner(bool tls) {
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin);
    (void)harness.catalog->Find("t")->CreateFeedSlot("legacy");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    for (const auto* user : {"reader", "other"}) {
        admin->Ok(std::string("CREATE USER ") + user + " VERIFIER '" + verifier + "'");
        admin->Ok(std::string("GRANT READ ON t TO ") + user);
    }
    const auto owner = [&](char type) {
        const auto listed = admin->Command("SHOW SLOTS ON t");
        const auto& field = Field(Slot(listed, "t", "legacy"), "owner");
        ExpectType(field, type, &listed);
        return field.value;
    };
    (void)owner('_');
    (void)harness.catalog->Find("t")->CreateFeedSlot("admin_first");
    (void)Start(admin->Command("WATCH t SLOT 'admin_first'")); Unwatch(*admin);
    assert(Field(Slot(admin->Command("SHOW SLOTS ON t"), "t", "admin_first"), "owner").value == "admin");
    const auto file = harness.directory.path() / "tables" / "t" / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
        Error(reader.Command("WATCH t SLOT 'legacy'"), "INTERNAL");
    }
    assert(reader.Command("PING").value == "PONG"); // No watch started.
    (void)owner('_');
    assert(LoadFile(file) == before);
    const auto first = Set(*admin, 7);
    (void)Start(reader.Command("WATCH t SLOT 'legacy'"));
    assert(owner('$') == "reader");
    assert(Change(NextChange(reader)) == first); // The watch streams as any other.
    Unwatch(reader);
    Client other(harness.port, tls); other.Login("other", "pw");
    Error(other.Command("WATCH t SLOT 'legacy'"), "PERMISSION_DENIED");
}

void WatchAdmissionPrecedesSlotChanges(bool tls) {
    Harness harness(tls, true, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 60000ms, 0ms, {}, 1U);
    auto admin = harness.Connect(); Create(*admin);
    const auto table = harness.catalog->Require("t");
    (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    for (const auto* user : {"first", "second"}) {
        admin->Ok(std::string("CREATE USER ") + user + " VERIFIER '" + verifier + "'");
        admin->Ok(std::string("GRANT READ ON t TO ") + user);
    }
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    Client first(harness.port, tls); first.Login("first", "pw");
    Error(first.Command("WATCH t SLOT 'workers' PARTITION 0"), "BUSY");
    const auto slots = admin->Command("SHOW SLOTS ON t");
    ExpectType(Field(Slot(slots, "t", "workers"), "owner"), '_', &slots);
    Unwatch(*ordinary);
    assert(ordinary->Command("PING").value == "PONG"); // Its capacity has returned to the pool.
    Client second(harness.port, tls); second.Login("second", "pw");
    (void)Start(second.Command("WATCH t SLOT 'workers' PARTITION 0"));
    Error(admin->Command("WATCH t SLOT 'workers' PARTITION 0 TAKEOVER"), "BUSY");
    Unwatch(second); // The refused takeover left the original socket attached.
}

void ShutdownBeforeSlotOwnerBind(bool tls) {
    struct Schedule final : CommandEngineTestHook, FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool binding = false, joined = false, released = false, finished = false;
        void Run(CommandEngineTestHook::Point point, std::string_view) override {
            if (point != CommandEngineTestHook::Point::kBeforeSlotOwnerBind) return;
            std::unique_lock lock(mutex);
            binding = true; changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
        void Run(FeedDeliveryTestHook::Point point, std::size_t) override {
            std::lock_guard lock(mutex);
            if (point == FeedDeliveryTestHook::Point::kAfterCatchUpJoin) joined = true;
            if (point == FeedDeliveryTestHook::Point::kAfterSlotFinish) finished = true;
            changed.notify_all();
        }
        void Wait(bool& flag) {
            std::unique_lock lock(mutex);
            if (!changed.wait_for(lock, 10s, [&] { return flag; })) throw std::runtime_error("slot bind shutdown hook timed out");
        }
        void Release() {
            std::lock_guard lock(mutex);
            released = true; changed.notify_all();
        }
    } schedule;
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin);
    const auto table = harness.catalog->Require("t");
    (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
    harness.engine().SetHookForTests(&schedule);
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    Cleanup release([&] { schedule.Release(); harness.engine().SetHookForTests(nullptr); });
    admin->Line("WATCH t SLOT 'workers' PARTITION 0");
    schedule.Wait(schedule.binding);
    harness.server().Stop();
    schedule.Wait(schedule.joined);
    { std::lock_guard lock(schedule.mutex); assert(!schedule.finished); }
    schedule.Release();
    harness.Restart();
    for (const auto& slot : table->ListFeedSlots()) assert(!slot.attached);
}

void SlotListingReservesReply(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 4 x 4");
    for (unsigned i = 0; i < 8U; ++i)
        writer->Ok("CREATE SLOT 'workers_" + std::to_string(i) + "' ON t PARTITIONS 256");
    auto credit = FeedDeliveryTestAccess::ReserveReplyCredit(harness.server(), 2147483648ULL - 1048576U);
    assert(credit);
    const auto refused = writer->Command("SHOW SLOTS");
    Error(refused, "BUSY");
    assert(refused.value.find("reason=reply_budget") != std::string::npos);
    assert(writer->Command("SHOW SLOTS ON t PREFIX 'workers_0'").items.size() == 1U);
    credit.reset();
    assert(writer->Command("SHOW SLOTS").items.size() == 8U);
}

void ArchiveHandover(bool tls) {
    // Fit the two-chunk transaction's raw state; the separate held-lease test
    // forces a witnessed reset with a 4096-byte single-chunk feed.
    Harness harness(tls, true, kDefaultSlotMaxBytes, 1h, 16384);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    writer->Ok("CREATE SLOT 'archive_area' ON t AREA 0 0 TO 0 0");
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    std::vector<Reply> expected;
    auto checkpoint = [&] {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(0, 0); lease->store().CheckpointForTests(1, 0);
    };
    for (unsigned n = 1; n <= 40; ++n) {
        (void)Set(*writer, n); expected.push_back(ordinary->Read());
        assert(expected.back().items[4].value == "admin");
        if (n % 8U == 0U) checkpoint();
    }
    writer->Ok("BEGIN");
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n = 41"), '_');
    ExpectType(writer->Command("SET BLOCK 4 0 IN t n = 42"), '_');
    const auto transaction = Number(writer->Command("COMMIT"));
    expected.push_back(ordinary->Read()); assert(Change(expected.back(), 2U) == transaction);
    checkpoint();
    (void)Number(writer->Command("DELETE BLOCK 0 0 FROM t")); expected.push_back(ordinary->Read());
    checkpoint(); // Empty-chunk GC is archived but must never appear as a change.
    FeedSlotTestAccess::Sync(*table);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    // Writes race archive catch-up and may evict the in-memory feed ring.
    for (unsigned n = 43; n <= 83; ++n) {
        (void)Set(*writer, n); expected.push_back(ordinary->Read());
    }
    FeedSlotTestAccess::Sync(*table);
    for (const auto& change : expected) assert(NextChange(*watch) == change);
    // A later live change proves the completed hand-over and excludes a duplicate/GC at its boundary.
    const auto live = Set(*writer, 84); FeedSlotTestAccess::Sync(*table);
    const auto live_entry = ordinary->Read();
    assert(Change(live_entry) == live && NextChange(*watch) == live_entry);
    assert(!watch->Ready(100ms));
    Unwatch(*watch); Unwatch(*ordinary);
    (void)Start(watch->Command("WATCH t SLOT 'archive_area' AREA 0 0 TO 0 0"));
    for (auto change : expected) {
        auto& blocks = change.items[6].items;
        std::erase_if(blocks, [](const Reply& block) { return block.items[0].value == "4"; });
        change.items[6].value = std::to_string(blocks.size());
        assert(NextChange(*watch) == change);
    }
    assert(NextChange(*watch) == live_entry); assert(!watch->Ready(100ms)); Unwatch(*watch);
    writer->Ok("CREATE SLOT 'area' ON t AREA 0 0 TO 0 0");
    auto area = harness.Connect();
    const auto start = Start(area->Command("WATCH t SLOT 'area' AREA 0 0 TO 0 0"));
    const auto outside = Set(*writer, 90, 4); FeedSlotTestAccess::Sync(*table);
    // A revision skipped by AREA is not a revision the client has received.
    area->Line("ACK " + std::to_string(outside)); Error(area->Read(), "INVALID_ARGUMENT");
    assert(!area->Ready(100ms));
    const auto inside = Set(*writer, 91); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*area)) == inside && inside > start.second);
    area->Line("ACK " + std::to_string(inside)); Unwatch(*area);
}

class SyncPause : public FeedSlotTestHook {
  public:
    void Run(Point point, std::uint64_t revision) override {
        if (point != Point::kBeforeSync || revision == 0U) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true; cv_.notify_all();
        cv_.wait(lock, [&] { return released_; });
    }
    void Wait() { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return entered_; })); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    std::mutex mutex_; std::condition_variable cv_; bool entered_ = false; bool released_ = false;
};
void DurableGate(bool tls) {
    SyncPause pause; // Outlives the server and every callback that loaded it.
    std::atomic<std::size_t> notifications{0U};
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    FeedOptions notify;
    notify.notify = [&] { notifications.fetch_add(1U, std::memory_order_relaxed); };
    auto witness = table->SubscribeFeed(notify);
    FeedSlotTestAccess::SetHook(*table, &pause);
    Cleanup hook_cleanup([&] { pause.Release(); FeedSlotTestAccess::SetHook(*table, nullptr); });
    const auto revision = Set(*writer, 7);
    assert(Change(ordinary->Read()) == revision);
    std::exception_ptr sync_error;
    std::thread sync([&] {
        try { FeedSlotTestAccess::Sync(*table); }
        catch (const std::exception&) { sync_error = std::current_exception(); }
    });
    Cleanup thread_cleanup([&] { pause.Release(); if (sync.joinable()) sync.join(); });
    pause.Wait();
    assert(!watch->Ready(150ms)); // WAL bytes flushed, but fsync/written frontier still withheld.
    const auto ping = writer->Command("PING"); assert(ping.value == "PONG");
    const auto before_sync = notifications.load(std::memory_order_relaxed);
    pause.Release(); sync.join(); if (sync_error) std::rethrow_exception(sync_error);
    assert(notifications.load(std::memory_order_relaxed) > before_sync);
    assert(Change(NextChange(*watch)) == revision); // No new change is needed to wake the watch.
    FeedSlotTestAccess::SetHook(*table, nullptr);
    Unwatch(*watch); Unwatch(*ordinary);
}

void ChannelProgressBeforeUndurableEntry(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " CHANNEL 'audit'");
    const auto table = harness.catalog->Find("t");
    auto watch = SlotWatch::Create(table, "consumer", {.progress_interval = 1h});
    assert(watch->Activate());
    auto witness = table->SubscribeFeed();
    const auto skipped = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    assert(feed_test::Next(*witness)->position.revision == skipped);
    assert(watch->WorkStep() && SlotAckDeadlineTestAccess::Cursor(*watch) == skipped);

    const auto blocked = Number(writer->Command("SET BLOCK 0 0 IN t n=2 PUBLISH 'audit' 'kept'"));
    assert(feed_test::Next(*witness)->position.revision == blocked);
    assert(table->ListFeedSlots().front().durable_watermark == skipped);
    SlotAckDeadlineTestAccess::ProgressDue(*watch);
    assert(watch->WorkStep());
    constexpr std::size_t budget = 1024U * 1024U;
    FeedEntry expected;
    expected.kind = FeedEntry::Kind::kProgress;
    expected.position = {watch->position().epoch, skipped};
    const auto progress = watch->Take(budget);
    assert(progress && progress->revision == skipped && *progress->bytes == EncodeFeedEntry(expected));
    watch->Sent(skipped);
    watch->Consumed(progress->bytes->size());
    assert(watch->Ack(skipped) == SlotWatch::AckResult::kAccepted);
    assert(!watch->Take(budget));
    FeedSlotTestAccess::Sync(*table);
    assert(watch->WorkStep());
    const auto schema = watch->Take(budget);
    assert(schema && !schema->revision);
    watch->Consumed(schema->bytes->size());
    const auto mutation = watch->Take(budget);
    assert(mutation && mutation->revision == blocked);
    watch->Consumed(mutation->bytes->size());
    watch->Cancel();
    assert(watch->WorkStep());
}

class AdmissionSchedule : public FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t bytes) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforeIoScan && armed_ && !entered_) {
            entered_ = true; cv_.notify_all();
            cv_.wait(lock, [&] { return released_; });
        } else if (point == Point::kAfterAdmission) {
            admitted_ = bytes; cv_.notify_all();
        } else if (point == Point::kAfterIoAdd) {
            ++added_; cv_.notify_all();
        }
    }
    void Arm() {
        std::unique_lock lock(mutex_);
        assert(cv_.wait_for(lock, 10s, [&] { return added_ == 1U && admitted_ != 0U; }));
        added_ = 0U; admitted_ = 0U; armed_ = true;
    }
    void WaitForScan() { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return entered_; })); }
    std::size_t WaitForAdmission() {
        std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return admitted_ != 0U; }));
        return admitted_;
    }
    void WaitForJoin(std::size_t count) { std::unique_lock lock(mutex_); assert(cv_.wait_for(lock, 10s, [&] { return added_ >= count; })); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    std::mutex mutex_; std::condition_variable cv_;
    bool armed_ = false, entered_ = false, released_ = false;
    std::size_t admitted_ = 0U, added_ = 0U;
};
void AdmittedChangeSurvivesShareShrink(bool tls) {
    AdmissionSchedule schedule; // Outlives both delivery threads.
    constexpr std::size_t budget = 32768U;
    constexpr std::size_t ordinary_count = 3U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(4096)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'consumer' ON t");
    auto table = harness.catalog->Find("t");
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    Cleanup cleanup([&] { schedule.Release(); FeedDeliveryTestAccess::SetHook(harness.server(), nullptr); });
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    // First delivery establishes activation, schema and the full initial quota.
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*watch)) == first);
    schedule.Arm(); // Initial publication callbacks must finish before counting new joins.
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule); // Wake the armed I/O scan.
    schedule.WaitForScan(); // Hold I/O before its next incoming-watch/quota scan.
    writer->Ok("BEGIN");
    for (unsigned x = 0U; x < 6U; ++x)
        ExpectType(writer->Command("SET BLOCK " + std::to_string(x % 4U) + " " + std::to_string(x / 4U) +
            " IN t label = '" + std::string(1500U, 'x') + "'"), '_');
    const auto revision = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    const auto admitted = schedule.WaitForAdmission();
    assert(admitted > budget / (ordinary_count + 1U) && admitted <= budget - 128U);
    std::vector<std::unique_ptr<Client>> ordinary;
    for (std::size_t i = 0U; i < ordinary_count; ++i) {
        ordinary.push_back(harness.Connect());
        (void)Start(ordinary.back()->Command("WATCH t"));
    }
    schedule.WaitForJoin(ordinary_count); // Every plain WATCH is handed to the I/O thread.
    schedule.Release(); // The scan reduces the slot share below its accepted output.
    const auto change = watch->Read(); assert(Change(change, 6U) == revision);
    watch->Line("ACK " + std::to_string(revision)); Unwatch(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == revision);
    for (auto& client : ordinary) Unwatch(*client);
}

void SlotPushBatching(bool tls) {
    struct ObserveBatch : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool held = false, released = false;
        bool observe_durable = false, waiting_for_durable = false;
        std::size_t admissions = 0U, offered = 0U;
        void Run(Point point, std::size_t count) override {
            std::unique_lock lock(mutex);
            if (point == Point::kBeforeIoScan && !held) {
                held = true;
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            } else if (point == Point::kAfterAdmission) {
                ++admissions;
                changed.notify_all();
            } else if (point == Point::kBeforePlainFeedWrite) {
                offered = std::max(offered, count);
            } else if (point == Point::kSlotWaitingForDurable) {
                if (observe_durable) waiting_for_durable = true;
                changed.notify_all();
            }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } hook;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'partial' ON t");
    const auto table = harness.catalog->Find("t");
    auto partial = SlotWatch::Create(table, "partial", {});
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    // Prove the I/O thread has activated the watch before pausing its pulls.
    const auto first = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*watch)) == first);
    auto witness = table->SubscribeFeed();
    FeedDeliveryTestAccess::SetHook(harness.server(), &hook);
    Cleanup clear([&] { hook.Release(); FeedDeliveryTestAccess::SetHook(harness.server(), nullptr); });
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.changed.wait_for(lock, 10s, [&] { return hook.held; }));
    }
    std::vector<std::uint64_t> revisions;
    for (unsigned value = 2U; value <= 33U; ++value) revisions.push_back(Set(*writer, value));
    for (const auto revision : revisions) {
        const auto entry = witness->Next(10s);
        assert(entry && entry->position.revision == revision);
    }
    FeedSlotTestAccess::Sync(*table);
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.changed.wait_for(lock, 10s, [&] { return hook.admissions == revisions.size(); }));
        hook.observe_durable = true;
    }
    const auto future = Set(*writer, 34U);
    const auto entry = witness->Next(10s);
    assert(entry && entry->position.revision == future);
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.changed.wait_for(lock, 10s, [&] { return hook.waiting_for_durable; }));
    }
    hook.Release();
    for (const auto revision : revisions) assert(Change(watch->Read()) == revision);
    if (!tls) {
        std::lock_guard lock(hook.mutex);
        assert(hook.offered == revisions.size());
    }
    watch->Line("ACK " + std::to_string(future));
    Error(watch->Read(), "INVALID_ARGUMENT");
    watch->Line("ACK " + std::to_string(revisions.back()));
    // Any push here would be from beyond the fixed durable frontier.
    watch->Ok("UNWATCH");
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == revisions.back());
    // A different watch's terminal reply can still be charged when the
    // synthetic slot starts its partial-write check.
    constexpr std::size_t terminal_bytes = std::string_view("+OK\r\n").size();
    SlotAckDeadlineTestAccess::ChargeTable(*partial, terminal_bytes);
    Cleanup release([&] { SlotAckDeadlineTestAccess::ReleaseTable(*partial, terminal_bytes); });
    AckDeadlineIoTestAccess::PartialSlotBatch(harness.server(), partial, revisions[0], revisions[1]);
    partial->Cancel();
    assert(partial->WorkStep());
}

void SlotArchiveReadDoesNotHoldReadyPush(bool tls) {
    struct PauseReplay : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool io_polled = false, released = false;
        unsigned reads = 0U;
        void Run(Point point, std::size_t count) override {
            std::unique_lock lock(mutex);
            if (point == Point::kBeforeIoPoll && count == 1U) {
                io_polled = true;
                changed.notify_all();
            }
            if (point != Point::kBeforeSlotArchiveRead) return;
            if (++reads == 1U) {
                // The activation scan must finish before the first push is
                // admitted, so that scan cannot deliver it without a wake.
                changed.wait(lock, [&] { return io_polled || released; });
            } else if (reads == 2U) {
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } pause;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    const auto write_and_drain = [&](unsigned value) {
        struct Notice { std::promise<void> done; std::once_flag once; };
        const auto notice = std::make_shared<Notice>();
        FeedOptions options;
        options.notify = [notice] { std::call_once(notice->once, [&] { notice->done.set_value(); }); };
        auto witness = table->SubscribeFeed(options);
        const auto revision = Set(*writer, value);
        assert(notice->done.get_future().wait_for(10s) == std::future_status::ready);
        assert(feed_test::Next(*witness)->position.revision == revision);
        return revision;
    };
    const auto first = write_and_drain(1U), second = write_and_drain(2U);
    FeedSlotTestAccess::Sync(*table);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &pause);
    Cleanup clear([&] { pause.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    {
        std::unique_lock lock(pause.mutex);
        assert(pause.changed.wait_for(lock, 10s, [&] { return pause.reads == 2U; }));
    }
    assert(Change(NextChange(*watch)) == first);
    pause.Release();
    assert(Change(NextChange(*watch)) == second);
    Unwatch(*watch);
}

void SlotReadyChangeBatches(bool tls, bool archived) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    const auto attach = [&] {
        auto watch = SlotWatch::Create(table, "consumer", {});
        assert(watch->Activate());
        return watch;
    };
    auto watch = archived ? std::shared_ptr<SlotWatch>{} : attach();
    auto witness = table->SubscribeFeed();
    std::vector<std::uint64_t> revisions;
    std::vector<std::size_t> sizes;
    const unsigned changes = archived ? 96U : 5U;
    for (unsigned n = 1U; n <= changes; ++n) {
        revisions.push_back(Set(*writer, n));
        const auto entry = feed_test::Next(*witness);
        assert(entry->position.revision == revisions.back() && entry->protocol_frame);
        sizes.push_back(entry->protocol_frame->size());
    }
    FeedSlotTestAccess::Sync(*table);
    if (archived) {
        watch = attach();
        auto reader = table->ReadFeedArchive(watch->position());
        sizes = SlotAckDeadlineTestAccess::CacheArchive(*watch, reader);
        assert(sizes.size() == revisions.size());
    }
    const auto future = Set(*writer, changes + 1U);
    assert(feed_test::Next(*witness)->position.revision == future);
    assert(FeedSlotTestAccess::GetStatus(*table, "consumer").durable_watermark < future);
    SlotAckDeadlineTestAccess::ObserveBatches(*watch);
    const auto drain = [&](std::size_t quota) {
        std::vector<std::uint64_t> sent;
        std::array<SlotWatch::Output, 64U> output;
        for (;;) {
            const auto charge = SlotAckDeadlineTestAccess::Charged(*watch);
            const auto* suffix = SlotAckDeadlineTestAccess::QueuedOutput(*watch, output.size());
            const auto count = SlotAckDeadlineTestAccess::TakeBatch(*watch, output, quota);
            assert(SlotAckDeadlineTestAccess::Charged(*watch) == charge);
            if (suffix) assert(count == output.size() && SlotAckDeadlineTestAccess::QueuedOutput(*watch, 0U) == suffix);
            if (count == 0U) break;
            for (const auto& frame : std::span{output}.first(count)) {
                if (frame.revision) {
                    watch->Sent(*frame.revision);
                    sent.push_back(*frame.revision);
                }
                watch->Consumed(frame.bytes->size());
            }
        }
        assert(SlotAckDeadlineTestAccess::Charged(*watch) == 0U);
        return sent;
    };
    // The first revision establishes the schema outside the batch path.
    assert(watch->WorkStep() && drain(kDefaultFeedBufferBytes) == std::vector<std::uint64_t>{revisions[0]});
    const auto quota = sizes[1] + sizes[2];
    watch->SetQuota(quota);
    (void)SlotAckDeadlineTestAccess::WorkBatch(*watch);
    assert(SlotAckDeadlineTestAccess::BatchChanges(*watch, archived) == 2U);
    bool rejected = false;
    try { (void)watch->Ack(revisions[2]); } catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected); // Queued changes are not yet eligible for ACK.
    assert((drain(quota) == std::vector<std::uint64_t>{revisions[1], revisions[2]}));
    assert(watch->Ack(revisions[2]) == SlotWatch::AckResult::kAccepted);

    watch->SetQuota(kDefaultFeedBufferBytes);
    const auto admitted = SlotAckDeadlineTestAccess::BatchChanges(*watch, archived);
    (void)SlotAckDeadlineTestAccess::WorkBatch(*watch);
    if (archived) assert(SlotAckDeadlineTestAccess::BatchChanges(*watch, true) - admitted > 64U);
    assert(drain(kDefaultFeedBufferBytes) == std::vector<std::uint64_t>(revisions.begin() + 3, revisions.end()));
    assert(watch->Ack(revisions.back()) == SlotWatch::AckResult::kAccepted);
    watch->Unwatch();
    assert(watch->WorkStep() && watch->Finished());
    assert(FeedSlotTestAccess::GetStatus(*table, "consumer").position.revision == revisions.back());
}

#ifndef _WIN32
void SlotArchiveScatter(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    auto witness = table->SubscribeFeed();
    std::uint64_t last = 0U;
    for (unsigned n = 1U; n <= 96U; ++n) {
        last = Set(*writer, n);
        assert(feed_test::Next(*witness)->position.revision == last);
    }
    FeedSlotTestAccess::Sync(*table);
    auto slot = SlotWatch::Create(table, "consumer", {.progress_interval = 1h});
    auto reader = table->ReadFeedArchive(slot->position());
    int sockets[2]{};
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0);
    Cleanup close_pair([&] { for (const int socket : sockets) server_detail::CloseSocket(socket); });
    for (const int socket : sockets) assert(server_detail::SetSocketNonBlocking(socket, true, nullptr));
    AckDeadlineIoTestAccess::ArchiveScatter(harness.server(), slot, reader, last, sockets[0], sockets[1]);
}
#endif

struct PauseSlotDiscovery : FeedWalPrefixTestHook {
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false, released = false;
    void Run(Point point, ChunkCoord) override {
        if (point != Point::kBeforeDirectoryRead) return;
        std::unique_lock lock(mutex);
        entered = true;
        changed.notify_all();
        changed.wait(lock, [&] { return released; });
    }
    void Wait() {
        std::unique_lock lock(mutex);
        assert(changed.wait_for(lock, 10s, [&] { return entered; }));
    }
    void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
};

void SlotArchiveOpenDoesNotHoldLiveDelivery(bool tls) {
    PauseSlotDiscovery pause;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    const auto table = harness.catalog->Find("t");
    const auto first = Set(*writer, 1U);
    writer->Ok("CREATE SLOT 'live' ON t");
    auto live = harness.Connect();
    assert(Start(live->Command("WATCH t SLOT 'live'")).second >= first);

    auto slow = harness.Connect();
    FeedWalPrefixTestAccess::SetHook(&pause);
    Cleanup clear([&] { pause.Release(); FeedWalPrefixTestAccess::SetHook(nullptr); });
    (void)Start(slow->Command("WATCH t SLOT 'consumer'"));
    pause.Wait();
    // The slow open is inside discovery with its captured frontier and
    // retention pin. A later durable change must still reach the live slot.
    const auto second = Set(*writer, 2U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*live)) == second);
    pause.Release();
    assert(Change(NextChange(*slow)) == first);
    assert(Change(NextChange(*slow)) == second);
    Unwatch(*slow); Unwatch(*live);
}

void SlotDisconnectDuringDiscoveryDoesNotHoldDelivery(bool tls) {
    PauseSlotDiscovery pause;
    struct FinishObserver : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool finished = false;
        void Run(Point point, std::size_t) override {
            if (point != Point::kAfterSlotFinish) return;
            std::lock_guard lock(mutex);
            finished = true;
            changed.notify_all();
        }
    } finish;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    (void)Set(*writer, 1U);
    const auto table = harness.catalog->Find("t");
    FeedSlotTestAccess::Sync(*table);
    writer->Ok("CREATE TABLE other (n u8) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'live' ON other");
    auto live = harness.Connect();
    (void)Start(live->Command("WATCH other SLOT 'live'"));
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &finish);
    FeedWalPrefixTestAccess::SetHook(&pause);
    Cleanup clear([&] {
        pause.Release();
        FeedWalPrefixTestAccess::SetHook(nullptr);
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
    });
    auto slow = harness.Connect();
    (void)Start(slow->Command("WATCH t SLOT 'consumer'"));
    pause.Wait();
    slow->Close();
    {
        std::unique_lock lock(finish.mutex);
        assert(finish.changed.wait_for(lock, 10s, [&] { return finish.finished; }));
    }
    assert(!table->ListFeedSlots().front().attached);
    auto other = harness.catalog->Find("other");
    const auto revision = Number(writer->Command("SET BLOCK 0 0 IN other n = 2"));
    FeedSlotTestAccess::Sync(*other);
    assert(Change(NextChange(*live)) == revision);
    pause.Release();
    Unwatch(*live);
}

void SlotArchiveOpensInRequestOrder(bool tls) {
    struct OpenOrder : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        std::vector<std::size_t> queued, opened;
        bool release_one = false, release_all = false;
        void Run(Point point, std::size_t token) override {
            if (point != Point::kSlotArchiveQueued && point != Point::kBeforeSlotArchiveOpen) return;
            std::unique_lock lock(mutex);
            if (point == Point::kSlotArchiveQueued) queued.push_back(token);
            else {
                opened.push_back(token);
                const auto ordinal = opened.size();
                changed.notify_all();
                if (ordinal == 2U || ordinal == 3U)
                    changed.wait(lock, [&] { return release_all || (ordinal == 2U && release_one); });
            }
            changed.notify_all();
        }
        void Unblock() { std::lock_guard lock(mutex); release_all = true; changed.notify_all(); }
    } order;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    // Two opens of the same range now share a request. Use independent
    // tables to occupy both discovery workers and exercise their queue.
    for (const std::string name : {"block_a", "block_b", "newer"}) {
        writer->Ok("CREATE TABLE " + name + " (n u8) CHUNK 4 x 4");
        writer->Ok("CREATE SLOT 's' ON " + name);
        (void)Number(writer->Command("SET BLOCK 0 0 IN " + name + " n = 1"));
        FeedSlotTestAccess::Sync(*harness.catalog->Find(name));
    }
    const auto table = harness.catalog->Find("t");
    const auto first = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    const auto second = Set(*writer, 2U);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &order);
    Cleanup clear([&] {
        order.Unblock();
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
    });
    auto older = harness.Connect();
    (void)Start(older->Command("WATCH t SLOT 'consumer'"));
    assert(Change(NextChange(*older)) == first);
    auto block_a = harness.Connect();
    (void)Start(block_a->Command("WATCH block_a SLOT 's'"));
    auto block_b = harness.Connect();
    (void)Start(block_b->Command("WATCH block_b SLOT 's'"));
    {
        std::unique_lock lock(order.mutex);
        assert(order.changed.wait_for(lock, 10s, [&] { return order.opened.size() == 3U; }));
    }
    auto newer = harness.Connect();
    (void)Start(newer->Command("WATCH newer SLOT 's'"));
    {
        std::unique_lock lock(order.mutex);
        assert(order.changed.wait_for(lock, 10s, [&] { return order.queued.size() == 4U; }));
    }
    FeedSlotTestAccess::Sync(*table);
    {
        std::unique_lock lock(order.mutex);
        assert(order.changed.wait_for(lock, 10s, [&] { return order.queued.size() == 5U; }));
        assert(order.queued[0] == order.queued[4]);
        order.release_one = true;
        order.changed.notify_all();
        assert(order.changed.wait_for(lock, 10s, [&] { return order.opened.size() >= 4U; }));
        assert(order.opened[3] == order.queued[3]);
    }
    order.Unblock();
    assert(Change(NextChange(*older)) == second);
    for (auto* watch : {older.get(), block_a.get(), block_b.get(), newer.get()}) Unwatch(*watch);
}

void ManySlotsResumeReplayAndPartialWrites(bool tls, bool descending) {
    constexpr std::size_t watches = 8U;
    constexpr std::size_t departing = watches - 2U;
    constexpr std::size_t late = watches - 1U;
    constexpr std::size_t feed_bytes = 4096U;
    struct ReplaySchedule : FeedDeliveryTestHook {
        explicit ReplaySchedule(std::size_t initial) : initial(initial) {}
        const std::size_t initial;
        std::mutex mutex;
        std::condition_variable changed;
        std::set<std::size_t> waiting;
        bool departed = false, released = false;
        std::size_t reads = 0U, yields = 0U, partials = 0U, opened = 0U;
        std::size_t PlainSlotWriteLimit(std::size_t limit) const noexcept override {
            assert(limit == 64U * 1024U);
            return 53U;
        }
        void Run(Point point, std::size_t count) override {
            std::unique_lock lock(mutex);
            if (point == Point::kBeforeSlotArchiveOpen) {
                ++opened;
                changed.notify_all();
                changed.wait(lock, [&] { return waiting.size() >= initial || released; });
            } else if (point == Point::kBeforeSlotArchiveRead) {
                if (++reads == 2U) {
                    changed.notify_all();
                    changed.wait(lock, [&] { return released; });
                }
            } else if (point == Point::kSlotArchiveWaiting) {
                waiting.insert(count);
                changed.notify_all();
            } else if (point == Point::kAfterSlotCancel) {
                departed = true;
                changed.notify_all();
            } else if (point == Point::kSlotReplayYield) {
                ++yields;
            } else if (point == Point::kAfterPartialFeedWrite) {
                ++partials;
            }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } schedule(late);
    struct DecodeCount : FeedWalPrefixTestHook {
        std::atomic<std::size_t> segments{0U}, frames{0U};
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kArchiveSegmentStart) { ++segments; ++frames; }
            if (point == Point::kArchiveFrameDecoded) ++frames;
        }
    } decoded;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, feed_bytes, {}, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u16, label text(128)) CHUNK 4 x 4");
    const auto table = harness.catalog->Find("t");
    for (std::size_t i = 0U; i < watches; ++i)
        writer->Ok("CREATE SLOT 's" + std::to_string(i) + "' ON t" + (i == late ? " COLUMNS n NO BEFORE" : ""));
    std::vector<std::uint64_t> expected;
    for (unsigned value = 1U; value <= 224U; ++value) {
        expected.push_back(Set(*writer, value));
        if (value == 192U || value == 224U) {
            auto lease = table->Acquire();
            lease->store().CheckpointForTests(0, 0);
        }
    }
    FeedSlotTestAccess::Sync(*table);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    const auto& epoch = Field(Slot(listed, "t", "s0"), "epoch");
    ExpectType(epoch, '$');

    std::array<std::unique_ptr<Client>, watches> clients;
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    FeedWalPrefixTestAccess::SetHook(&decoded);
    Cleanup clear([&] {
        schedule.Release();
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
        FeedWalPrefixTestAccess::SetHook(nullptr);
    });
    const auto attach = [&](std::size_t i) {
        const auto after = expected[159U + i];
        auto watch = harness.Connect();
        const auto start = Start(watch->Command("WATCH t SLOT 's" + std::to_string(i) + "' AFTER " +
            epoch.value + " " + std::to_string(after)));
        assert(start.first == epoch.value && start.second == after);
        clients[i] = std::move(watch);
    };
    const auto order = [&](std::size_t i) { return descending ? late - 1U - i : i; };
    attach(order(0U));
    {
        std::unique_lock lock(schedule.mutex);
        assert(schedule.changed.wait_for(lock, 10s, [&] { return schedule.opened == 1U; }));
    }
    for (std::size_t i = 1U; i < late; ++i) attach(order(i));
    {
        std::unique_lock lock(schedule.mutex);
        assert(schedule.changed.wait_for(lock, 10s, [&] { return schedule.reads == 2U; }));
    }
    assert(decoded.frames.load() > 0U && decoded.frames.load() < expected.size());
    attach(late);
    clients[departing]->Close();
    {
        std::unique_lock lock(schedule.mutex);
        assert(schedule.changed.wait_for(lock, 10s, [&] { return schedule.departed; }));
    }
    schedule.Release();
    for (std::size_t j = 160U; j < expected.size(); ++j) {
        for (std::size_t i = 0U; i < watches; ++i) {
            if (i == departing || j < 160U + i) continue;
            const auto change = j == 160U + i ? NextChange(*clients[i]) : clients[i]->Read();
            assert(Change(change) == expected[j]);
            if (i == late) {
                const auto& block = change.items[6].items.front();
                assert(block.items[2].type == '_' && block.items[3].items.size() == 1U);
                assert(Number(block.items[3].items.front()) == j + 1U);
            }
        }
    }
    {
        std::lock_guard lock(schedule.mutex);
        assert(schedule.opened == 1U && schedule.yields != 0U);
        if (!tls) assert(schedule.partials >= watches);
    }
    assert(decoded.segments.load() == 2U && decoded.frames.load() == expected.size());
    for (std::size_t i = 0U; i < watches; ++i) {
        if (i == departing) continue;
        clients[i]->Line("ACK " + std::to_string(expected.back()));
        clients[i]->Ok("UNWATCH");
    }
    for (const auto& slot : table->ListFeedSlots()) {
        assert(!slot.attached);
        if (slot.name != "s" + std::to_string(departing)) assert(slot.position.revision == expected.back());
    }
}

void SharedArchiveSlowSlot(bool tls) {
    constexpr std::size_t budget = 4096U;
    constexpr unsigned writes = 96U;
    constexpr std::size_t label_bytes = 1800U;
    // The unacknowledged receipts hold the slow cursor well before the last
    // 256 KiB of decoded changes. Each update's two labels are charged in
    // both the decoded rows and the encoded frame.
    constexpr auto max_retained = 1U + (256U * 1024U) / (4U * label_bytes);
    static_assert(writes > (budget / 2U) / SlotAckDeadlineTestAccess::kReceipt + max_retained);
    struct WaitForWatches : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        unsigned opened = 0U;
        std::size_t slow_token = 0U;
        bool polled = false, released = false, slow_missed = false;
        void Run(Point point, std::size_t count) override {
            std::unique_lock lock(mutex);
            if (point == Point::kBeforeSlotArchiveOpen) {
                if (++opened == 1U) {
                    slow_token = count;
                    changed.notify_all();
                    changed.wait(lock, [&] { return polled || released; });
                }
            }
            if (point == Point::kBeforeIoPoll && count == 2U) { polled = true; changed.notify_all(); }
            if (point == Point::kSlotArchiveWindowMiss && count == slow_token) slow_missed = true;
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } schedule;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget, {}, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(" + std::to_string(label_bytes) + ")) CHUNK 4 x 4");
    // Bound the slow watch's wire output while it withholds ACKs. The shared
    // window still retains the full labels for the fast watch.
    writer->Ok("CREATE SLOT 'slow' ON t COLUMNS n NO BEFORE");
    writer->Ok("CREATE SLOT 'fast' ON t");
    const auto table = harness.catalog->Find("t");
    std::vector<std::uint64_t> revisions;
    // Hold durability at the first revision until both watches have read it.
    for (unsigned i = 1U; i <= writes; ++i) {
        revisions.push_back(Number(writer->Command("SET BLOCK 0 0 IN t n = " + std::to_string(i) +
            ", label = '" + std::string(label_bytes, i % 2U == 0U ? 'a' : 'b') + "'")));
        if (i == 1U) FeedSlotTestAccess::Sync(*table);
    }
    auto slow = harness.Connect(), fast = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    const auto start = Start(slow->Command("WATCH t SLOT 'slow' ACK TIMEOUT 3600000"));
    {
        std::unique_lock lock(schedule.mutex);
        assert(schedule.changed.wait_for(lock, 10s, [&] { return schedule.opened == 1U; }));
    }
    assert(Start(fast->Command("WATCH t SLOT 'fast'")) == start);
    assert(Change(NextChange(*slow)) == revisions.front());
    assert(Change(NextChange(*fast)) == revisions.front());
    {
        std::lock_guard lock(schedule.mutex);
        assert(schedule.opened == 1U);
    }
    assert(FeedSlotTestAccess::GetStatus(*table, "fast").durable_watermark == revisions.front());
    FeedSlotTestAccess::Sync(*table);
    for (std::size_t i = 1U; i < revisions.size(); ++i) assert(Change(fast->Read()) == revisions[i]);
    assert(FeedSlotTestAccess::GetStatus(*table, "slow").position.revision == start.second);
    slow->Line("ACK " + std::to_string(revisions.front()));
    for (std::size_t i = 1U; i < revisions.size(); ++i) {
        assert(Change(slow->Read()) == revisions[i]);
        slow->Line("ACK " + std::to_string(revisions[i]));
    }
    slow->Ok("UNWATCH");
    fast->Line("ACK " + std::to_string(revisions.back()));
    fast->Ok("UNWATCH");
    {
        std::lock_guard lock(schedule.mutex);
        assert(schedule.slow_missed);
    }
    for (const auto& slot : table->ListFeedSlots()) assert(slot.position.revision == revisions.back());
}

void SharedArchiveRestart(bool tls) {
    struct StopDuringReplay : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        unsigned opened = 0U, reads = 0U;
        bool stopping = false, released = false;
        void Run(Point point, std::size_t) override {
            std::unique_lock lock(mutex);
            if (point == Point::kSlotArchiveAdopted) ++opened;
            if (point == Point::kBeforeSlotArchiveRead && opened == 2U && ++reads == 2U) {
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            }
            if (point == Point::kBeforeCatchUpJoin) { stopping = true; changed.notify_all(); }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } stop;
    struct Persisted : FeedSlotTestHook {
        std::promise<void> done;
        std::once_flag once;
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kAfterAckPersist) std::call_once(once, [&] { done.set_value(); });
        }
    } persisted;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'peer' ON t");
    auto table = harness.catalog->Find("t");
    std::vector<std::uint64_t> revisions{Set(*writer, 1U)};
    FeedSlotTestAccess::Sync(*table);
    for (unsigned i = 2U; i <= 5U; ++i) revisions.push_back(Set(*writer, i));
    auto first = harness.Connect(), peer = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &stop);
    FeedSlotTestAccess::SetHook(*table, &persisted);
    Cleanup clear([&] {
        stop.Release();
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
        if (table) FeedSlotTestAccess::SetHook(*table, nullptr);
    });
    const auto initial = Start(first->Command("WATCH t SLOT 'consumer'"));
    assert(Start(peer->Command("WATCH t SLOT 'peer'")) == initial);
    assert(Change(NextChange(*first)) == revisions.front());
    assert(Change(NextChange(*peer)) == revisions.front());
    first->Line("ACK " + std::to_string(revisions.back()));
    Error(first->Read(), "INVALID_ARGUMENT");
    first->Line("ACK " + std::to_string(revisions.front()));
    assert(persisted.done.get_future().wait_for(10s) == std::future_status::ready);
    assert(FeedSlotTestAccess::GetStatus(*table, "consumer").position.revision == revisions.front());
    FeedSlotTestAccess::Sync(*table);
    {
        std::unique_lock lock(stop.mutex);
        assert(stop.changed.wait_for(lock, 10s, [&] { return stop.reads == 2U; }));
    }
    harness.server().Stop();
    {
        std::unique_lock lock(stop.mutex);
        assert(stop.changed.wait_for(lock, 10s, [&] { return stop.stopping; }));
    }
    stop.Release();
    FeedSlotTestAccess::SetHook(*table, nullptr);
    table.reset();
    first.reset(); peer.reset(); writer.reset();
    harness.Restart(true);
    first = harness.Connect(); peer = harness.Connect();
    assert(Start(first->Command("WATCH t SLOT 'consumer'")) == std::make_pair(initial.first, revisions.front()));
    assert(Start(peer->Command("WATCH t SLOT 'peer'")) == initial);
    assert(Change(NextChange(*peer)) == revisions.front());
    for (std::size_t i = 1U; i < revisions.size(); ++i) {
        assert(Change(NextChange(*first)) == revisions[i]);
        assert(Change(NextChange(*peer)) == revisions[i]);
    }
    first->Ok("UNWATCH");
    peer->Ok("UNWATCH");
}

// The first archive pass ends at a durable frontier below the live join
// point. The next reader continues it: the chunk's earlier frames are not
// replayed, so no turn of the second pass ends without a change.
void SlotArchiveContinuesBelowJoinPoint(bool tls) {
    struct Turns : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        std::size_t opened = 0U, yields_after_reopen = 0U;
        std::size_t published = 0U;
        bool released = false;
        void Run(Point point, std::size_t) override {
            std::unique_lock lock(mutex);
            if (point == Point::kSlotArchiveAdopted) ++opened;
            else if (point == Point::kSlotReplayYield && opened >= 2U) ++yields_after_reopen;
            else if (point == Point::kSlotArchiveReady && ++published == 2U) {
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } turns;
    // Only explicit syncs advance the durable frontier.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u16) CHUNK 4 x 4");
    const auto table = harness.catalog->Find("t");
    writer->Ok("CREATE SLOT 's' ON t");
    std::vector<std::uint64_t> expected;
    for (unsigned value = 1U; value <= 160U; ++value) expected.push_back(Set(*writer, value));
    FeedSlotTestAccess::Sync(*table);
    for (unsigned value = 161U; value <= 170U; ++value) expected.push_back(Set(*writer, value));
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &turns);
    Cleanup clear([&] {
        turns.Release();
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
    });
    auto watch = harness.Connect();
    (void)Start(watch->Command("WATCH t SLOT 's'"));
    assert(Change(NextChange(*watch)) == expected.front());
    for (std::size_t i = 1U; i < 160U; ++i) assert(Change(watch->Read()) == expected[i]);
    FeedSlotTestAccess::Sync(*table);
    {
        std::unique_lock lock(turns.mutex);
        assert(turns.changed.wait_for(lock, 10s, [&] { return turns.published == 2U; }));
    }
    for (std::size_t i = 160U; i < expected.size(); ++i) assert(Change(watch->Read()) == expected[i]);
    {
        std::lock_guard lock(turns.mutex);
        assert(turns.opened == 2U && turns.yields_after_reopen == 0U);
    }
    turns.Release();
    watch->Line("ACK " + std::to_string(expected.back()));
    watch->Ok("UNWATCH");
    assert(table->ListFeedSlots().front().position.revision == expected.back());
}

void SharedArchiveIsolatesOlderDamage(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'later' ON t");
    const auto table = harness.catalog->Find("t");
    const auto damaged_revision = Set(*writer, 1U);
    std::filesystem::path archives;
    {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(0, 0);
        archives = lease->store().data_dir() / kFeedArchiveDirName;
    }
    const auto after = Set(*writer, 2U);
    const auto intact = Set(*writer, 3U);
    FeedSlotTestAccess::Sync(*table);
    std::filesystem::path damaged;
    for (const auto& file : std::filesystem::directory_iterator(archives)) {
        const auto name = ParseFeedArchiveWalName(file.path().filename().string(), 2U);
        if (name && name->last == damaged_revision) damaged = file.path();
    }
    assert(!damaged.empty());
    {
        std::fstream bytes(damaged, std::ios::in | std::ios::out | std::ios::binary);
        bytes.seekg(-1, std::ios::end);
        const auto last = bytes.get();
        assert(last != std::char_traits<char>::eof());
        bytes.seekp(-1, std::ios::end);
        bytes.put(static_cast<char>(last ^ 1));
        bytes.flush();
        assert(bytes.good());
    }
    auto older = SlotWatch::Create(table, "consumer", {.progress_interval = 1h});
    auto later = SlotWatch::Create(table, "later", {.after = FeedPosition{table->store_id(), after}, .progress_interval = 1h});
    AckDeadlineIoTestAccess::SharedArchiveFailure(harness.server(), older, later, intact);
}

void SharedArchiveBoundsJoinLead(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'near' ON t");
    writer->Ok("CREATE SLOT 'far' ON t");
    const auto table = harness.catalog->Find("t");
    std::vector<std::uint64_t> revisions;
    for (unsigned value = 1U; value <= 70U; ++value) revisions.push_back(Set(*writer, value));
    // Preserve a recent base so the distant cursor can skip the older WAL.
    {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(0, 0);
    }
    const auto expected = Set(*writer, 71U);
    FeedSlotTestAccess::Sync(*table);
    for (const auto& [adopt_first, descending] : {std::pair{false, false}, std::pair{true, false}, std::pair{false, true}}) {
        auto older = SlotWatch::Create(table, "consumer", {});
        auto near_watch = SlotWatch::Create(table, "near", {.after = FeedPosition{table->store_id(), revisions[63U]}});
        auto far_watch = SlotWatch::Create(table, "far", {.after = FeedPosition{table->store_id(), revisions.back()}});
        assert(near_watch->position().revision - older->position().revision == 64U);
        AckDeadlineIoTestAccess::SharedArchiveJoinLead(harness.server(), older, near_watch, far_watch, adopt_first, descending, expected);
    }
}

void SharedArchiveOffersBeforeEviction(bool tls, bool single_entry) {
    struct WaitForPeers : FeedDeliveryTestHook, FeedWalPrefixTestHook {
        using DeliveryPoint = FeedDeliveryTestHook::Point;
        using WalPoint = FeedWalPrefixTestHook::Point;
        std::mutex mutex;
        std::condition_variable changed;
        std::set<std::size_t> waiting;
        unsigned opened = 0U;
        bool released = false, evicted = false;
        std::size_t decoded = 0U, max_decoded_after_eviction = 0U;
        void Run(DeliveryPoint point, std::size_t token) override {
            std::unique_lock lock(mutex);
            if (point == DeliveryPoint::kSlotArchiveWaiting) {
                waiting.insert(token);
                changed.notify_all();
            } else if (point == DeliveryPoint::kBeforeSlotArchiveOpen) {
                if (++opened == 1U)
                    changed.wait(lock, [&] { return waiting.size() == 2U || released; });
            } else if (point == DeliveryPoint::kSlotSweep || point == DeliveryPoint::kSlotTargetedWork) {
                decoded = 0U;
            } else if (point == DeliveryPoint::kSlotArchiveEvicted) {
                evicted = true;
            }
        }
        void Run(WalPoint point, ChunkCoord) override {
            if (point == WalPoint::kArchiveSegmentStart || point == WalPoint::kArchiveFrameDecoded) {
                std::lock_guard lock(mutex);
                if (evicted) max_decoded_after_eviction = std::max(max_decoded_after_eviction, ++decoded);
            }
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } schedule;
    // Before and after labels are charged in both rows and their wire form.
    // Larger labels fit one revision at a time. Smaller ones fill the same
    // window while leaving room for a batch once we evict.
    const std::size_t label_bytes = single_entry ? 38000U : 4000U;
    const unsigned writes = single_entry ? 2U : 64U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, 64U * 1024U, {}, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(38000)) CHUNK 4 x 4");
    const auto initial = SetLabel(*writer, 1U, label_bytes, 'a');
    for (const auto* slot : {"a", "b"})
        writer->Ok("CREATE SLOT '" + std::string(slot) + "' ON t COLUMNS n NO BEFORE");
    std::vector<std::uint64_t> revisions;
    for (unsigned i = 0U; i < writes; ++i)
        revisions.push_back(SetLabel(*writer, i + 2U, label_bytes, i % 2U == 0U ? 'b' : 'c'));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    auto a = harness.Connect(), b = harness.Connect();
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    FeedWalPrefixTestAccess::SetHook(&schedule);
    Cleanup clear([&] {
        schedule.Release();
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr);
        FeedWalPrefixTestAccess::SetHook(nullptr);
    });
    assert(Start(a->Command("WATCH t SLOT 'a'")).second == initial);
    assert(Start(b->Command("WATCH t SLOT 'b'")).second == initial);
    for (auto* watch : {a.get(), b.get()}) {
        assert(Change(NextChange(*watch)) == revisions.front());
        for (std::size_t i = 1U; i < revisions.size(); ++i) assert(Change(watch->Read()) == revisions[i]);
        watch->Ok("UNWATCH");
    }
    std::lock_guard lock(schedule.mutex);
    assert(schedule.opened == 1U && schedule.evicted);
    if (!single_entry) assert(schedule.max_decoded_after_eviction > 1U);
}

void ArchiveProjectionRetainsSelectedRows(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer, " AREA 0 0 TO 0 0");
    const auto table = harness.catalog->Find("t");
    const auto watch = SlotWatch::Create(table, "consumer", {});
    auto entry = std::make_shared<FeedEntry>();
    entry->position = watch->position();
    entry->schema_version = table->geometry().layout().schema().version;
    entry->blocks.push_back({.chunk = {0, 0}, .x = 0, .y = 0, .before = {}, .after = {}});
    const auto small = SlotAckDeadlineTestAccess::ProjectArchive(*watch, entry);
    for (std::int64_t x = 1; x <= 1024; ++x)
        entry->blocks.push_back({.chunk = {x, 0}, .x = x * 4, .y = 0, .before = {}, .after = {}});
    const auto projected = SlotAckDeadlineTestAccess::ProjectArchive(*watch, entry);
    assert(projected && small && projected->blocks.size() == 1U);
    assert(projected->blocks.capacity() == small->blocks.capacity());
    assert(*projected->protocol_frame == *small->protocol_frame);
}

void LostAndDrop(bool tls) {
    Harness harness(tls, false, 1U, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    (void)Set(*writer, 7);
    { auto lease = table->Acquire(); lease->store().CheckpointForTests(0, 0); }
    FeedSlotTestAccess::Sync(*table); FeedSlotTestAccess::Retain(*table);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    assert(Boolean(Field(Slot(listed, "t", "consumer"), "lost")));
    auto watch = harness.Connect(); Error(watch->Command("WATCH t SLOT 'consumer'"), "SLOT_LOST");
    Error(writer->Command("CREATE SLOT 'consumer' ON t"), "INVALID_ARGUMENT"); // Lost names require DROP before reuse.
    writer->Ok("DROP SLOT 'consumer' ON t");
    writer->Ok("CREATE SLOT 'fresh' ON t");
    (void)Start(watch->Command("WATCH t SLOT 'fresh'"));
    writer->Ok("DROP TABLE t"); Error(watch->Read(), "NO_TABLE"); Closed(*watch);
    const auto all = writer->Command("SHOW SLOTS");
    for (const auto& slot : all.items) assert(Field(slot, "table").value != "t");
}

class TerminalAckSchedule : public FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforeSlotAck && !entered_) {
            entered_ = true; cv_.notify_all();
            cv_.wait(lock, [&] { return released_; });
        } else if (point == Point::kAfterSlotFinish) {
            finished_ = true; cv_.notify_all();
        }
    }
    void WaitForAck() { Wait(entered_, "incoming ACK before terminal publication"); }
    void WaitForFinish() { Wait(finished_, "queued slot terminal error"); }
    void Release() { std::lock_guard lock(mutex_); released_ = true; cv_.notify_all(); }
  private:
    void Wait(const bool& signal, const char* phase) {
        std::unique_lock lock(mutex_);
        if (!cv_.wait_for(lock, 10s, [&] { return signal; }))
            throw std::runtime_error(std::string("terminal ACK schedule timed out waiting for ") + phase);
    }
    std::mutex mutex_; std::condition_variable cv_;
    bool entered_ = false, released_ = false, finished_ = false;
};
void TerminalErrorBeforeAck(bool tls) {
    for (const bool drop_table : {false, true}) {
        TerminalAckSchedule schedule; // Outlives both delivery threads.
        Harness harness(tls);
        auto writer = harness.Connect(); Create(*writer);
        auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
        const auto revision = Set(*writer, 7);
        assert(Change(NextChange(*watch)) == revision);
        FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
        Cleanup cleanup([&] { schedule.Release(); FeedDeliveryTestAccess::SetHook(harness.server(), nullptr); });
        watch->Line("ACK " + std::to_string(revision));
        schedule.WaitForAck(); // ACK is parsed; I/O cannot pull the terminal frame yet.
        writer->Ok(drop_table ? "DROP TABLE t" : "DROP SLOT 'consumer' ON t");
        schedule.WaitForFinish(); // The worker has queued the actual terminal cause.
        schedule.Release();
        const std::string code = drop_table ? "NO_TABLE" : "SLOT_LOST";
        const auto terminal = watch->Read();
        ExpectType(terminal, '-');
        if (!terminal.value.starts_with("ERR " + code + " reason=slot_watch_failed " +
                (drop_table ? "" : "slot_reason=slot_dropped ")))
            throw std::runtime_error("terminal ACK expected " + code + ", got " + DescribeReply(terminal));
        Closed(*watch); // Exactly one terminal error, with no INVALID_ARGUMENT before it.
        if (!drop_table) assert(writer->Command("SHOW SLOTS ON t").items.empty());
    }
}

void ReplacementClaim(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'consumer'"));
    const auto old_revision = Set(*writer, 1); assert(Change(NextChange(*old)) == old_revision);
    writer->Ok("DROP SLOT 'consumer' ON t");
    Error(old->Read(), "SLOT_LOST"); Closed(*old);
    writer->Ok("CREATE SLOT 'consumer' ON t");
    const auto before = Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked"));
    assert(before >= old_revision);
    auto replacement = harness.Connect(); (void)Start(replacement->Command("WATCH t SLOT 'consumer'"));
    const auto next = Set(*writer, 2); assert(Change(NextChange(*replacement)) == next);
    // The old watch has a terminal SLOT_LOST and cannot claim the new name.
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == before);
    replacement->Line("ACK " + std::to_string(next)); Unwatch(*replacement);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == next);
}
Reply NextChunks(Client& client, std::optional<std::string_view> tag = std::nullopt) {
    for (;;) {
        const auto reply = client.Read();
        ExpectType(reply, '>');
        assert(!reply.items.empty());
        if (reply.items[0].value == "chunks") {
            assert(reply.items.size() == 9U);
            CheckTag(reply, tag);
            return reply;
        }
        assert(reply.items[0].value == "schema" || reply.items[0].value == "progress");
    }
}

void WriteTags(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto admin = harness.Connect();
    Create(*admin);
    Client writer(harness.port, tls);
    const std::string binary("\0\r\n\xff", 4U);
    const auto bulk = [](std::string_view value) {
        return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n";
    };
    const auto tagged = [&](std::string_view line, std::string_view tag) {
        writer.Line(line);
        writer.Send(bulk(tag));
        return writer.Read();
    };
    const auto hello = tagged("HELLO 3 WITH default_tag=$1", binary);
    const auto& selected = Field(Field(hello, "options"), "default_tag");
    assert(selected.type == '$' && selected.value == binary && Field(hello, "not_applied").items.empty());

    auto live = harness.Connect(), chunks = harness.Connect(), slot = harness.Connect();
    (void)Start(live->Command("WATCH t"));
    (void)Start(chunks->Command("WATCH t CHUNKS"));
    const auto table = harness.catalog->Find("t");
    std::vector<Reply> changes;
    std::vector<std::optional<std::string_view>> tags;
    const auto expect = [&](std::uint64_t revision, std::size_t blocks, std::optional<std::string_view> tag) {
        const auto change = NextChange(*live, tag);
        assert(Change(change, blocks, tag) == revision);
        assert(Number(NextChunks(*chunks, tag).items[2]) == revision);
        changes.push_back(change);
        tags.push_back(tag);
    };

    const auto first = Set(writer, 1U);
    expect(first, 1U, binary);
    // A tag does not turn an unchanged write into a new commit.
    assert(Number(tagged("SET BLOCK 0 0 IN t n=1 TAG $1", "unused")) == first);
    expect(Number(tagged("DELETE BLOCK 0 0 FROM t TAG $1", "")), 1U, std::string_view{});
    const std::string max_tag(kMaxWriteTagBytes, 'x');
    expect(Number(tagged("SET BLOCK 0 0 IN t n=2 IF n IS NULL TAG $1", max_tag)), 1U, max_tag);
    const auto form = writer.Command("GET CHUNK 0 0 FROM t");
    ExpectType(form, '$');
    writer.Line("SET CHUNK 2 0 IN t $1 IF ABSENT TAG $2");
    writer.Send(bulk(form.value) + bulk(binary));
    expect(Number(writer.Read()), 1U, binary);
    writer.Line("SET CHUNK 3 0 IN t BLOCKS (SET 12 0 n=$1), (SET 13 0 n=7) TAG $2");
    writer.Send(bulk(std::string_view("\x06\0\0\0\0\0\0\0", 8U)) + bulk(max_tag));
    expect(Number(writer.Read()), 2U, max_tag);
    writer.Line("SET BLOCK 0 0 IN t n=3 TAG $1");
    writer.Send("$-1\r\n");
    Error(writer.Read(), "INVALID_ARGUMENT");

    // BEGIN fixes the tag. A refusal neither stages a row nor ends the transaction.
    writer.Ok("BEGIN");
    Error(tagged("SET BLOCK 1 0 IN t n=8 TAG $1", "different"), "INVALID_ARGUMENT");
    assert(writer.Command("GET BLOCK 1 0 FROM t").type == '_');
    assert(tagged("SET BLOCK 0 0 IN t n=3 TAG $1", binary).type == '_');
    assert(writer.Command("SET BLOCK 4 0 IN t n=4").type == '_');
    expect(Number(writer.Command("COMMIT")), 2U, binary);

    // An explicit BEGIN tag takes precedence over the default, even empty.
    assert(tagged("BEGIN TAG $1", "").value == "OK");
    Error(tagged("DELETE BLOCK 0 0 FROM t TAG $1", binary), "INVALID_ARGUMENT");
    assert(tagged("DELETE BLOCK 0 0 FROM t TAG $1", "").type == '_');
    expect(Number(writer.Command("COMMIT")), 1U, std::string_view{});
    admin->Ok("BEGIN");
    admin->Line("SET BLOCK 0 0 IN t n=8 TAG $1");
    admin->Send(bulk(""));
    Error(admin->Read(), "INVALID_ARGUMENT");
    admin->Ok("ROLLBACK");
    expect(Set(*admin, 5U), 1U, std::nullopt);

    FeedSlotTestAccess::Sync(*table);
    (void)Start(slot->Command("WATCH t SLOT 'consumer'"));
    for (std::size_t i = 0; i < changes.size(); ++i) (void)ChangeFrom(*slot, slot->Read(), &changes[i], tags[i]);
    Unwatch(*slot);
    Unwatch(*chunks);
    Unwatch(*live);

    // The decoder rejects an oversized tag from its header, without waiting
    // for the body of the parameter.
    auto oversized = harness.Connect();
    oversized->Send("BEGIN TAG $1\r\n$257\r\n");
    const auto refused = oversized->Read();
    Error(refused, "PROTOCOL");
    assert(refused.value.find("reason=parameter_frame_limit") != std::string::npos);
    Closed(*oversized);
}

void ChunkForms(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'forms' ON t CHUNKS COLUMNS label,n AREA 0 0 TO 1 0");
    const auto old = Number(writer->Command("SET BLOCK 1 0 IN t n=11,label='untouched'"));
    const auto old_form = writer->Command("GET CHUNK 0 0 FROM t COLUMNS label,n").value;
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    auto slot = harness.Connect(); (void)Start(slot->Command("WATCH t SLOT 'forms'"));
    const auto replay_old = NextChunks(*slot);
    assert(Number(replay_old.items[2]) == old && replay_old.items[6].items[0].items[3].value == old_form);
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t CHUNKS COLUMNS label,n AREA 0 0 TO 1 0"));
    const auto first = Number(writer->Command("SET BLOCK 0 0 IN t n=7,label='one'"));
    const auto first_form = writer->Command("GET CHUNK 0 0 FROM t COLUMNS label,n").value;
    const auto second = Number(writer->Command("SET BLOCK 0 0 IN t n=8,label='two'"));
    const auto second_form = writer->Command("GET CHUNK 0 0 FROM t COLUMNS label,n").value;
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    for (auto* watch : {ordinary.get(), slot.get()}) {
        const auto a = NextChunks(*watch), b = NextChunks(*watch);
        assert(Number(a.items[2]) == first && Number(b.items[2]) == second);
        assert(a.items[6].items.size() == 1U && a.items[6].items[0].items.size() == 4U);
        assert(Number(a.items[6].items[0].items[2]) == first && a.items[6].items[0].items[3].value == first_form);
        assert(b.items[6].items[0].items[3].value == second_form); // Reading after second commit must not rewrite first form.
    }
    writer->Ok("BEGIN");
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n=9,label='left'"), '_');
    ExpectType(writer->Command("SET BLOCK 4 0 IN t n=10,label='right'"), '_');
    const auto group = Number(writer->Command("COMMIT"));
    const auto left = writer->Command("GET CHUNK 0 0 FROM t COLUMNS label,n").value;
    const auto right = writer->Command("GET CHUNK 1 0 FROM t COLUMNS label,n").value;
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    for (auto* watch : {ordinary.get(), slot.get()}) {
        const auto entry = NextChunks(*watch); assert(Number(entry.items[2]) == group && entry.items[6].items.size() == 2U);
        for (const auto& chunk : entry.items[6].items) {
            assert(Number(chunk.items[2]) == group);
            assert(chunk.items[3].value == (chunk.items[0].value == "0" ? left : right));
        }
    }
    slot->Line("ACK " + std::to_string(group)); Unwatch(*slot);
    (void)Number(writer->Command("DELETE BLOCK 0 0 FROM t"));
    const auto last = Number(writer->Command("DELETE BLOCK 1 0 FROM t"));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    const auto partial = NextChunks(*ordinary), removed = NextChunks(*ordinary);
    ExpectType(partial.items[6].items[0].items[3], '$', &partial);
    assert(Number(removed.items[2]) == last);
    ExpectType(removed.items[6].items[0].items[3], '_', &removed);
    Unwatch(*ordinary);
    assert(Start(slot->Command("WATCH t SLOT 'forms'")).second == group);
    assert(NextChunks(*slot) == partial && NextChunks(*slot) == removed); Unwatch(*slot);
}

struct SlotCloseObserver final : FeedDeliveryTestHook {
    std::mutex mutex;
    std::condition_variable changed;
    bool closed = false;
    std::size_t finished = 0U;
    void Run(Point point, std::size_t) override {
        if (point != Point::kAfterSlotSocketClose && point != Point::kAfterSlotFinish) return;
        {
            std::lock_guard lock(mutex);
            if (point == Point::kAfterSlotSocketClose) closed = true;
            else ++finished;
        }
        changed.notify_all();
    }
    void WaitClosed(std::size_t expected_finishes) {
        test::FeedPhaseWatchdog::Phase("disconnected slot socket close and claim release");
        std::unique_lock lock(mutex);
        if (!changed.wait_for(lock, 10s, [&] { return closed && finished >= expected_finishes; }))
            throw std::runtime_error("server did not close the slot socket and finish its watch");
    }
};

// A slot keeps several areas: CREATE SLOT records them in order without
// repeats, SHOW SLOTS lists them, WATCH SLOT accepts the same set in any order,
// and live delivery and the replay after a reconnect keep only their chunks.
void SeveralAreaSlot(bool tls) {
    SlotCloseObserver observer; // Outlives the harness and its callbacks.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'several' ON t AREA 2 2 TO 2 2, AREA 0 0 TO 0 0, AREA 0 0 TO 0 0");
    writer->Ok("CREATE SLOT IF NOT EXISTS 'several' ON t AREA 0 0 TO 0 0, AREA 2 2 TO 2 2");
    const auto fewer = writer->Command("CREATE SLOT IF NOT EXISTS 'several' ON t AREA 0 0 TO 0 0");
    Error(fewer, "INVALID_ARGUMENT"); assert(fewer.value.find("reason=slot_filters") != std::string::npos);
    const auto shown = writer->Command("SHOW SLOTS ON t");
    const auto& filters = Field(Slot(shown, "t", "several"), "filters");
    ExpectType(Field(filters, "area"), '_', &shown);
    const auto& areas = Field(filters, "areas").items;
    assert(areas.size() == 2U && areas[0].items.size() == 4U && Number(areas[0].items[0]) == 0U && Number(areas[1].items[3]) == 2U);
    auto watch = harness.Connect();
    const auto one = watch->Command("WATCH t SLOT 'several' AREA 0 0 TO 0 0");
    Error(one, "INVALID_ARGUMENT"); assert(one.value.find("reason=slot_filters") != std::string::npos);
    const auto initial = Start(watch->Command("WATCH t SLOT 'several' AREA 2 2 TO 2 2, AREA 0 0 TO 0 0, AREA 2 2 TO 2 2"));
    (void)Number(writer->Command("SET BLOCK 4 4 IN t n = 1")); // Chunk 1 1 is outside both areas.
    const auto low = Number(writer->Command("SET BLOCK 0 0 IN t n = 2"));
    const auto high = Number(writer->Command("SET BLOCK 8 8 IN t n = 3"));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    assert(Change(NextChange(*watch)) == low && Change(NextChange(*watch)) == high);
    {
        FeedDeliveryTestAccess::SetObserverHook(harness.server(), &observer);
        Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
        watch->Close(); // Disconnect with both revisions unacknowledged.
        observer.WaitClosed(1U);
    }
    auto replacement = harness.Connect();
    const auto resumed = Start(replacement->Command("WATCH t SLOT 'several'"));
    assert(resumed == initial);
    assert(Change(NextChange(*replacement)) == low && Change(NextChange(*replacement)) == high);
    Unwatch(*replacement);
}

void PersistentFilterDelivery(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'filtered' ON t COLUMNS (label,n) NO BEFORE AREA 0 0 TO 0 0");
    writer->Ok("CREATE SLOT IF NOT EXISTS 'filtered' ON t AREA 0 0 TO 0 0 COLUMNS label,n NO BEFORE");
    const auto mismatch = writer->Command("CREATE SLOT IF NOT EXISTS 'filtered' ON t COLUMNS n,label NO BEFORE AREA 0 0 TO 0 0");
    Error(mismatch, "INVALID_ARGUMENT"); assert(mismatch.value.find("reason=slot_filters") != std::string::npos);
    Error(writer->Command("CREATE SLOT 'bad' ON t COLUMNS n,n"), "INVALID_ARGUMENT");
    const auto before = writer->Command("SHOW SLOTS ON t"); assert(before.items.size() == 1U);
    const auto& filter = Field(Slot(before, "t", "filtered"), "filters");
    assert(Field(filter, "area").items.size() == 4U && Boolean(Field(filter, "no_before")));
    assert(Field(filter, "columns").items[0].value == "label" && Number(Field(filter, "column_ids").items[0]) == 2U);
    auto watch = harness.Connect();
    const auto wrong = watch->Command("WATCH t SLOT 'filtered' COLUMNS n,label");
    Error(wrong, "INVALID_ARGUMENT"); assert(wrong.value.find("reason=slot_filters") != std::string::npos);
    // Areas other than the slot's never match its filters; repeats of them do.
    const auto areas = watch->Command("WATCH t SLOT 'filtered' AREA 0 0 TO 0 0, AREA 1 1 TO 1 1");
    Error(areas, "INVALID_ARGUMENT"); assert(areas.value.find("reason=slot_filters") != std::string::npos);
    (void)Start(watch->Command("WATCH t SLOT 'filtered' AREA 0 0 TO 0 0, AREA 0 0 TO 0 0"));
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t COLUMNS label,n NO BEFORE AREA 0 0 TO 0 0"));
    (void)Set(*writer, 9, 8); // Outside the fixed area; delivery must skip it.
    const auto first = Number(writer->Command("SET BLOCK 0 0 IN t n=7,label='one'"));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    const auto ordinary_first = NextChange(*ordinary); assert(Change(ordinary_first) == first);
    ExpectType(ordinary_first.items[6].items[0].items[2], '_', &ordinary_first);
    assert(ordinary_first.items[6].items[0].items[3].items[0].value == "one");
    const auto schema = watch->Read();
    assert(schema.items[0].value == "schema");
    const auto& columns = Field(schema.items[1], "columns").items;
    assert(columns.size() == 2U && Field(columns[0], "name").value == "label" && Field(columns[1], "name").value == "n");
    const auto entry = NextChange(*watch); assert(Change(entry) == first);
    const auto& block = entry.items[6].items[0];
    ExpectType(block.items[2], '_', &entry);
    assert(block.items[3].items[0].value == "one" && Number(block.items[3].items[1]) == 7U);
    // A slot watch keeps the areas of its slot; the refusal leaves it open.
    const auto replace = watch->Command("WATCH AREA 1 1 TO 1 1");
    Error(replace, "INVALID_ARGUMENT"); assert(replace.value.find("reason=slot_filters") != std::string::npos);
    Unwatch(*watch); // No ACK: reopen must replay the same projected historical schema.
    writer->Ok("ALTER TABLE t RENAME COLUMN label TO renamed");
    const auto second = Number(writer->Command("SET BLOCK 0 0 IN t n=8,renamed='two'"));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    const auto ordinary_schema = ordinary->Read();
    assert(Field(Field(ordinary_schema.items[1], "columns").items[0], "name").value == "renamed");
    assert(Change(NextChange(*ordinary)) == second); Unwatch(*ordinary);
    const auto renamed = writer->Command("SHOW SLOTS ON t");
    assert(Field(Field(Slot(renamed, "t", "filtered"), "filters"), "columns").items[0].value == "renamed");
    (void)Start(watch->Command("WATCH t SLOT 'filtered' COLUMNS renamed,n NO BEFORE AREA 0 0 TO 0 0"));
    const auto replay_schema = watch->Read();
    assert(Field(Field(replay_schema.items[1], "columns").items[0], "name").value == "label");
    assert(NextChange(*watch) == entry);
    const auto new_schema = watch->Read();
    assert(new_schema.items[0].value == "schema" && Field(Field(new_schema.items[1], "columns").items[0], "name").value == "renamed");
    assert(Change(NextChange(*watch)) == second);
    watch->Line("ACK " + std::to_string(second)); Unwatch(*watch);
    auto live = harness.Connect();
    (void)Start(live->Command("WATCH t SLOT 'filtered'"));
    writer->Ok("ALTER TABLE t DROP COLUMN renamed");
    auto terminal = live->Read();
    while (terminal.type == '>') terminal = live->Read();
    assert(terminal.type == '-' && terminal.value.starts_with("ERR SLOT_LOST reason=slot_watch_failed slot_reason=schema_filter "));
    Closed(*live);
    const auto lost = writer->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(lost, "t", "filtered");
    assert(Boolean(Field(slot, "lost")) && Field(slot, "lost_reason").value == "schema_filter");
    ExpectType(Field(Field(slot, "filters"), "columns").items[0], '_', &lost);
    const auto error = watch->Command("WATCH t SLOT 'filtered'"); Error(error, "SLOT_LOST");
    assert(error.value.find("reason=schema_filter") != std::string::npos);
    assert(watch->Command("PING").value == "PONG");
    const auto applied = writer->Command("MIGRATE 'filtered_create' CREATE SLOT 'migration_slot' ON t COLUMNS n NO BEFORE AREA -1 -1 TO 1 1 CHANNEL 'orders', 'audit'");
    ExpectType(applied, '+');
    assert(applied.value == "applied");
    const auto migrated = writer->Command("SHOW SLOTS ON t");
    const auto& migrated_filters = Field(Slot(migrated, "t", "migration_slot"), "filters");
    assert(Field(migrated_filters, "columns").items[0].value == "n");
    assert(Field(migrated_filters, "channels").items.size() == 2U && Field(migrated_filters, "channels").items[0].value == "audit");
    const auto different_channels = writer->Command("MIGRATE 'filtered_conflict' CREATE SLOT IF NOT EXISTS 'migration_slot' ON t COLUMNS n NO BEFORE AREA -1 -1 TO 1 1 CHANNEL 'orders'");
    Error(different_channels, "INVALID_ARGUMENT");
    assert(different_channels.value.find("reason=slot_filters") != std::string::npos);
}

void ChannelSlotDelivery(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    Create(*writer, " CHANNEL 'orders', 'audit', 'orders' AREA 1 0 TO 1 0 COLUMNS n");
    writer->Ok("CREATE SLOT IF NOT EXISTS 'consumer' ON t AREA 1 0 TO 1 0 COLUMNS n CHANNEL 'audit', 'orders'");
    const auto mismatch = writer->Command("CREATE SLOT IF NOT EXISTS 'consumer' ON t AREA 1 0 TO 1 0 COLUMNS n");
    Error(mismatch, "INVALID_ARGUMENT"); assert(mismatch.value.find("reason=slot_filters") != std::string::npos);
    const auto shown = writer->Command("SHOW SLOTS ON t");
    const auto& channels = Field(Field(Slot(shown, "t", "consumer"), "filters"), "channels");
    ExpectType(channels, '*', &shown);
    assert(channels.items.size() == 2U);
    assert(channels.items[0].value == "audit" && channels.items[1].value == "orders");

    auto watch = harness.Connect();
    const auto wrong = watch->Command("WATCH t SLOT 'consumer' CHANNEL 'audit'");
    Error(wrong, "INVALID_ARGUMENT"); assert(wrong.value.find("reason=slot_filters") != std::string::npos);
    const auto start = Start(watch->Command("WATCH t SLOT 'consumer' CHANNEL 'audit', 'orders', 'audit'"));
    (void)Set(*writer, 1, 4);
    (void)Number(writer->Command("SET BLOCK 4 0 IN t n = 2 PUBLISH 'other' 'skip'"));
    (void)Number(writer->Command("SET BLOCK 0 0 IN t n = 3 PUBLISH 'audit' 'outside'"));
    writer->Ok("BEGIN");
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n = 4"), '_');
    ExpectType(writer->Command("SET BLOCK 4 0 IN t n = 5 PUBLISH 'orders' x'00ff'"), '_');
    const auto revision = Number(writer->Command("COMMIT"));
    auto table = harness.catalog->Find("t");
    FeedSlotTestAccess::Sync(*table);
    const auto live = NextMessageChange(*watch);
    assert(Number(live.items[2]) == revision && live.items[6].items.size() == 1U);
    const auto& block = live.items[6].items[0].items;
    assert(Number(block[0]) == 4U && block[3].items.size() == 1U && Number(block[3].items[0]) == 5U);
    const auto& message = live.items[10].items[0].items;
    assert(message[0].value == "orders" && message[1].value == std::string("\0\xff", 2U));
    Unwatch(*watch); // Reattach without ACK; CHANNEL is inherited.
    {
        auto lease = table->Acquire();
        lease->store().CheckpointForTests(0, 0);
        lease->store().CheckpointForTests(1, 0);
    }
    assert(Start(watch->Command("WATCH t SLOT 'consumer'")) == start);
    assert(NextMessageChange(*watch) == live);
    watch->Line("ACK " + std::to_string(revision)); Unwatch(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == revision);
}

void ChannelCatchUpBacklog(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " CHANNEL 'audit'");
    for (unsigned value = 1U; value <= 130U; ++value) (void)Set(*writer, value);
    const auto kept = Number(writer->Command("SET BLOCK 0 0 IN t n=131 PUBLISH 'audit' 'kept'"));
    const auto table = harness.catalog->Find("t");
    FeedSlotTestAccess::Sync(*table);
    auto state = SlotWatch::Create(table, "consumer", {.progress_interval = 1h});
    AckDeadlineIoTestAccess::ChannelCatchUpKeepsRunning(harness.server(), state, kept);
}

// Watches of a partitioned slot share it by chunk: each receives the changes
// of its partitions' chunks, and each partition keeps its own position.
void SlotPartitions(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'workers' ON t PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    // Blocks 0 and 28 are in chunks (0, 0) and (7, 0), of partitions 1 and 0.
    assert(FeedSlotPartitionOf({0, 0, 0}, 2U) == 1U && FeedSlotPartitionOf({7, 0, 0}, 2U) == 0U);
    auto zero = harness.Connect(); (void)Start(zero->Command("WATCH t SLOT 'workers' PARTITION 0"));
    auto one = harness.Connect(); (void)Start(one->Command("WATCH t SLOT 'workers' PARTITION 1"));
    auto other = harness.Connect();
    Error(other->Command("WATCH t SLOT 'workers' PARTITION 1, 0"), "SLOT_BUSY");
    Error(other->Command("WATCH t SLOT 'workers'"), "SLOT_BUSY");
    Error(other->Command("WATCH t SLOT 'workers' TAKEOVER"), "SLOT_BUSY"); // Held by two watches.
    Error(other->Command("WATCH t SLOT 'workers' PARTITION 2"), "INVALID_ARGUMENT");
    const auto attached = writer->Command("SHOW SLOTS ON t");
    for (const auto& partition : Field(Slot(attached, "t", "workers"), "partitions").items) assert(Boolean(Field(partition, "attached")));
    const auto first = Set(*writer, 7, 0);
    constexpr std::string_view tag = "partitioned";
    writer->Line("BEGIN TAG $1");
    writer->Send("$11\r\npartitioned\r\n");
    const auto begun = writer->Read();
    ExpectType(begun, '+');
    assert(begun.value == "OK");
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n = 8"), '_');
    ExpectType(writer->Command("SET BLOCK 28 0 IN t n = 9"), '_');
    const auto both = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*one)) == first);
    // One commit reaches each watch with the blocks of its partition.
    const auto left = NextChange(*one, tag);
    assert(Change(left, 1U, tag) == both && left.items[6].items[0].items[0].value == "0");
    const auto right = NextChange(*zero, tag);
    assert(Change(right, 1U, tag) == both && right.items[6].items[0].items[0].value == "28");
    assert(!zero->Ready(100ms));
    zero->Line("ACK " + std::to_string(both)); Unwatch(*zero);
    one->Line("ACK " + std::to_string(first)); Unwatch(*one);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(listed, "t", "workers");
    const auto& partitions = Field(slot, "partitions").items;
    assert(partitions.size() == 2U && Number(Field(partitions[1], "partition")) == 1U);
    assert(Number(Field(partitions[0], "acked")) == both && Number(Field(partitions[1], "acked")) == first);
    assert(Number(Field(slot, "acked")) == first && !Boolean(Field(slot, "attached")) && !Boolean(Field(partitions[0], "attached")));
    // ALTER TABLE ... SET reopens the table, so the positions come back from the records.
    writer->Ok("ALTER TABLE t SET feed_buffer_bytes = 16777216");
    // A watch of every partition starts at the lowest position and skips what each partition acknowledged.
    auto all = harness.Connect();
    assert(Start(all->Command("WATCH t SLOT 'workers'")).second == first);
    const auto replay = NextChange(*all, tag);
    assert(Change(replay, 1U, tag) == both && replay.items[6].items[0].items[0].value == "0");
    const auto later = Set(*writer, 10, 28); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*all)) == later);
    Error(other->Command("WATCH t SLOT 'workers' PARTITION 0"), "SLOT_BUSY");
    all->Line("ACK " + std::to_string(later)); Unwatch(*all);
    const auto acked = writer->Command("SHOW SLOTS ON t");
    for (const auto& partition : Field(Slot(acked, "t", "workers"), "partitions").items) assert(Number(Field(partition, "acked")) == later);
}

void PartitionedSeveralAreas(bool tls) {
    SlotCloseObserver observer;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    Create(*writer, " AREA 7 0 TO 7 0, AREA 0 0 TO 0 0 PARTITIONS 2");
    writer->Ok("CREATE SLOT IF NOT EXISTS 'consumer' ON t PARTITIONS 2 AREA 0 0 TO 0 0, AREA 7 0 TO 7 0");
    auto table = harness.catalog->Find("t");
    // Chunks 0 and 9 hash to partition 1, and chunk 7 hashes to 0. Area excludes 9.
    assert(FeedSlotPartitionOf({0, 0, 0}, 2U) == 1U && FeedSlotPartitionOf({9, 0, 0}, 2U) == 1U);
    assert(FeedSlotPartitionOf({7, 0, 0}, 2U) == 0U);
    auto zero = harness.Connect();
    const auto initial = Start(zero->Command("WATCH t SLOT 'consumer' PARTITION 0"));
    auto one = harness.Connect();
    assert(Start(one->Command("WATCH t SLOT 'consumer' AREA 7 0 TO 7 0, AREA 0 0 TO 0 0 PARTITION 1")) == initial);

    const auto listed = writer->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(listed, "t", "consumer");
    assert(slot.items.size() == 30U && Boolean(Field(slot, "attached")));
    ExpectType(Field(slot, "peer"), '_', &listed);
    ExpectType(Field(slot, "last_ack_ms"), '_', &listed);
    const auto& filters = Field(slot, "filters");
    const auto& areas = Field(filters, "areas").items;
    ExpectType(Field(filters, "area"), '_', &listed);
    assert(areas.size() == 2U);
    assert(areas[0].items.size() == 4U && Number(areas[0].items[0]) == 0U);
    assert(areas[1].items.size() == 4U && Number(areas[1].items[0]) == 7U);
    const auto& attached = Field(slot, "partitions").items;
    assert(attached.size() == 2U && Boolean(Field(attached[0], "attached")) && Boolean(Field(attached[1], "attached")));

    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &observer);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    const auto first = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*one)) == first);
    one->Line("ACK " + std::to_string(first));
    Unwatch(*one);
    assert(Start(one->Command("WATCH t SLOT 'consumer' PARTITION 1")).second == first);

    writer->Ok("BEGIN");
    for (const auto x : {0, 28, 36})
        ExpectType(writer->Command("SET BLOCK " + std::to_string(x) + " 0 IN t n = 2"), '_');
    const auto both = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    const auto right = NextChange(*zero);
    assert(Change(right) == both && Number(right.items[6].items[0].items[0]) == 28U);
    const auto left = NextChange(*one);
    assert(Change(left) == both && Number(left.items[6].items[0].items[0]) == 0U);
    zero->Line("ACK " + std::to_string(both));
    Unwatch(*zero);
    const auto saved = writer->Command("SHOW SLOTS ON t");
    const auto& saved_slot = Slot(saved, "t", "consumer");
    const auto& saved_partitions = Field(saved_slot, "partitions").items;
    assert(Number(Field(saved_slot, "acked")) == first);
    assert(Field(saved_slot, "peer").value == "[127.0.0.1]:" + std::to_string(one->LocalPort()));
    assert(Number(Field(saved_partitions[0], "partition")) == 0U && Number(Field(saved_partitions[0], "acked")) == both);
    assert(Number(Field(saved_partitions[1], "partition")) == 1U && Number(Field(saved_partitions[1], "acked")) == first);
    assert(!Boolean(Field(saved_partitions[0], "attached")) && Boolean(Field(saved_partitions[1], "attached")));

    one->Close();
    observer.WaitClosed(3U); // Two UNWATCHs and the disconnected watch.
    auto resumed = harness.Connect();
    // A watch of both partitions skips chunk 7 at its ACK floor and chunk 9
    // outside both areas. The unacknowledged change of chunk 0 replays.
    assert(Start(resumed->Command("WATCH t SLOT 'consumer'")).second == first);
    assert(NextChange(*resumed) == left);
    resumed->Line("ACK " + std::to_string(both));
    Unwatch(*resumed);
    const auto caught_up = writer->Command("SHOW SLOTS ON t");
    for (const auto& partition : Field(Slot(caught_up, "t", "consumer"), "partitions").items)
        assert(Number(Field(partition, "acked")) == both && !Boolean(Field(partition, "attached")));
}

void SlotMemberEngine(bool) {
    test::ScopedTempDir directory("chunkdb-slot-member-engine");
    auto config = feed_test::Config(directory.path());
    config.slot_sync_interval = 1h;
    const auto base_options = FeedOptions{.progress_interval = 1h, .ack_timeout_ms = 3600000U, .member = "alpha"};
    auto beta_options = base_options;
    beta_options.member = "beta";
    std::uint64_t first, second, third;
    const auto drain = [](SlotWatch& watch, Clock::time_point now) {
        std::vector<std::uint64_t> revisions;
        do {
            while (auto output = watch.Take(1024U * 1024U)) {
                watch.Consumed(output->bytes->size());
                if (output->revision) {
                    revisions.push_back(*output->revision);
                    SlotAckDeadlineTestAccess::Sent(watch, *output->revision, now);
                }
            }
        } while (watch.WorkStep());
        return revisions;
    };
    const auto retire = [](SlotWatch& watch, std::string_view frame) {
        assert(watch.WorkStep() && watch.Finished());
        const auto output = watch.Take(1024U);
        assert(output && output->bytes->find(frame) != std::string::npos);
        watch.Consumed(output->bytes->size());
    };
    {
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
        auto observed = table->SubscribeFeed();
        auto alpha = SlotWatch::Create(table, "workers", base_options);
        assert(alpha->Activate());
        const auto initial_generation = alpha->member_generation();
        const auto write = [&](std::uint32_t value) {
            { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, feed_test::Bits(value)); }
            // Wait for publication on the same live ring before driving the
            // slot worker manually. Sync alone only waits for durability.
            const auto entry = feed_test::Next(*observed);
            assert(entry->kind == FeedEntry::Kind::kChange);
            FeedSlotTestAccess::Sync(*table);
            assert(table->ListFeedSlots().front().durable_watermark >= entry->position.revision);
            return entry->position.revision;
        };
        assert(FeedSlotPartitionOf({0, 0, 0}, 2U) == 1U);
        first = write(1U); second = write(2U);
        assert(first < second);
        assert(drain(*alpha, Clock::now()) == (std::vector<std::uint64_t>{first, second}));
        assert(alpha->Ack(first, initial_generation) == SlotWatch::AckResult::kAccepted);

        std::promise<void> planned;
        std::once_flag signal;
        auto joining = beta_options;
        joining.notify = [&] { std::call_once(signal, [&] { planned.set_value(); }); };
        auto pending = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "workers", joining); });
        assert(planned.get_future().wait_for(10s) == std::future_status::ready);
        assert(alpha->Rebalancing() && alpha->Ack(second, initial_generation) == SlotWatch::AckResult::kTerminal);
        const auto handing_off = table->ListFeedSlots().front();
        assert(handing_off.partition_holders[0] && handing_off.partition_holders[0] == handing_off.partition_holders[1]);
        retire(*alpha, "rebalance");
        auto beta = pending.get();
        assert(beta->position().revision == first && beta->member_partitions() == std::vector<std::uint16_t>{1U});
        assert(beta->Activate());
        alpha = SlotWatch::Create(table, "workers", base_options);
        assert(alpha->Activate() && alpha->member_partitions() == std::vector<std::uint16_t>{0U});
        assert(alpha->Ack(first, initial_generation) == SlotWatch::AckResult::kStaleGeneration);
        const auto split = table->ListFeedSlots().front();
        assert(split.partition_holders[0] && split.partition_holders[1] && split.partition_holders[0] != split.partition_holders[1]);

        third = write(3U);
        assert(third > second);
        const auto sent_at = Clock::now();
        assert(drain(*beta, sent_at) == (std::vector<std::uint64_t>{second, third}));
        const auto beta_generation = beta->member_generation();
        assert(beta->Ack(second, beta_generation) == SlotWatch::AckResult::kAccepted);
        assert(!SlotAckDeadlineTestAccess::Expire(*beta, sent_at + 1h - 1ms));
        assert(SlotAckDeadlineTestAccess::Expire(*beta, sent_at + 1h));
        assert(beta->Ack(third, beta_generation) == SlotWatch::AckResult::kTerminal);
        retire(*beta, "reason=ack_timeout");
        retire(*alpha, "rebalance");
        alpha = SlotWatch::Create(table, "workers", base_options);
        assert(alpha->Activate() && alpha->member_partitions() == (std::vector<std::uint16_t>{0U, 1U}));
        assert(drain(*alpha, Clock::now()) == std::vector<std::uint64_t>{third});
        alpha->Unwatch();
        retire(*alpha, "+OK");
        // A clean final departure frees the slot for manual ownership immediately.
        (void)SlotWatch::Create(table, "workers", {});
    }
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        const auto saved = table->ListFeedSlots().front();
        assert(!saved.attached && saved.partitions[0].written == first && saved.partitions[1].written == second);
        auto alpha = SlotWatch::Create(table, "workers", base_options);
        assert(alpha->position().revision == first && alpha->Activate());
        assert(drain(*alpha, Clock::now()) == std::vector<std::uint64_t>{third});

        // Simulate a connection loss using the same monotonic test clock.
        const auto group = SlotAckDeadlineTestAccess::Group(*alpha);
        const auto closed_at = Clock::now();
        SlotAckDeadlineTestAccess::Disconnect(*alpha, closed_at);
        assert(alpha->WorkStep() && alpha->Finished());
        bool busy = false;
        try { (void)SlotWatch::Create(table, "workers", beta_options); }
        catch (const FeedSlotBusyError& error) { busy = error.reason() == "group_full"; }
        assert(busy);
        assert(group->Refresh(closed_at + 1h - 1ms));
        assert(!group->Refresh(closed_at + 1h));
        auto beta = SlotWatch::Create(table, "workers", beta_options);
        assert(beta->position().revision == first && beta->Activate());
        assert(drain(*beta, Clock::now()) == std::vector<std::uint64_t>{third});
    }
}

constexpr auto kAlphaMemberWatch = "WATCH t SLOT 'consumer' MEMBER 'alpha' ACK TIMEOUT 3600000";
constexpr auto kBetaMemberWatch = "WATCH t SLOT 'consumer' MEMBER 'beta' ACK TIMEOUT 3600000";

std::string MemberAssignmentReply(const Reply& reply, const std::vector<std::uint64_t>& expected) {
    (void)Start(reply);
    std::vector<std::uint64_t> partitions;
    for (const auto& item : Field(reply, "partitions").items) partitions.push_back(Number(item));
    assert(partitions == expected);
    const auto& generation = Field(reply, "generation");
    assert(generation.type == '$' && !generation.value.empty());
    return generation.value;
}

std::string MemberAck(std::uint64_t revision, const std::string& generation) {
    return "ACK " + std::to_string(revision) + " GENERATION '" + generation + "'";
}

void MemberRebalance(Client& client, std::uint64_t revision) {
    const auto push = client.Read();
    assert(push.type == '>' && push.items.size() == 3U && push.items[0].value == "rebalance");
    assert(push.items[1].value.size() == 32U && Number(push.items[2]) == revision);
    assert(client.Command("PING").value == "PONG");
}

class MemberTransportSchedule final : public FeedDeliveryTestHook {
  public:
    explicit MemberTransportSchedule(Point point) : point_(point) {}
    void Run(Point point, std::size_t) override {
        std::unique_lock lock(mutex_);
        if (point == point_ && !paused) {
            paused = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        } else if (point == Point::kAfterSlotFinish) {
            finished = true;
        } else if (point == Point::kAfterSlotSocketClose) {
            closed = true;
        }
        changed_.notify_all();
    }
    void Wait(const bool& flag) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 10s, [&] { return flag; }));
    }
    void Release() { std::lock_guard lock(mutex_); released_ = true; changed_.notify_all(); }
    bool paused = false, finished = false, closed = false;

  private:
    const Point point_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool released_ = false;
};

void SlotMemberDropDuringRebalance(bool tls) {
    MemberTransportSchedule schedule(FeedDeliveryTestHook::Point::kBeforeIoScan);
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(), alpha = harness.Connect(), beta = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    const auto initial = Start(alpha->Command(kAlphaMemberWatch)).second;
    const auto sent = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    assert(Change(NextChange(*alpha)) == sent);

    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    schedule.Wait(schedule.paused);
    beta->Line(kBetaMemberWatch);
    schedule.Wait(schedule.finished); // The push is queued, but feed I/O cannot take it yet.
    writer->Ok("DROP SLOT 'consumer' ON t");
    schedule.Release();
    Error(beta->Read(), "SLOT_LOST");
    MemberRebalance(*alpha, initial); // PING must work after the rebalance even though the claim was dropped.
    writer->Ok("CREATE SLOT 'consumer' ON t PARTITIONS 2");
    (void)MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U, 1U});
    Unwatch(*alpha);
}

void SlotMemberCatalogMark(bool tls) {
    struct Marks final : CommandEngineTestHook {
        std::atomic<unsigned> count{0U};
        void Run(Point point, std::string_view) override {
            if (point == Point::kAfterCatalogMark) ++count;
        }
    } marks;
    Harness harness(tls, true, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(), alpha = harness.Connect(), beta = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    (void)harness.catalog->Find("t")->CreateFeedSlot("unowned", false, {}, std::nullopt, false, 2U);
    harness.engine().SetHookForTests(&marks);
    Cleanup clear([&] { harness.engine().SetHookForTests(nullptr); });

    const auto initial = Start(alpha->Command(kAlphaMemberWatch)).second;
    beta->Line(kBetaMemberWatch);
    MemberRebalance(*alpha, initial);
    (void)MemberAssignmentReply(beta->Read(), {1U});
    (void)MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U});
    assert(marks.count == 0U); // Joining and rejoining owned slots only change the in-memory group.

    (void)MemberAssignmentReply(writer->Command("WATCH t SLOT 'unowned' MEMBER 'first' ACK TIMEOUT 3600000"), {0U, 1U});
    assert(marks.count == 1U);
    Unwatch(*writer);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    assert(Field(Slot(listed, "t", "unowned"), "owner").value == "admin");
}

void SlotMemberKilledAfterReply(bool tls) {
    MemberTransportSchedule schedule(FeedDeliveryTestHook::Point::kAfterMemberWatchReply);
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    Client alpha(harness.port, tls);
    const auto id = Number(Field(alpha.Command("HELLO 3"), "connection_id"));
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    alpha.Line(kAlphaMemberWatch);
    schedule.Wait(schedule.paused);
    (void)MemberAssignmentReply(alpha.Read(), {0U, 1U});
    const auto state = FeedDeliveryTestAccess::Member(harness.server(), "alpha");
    assert(state);
    const auto group = SlotAckDeadlineTestAccess::Group(*state);
    // Invoke the same KILL callback from this thread, independent of which
    // transport thread completed the reply and is now paused.
    assert(FeedDeliveryTestAccess::Kill(harness.server(), id));
    schedule.Release();
    Closed(alpha);
    schedule.Wait(schedule.closed);
    schedule.Wait(schedule.finished);
    Error(writer->Command(kBetaMemberWatch), "SLOT_BUSY reason=group_full");
    const auto closed_at = SlotAckDeadlineTestAccess::DisconnectedAt(*state);
    assert(group->Refresh(closed_at + 1h - 1ms) && group->ReadyClaims().empty());
    assert(!group->Refresh(closed_at + 1h));
    (void)MemberAssignmentReply(writer->Command(kBetaMemberWatch), {0U, 1U});
    Unwatch(*writer);
}

void SlotMembersWire(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(), alpha = harness.Connect(), beta = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    const auto old_generation = MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U, 1U});
    const auto first = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*alpha)) == first);
    alpha->Line(MemberAck(first, old_generation));
    Error(alpha->Command("ACK " + std::to_string(first)), "INVALID_ARGUMENT reason=slot_generation");

    beta->Line(kBetaMemberWatch);
    MemberRebalance(*alpha, first);
    const auto beta_start = beta->Read();
    assert(Start(beta_start).second == first);
    const auto beta_generation = MemberAssignmentReply(beta_start, {1U});
    const auto alpha_generation = MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U});
    assert(old_generation != alpha_generation);
    Error(alpha->Command(MemberAck(first, old_generation)), "INVALID_ARGUMENT reason=slot_generation");
    Error(writer->Command("WATCH t SLOT 'consumer' PARTITION 0"), "SLOT_BUSY reason=group_active");
    Error(writer->Command("WATCH t SLOT 'consumer' MEMBER 'third' ACK TIMEOUT 3600000"), "SLOT_BUSY reason=group_full");

    const auto second = Set(*writer, 2U);
    const auto third = Set(*writer, 3U, 28);
    const auto fourth = Set(*writer, 4U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*alpha)) == third);
    assert(Change(NextChange(*beta)) == second && Change(NextChange(*beta)) == fourth);
    alpha->Line(MemberAck(third, alpha_generation));
    Error(alpha->Command("ACK " + std::to_string(third)), "INVALID_ARGUMENT reason=slot_generation");
    beta->Line(MemberAck(second, beta_generation));
    Unwatch(*beta);
    MemberRebalance(*alpha, third);

    const auto replacement = alpha->Command(kAlphaMemberWatch);
    assert(Start(replacement).second == second);
    const auto final_generation = MemberAssignmentReply(replacement, {0U, 1U});
    assert(Change(NextChange(*alpha)) == fourth); // Only the unacknowledged suffix moved.
    const auto fifth = Set(*writer, 5U);
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*alpha)) == fifth);
    alpha->Line(MemberAck(fifth, final_generation));
    Unwatch(*alpha);
}

void SlotMemberJoinDecision(bool) {
    for (const bool before : {true, false}) {
        test::ScopedTempDir directory("chunkdb-slot-member-decision");
        TableCatalog catalog(feed_test::Config(directory.path()));
        auto table = feed_test::CreateDefault(catalog);
        (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
        auto alpha = SlotWatch::Create(table, "workers", {.ack_timeout_ms = 3600000U, .member = "alpha"});
        assert(alpha->Activate());
        StatementControl statement(Clock::now(), 0U);
        assert(statement.Start());
        std::promise<void> reached, resume;
        auto waiting = reached.get_future();
        auto resume_gate = resume.get_future();
        auto pending = std::async(std::launch::async, [&] {
            ScopedStatementControl control(&statement);
            bool entered = false;
            ScopedDecisionHook hook([&] {
                if (before) { reached.set_value(); resume_gate.wait(); }
            }, entered);
            std::once_flag signal;
            const FeedOptions options{.ack_timeout_ms = 3600000U, .notify = [&] {
                if (!before) std::call_once(signal, [&] { reached.set_value(); });
            }, .member = "beta"};
            // The watch's notify must not outlive these thread-local barriers.
            auto beta = SlotWatch::Create(table, "workers", options);
            return beta->member_partitions();
        });
        assert(waiting.wait_for(10s) == std::future_status::ready);
        assert(statement.RequestStop(StatementStopReason::kCancelled) == before);
        if (before) {
            assert(!alpha->Rebalancing());
            resume.set_value();
            try { (void)pending.get(); assert(false); }
            catch (const StatementStoppedError& error) {
                assert(error.reason() == StatementStopReason::kCancelled);
                assert(StatementStoppedReply(error.reason()).find("applied=false") != std::string::npos);
            }
            assert(!alpha->Rebalancing() && !statement.decision_entered());
            assert(alpha->Ack(alpha->position().revision, alpha->member_generation()) == SlotWatch::AckResult::kAccepted);
        } else {
            assert(statement.decision_entered() && alpha->Rebalancing());
            assert(alpha->Ack(alpha->position().revision, alpha->member_generation()) == SlotWatch::AckResult::kTerminal);
            assert(alpha->WorkStep() && alpha->Finished());
            assert(pending.get() == std::vector<std::uint16_t>{1U});
        }
    }
}

void SlotMemberAllocationFailure(bool tls) {
    struct AllocationFailure : FeedSlotTestHook {
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kBeforeMemberGroupCreate) throw std::bad_alloc();
        }
    } failure;
    Harness harness(tls);
    auto writer = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    const auto table = harness.catalog->Find("t");
    FeedSlotTestAccess::SetHook(*table, &failure);
    try { (void)SlotWatch::Create(table, "consumer", {.ack_timeout_ms = 3600000U, .member = "alpha"}); assert(false); }
    catch (const std::bad_alloc&) {}
    FeedSlotTestAccess::SetHook(*table, nullptr);
    writer->Ok("DROP SLOT 'consumer' ON t");
    writer->Ok("CREATE SLOT 'consumer' ON t PARTITIONS 2");
    (void)MemberAssignmentReply(writer->Command(kAlphaMemberWatch), {0U, 1U});
    Unwatch(*writer);
}

void SlotMemberUnwatchAllocationFailure(bool tls) {
    struct AllocationFailure : FeedDeliveryTestHook {
        void Run(Point point, std::size_t) override {
            if (point == Point::kBeforeSlotTerminalAllocation) throw std::bad_alloc();
        }
    } failure;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " PARTITIONS 2");
    const auto table = harness.catalog->Find("t");
    const FeedOptions options{.ack_timeout_ms = 3600000U, .member = "alpha"};
    auto member = SlotWatch::Create(table, "consumer", options);
    assert(member->Activate());
    auto witness = table->SubscribeFeed();
    const auto revision = Set(*writer, 1U);
    const auto entry = feed_test::Next(*witness);
    assert(entry->position.revision == revision);
    FeedSlotTestAccess::Sync(*table);
    assert(SlotAckDeadlineTestAccess::Publish(*member, entry));
    while (auto output = member->Take(4096U)) {
        if (output->revision) member->Sent(*output->revision);
        member->Consumed(output->bytes->size());
    }
    assert(member->Ack(revision, member->member_generation()) == SlotWatch::AckResult::kAccepted);
    member->Unwatch();
    SlotAckDeadlineTestAccess::Hook(*member, &failure);
    try { (void)member->WorkStep(); assert(false); }
    catch (const std::bad_alloc&) {}
    assert(!member->Finished() && SlotAckDeadlineTestAccess::Charged(*member) == 0U);
    // The catch-up worker's exception cleanup cancels and steps the watch
    // again. That path must still be able to flush through a valid claim.
    member->Cancel();
    assert(member->WorkStep() && member->Finished() && !member->Take(4096U));
    assert(table->ListFeedSlots().front().position.revision == revision);
    auto successor = SlotWatch::Create(table, "consumer", options);
    assert(successor->position().revision == revision);
}

void SlotMemberRetirement(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    writer->Ok("CREATE SLOT 'expired' ON t PARTITIONS 2");
    writer->Ok("CREATE SLOT 'stalled' ON t PARTITIONS 2");
    writer->Ok("CREATE SLOT 'handoff' ON t PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    auto observed = table->SubscribeFeed();
    const FeedOptions options{.ack_timeout_ms = 1000U, .member = "alpha"};
    auto alpha = SlotWatch::Create(table, "consumer", options);
    auto expired = SlotWatch::Create(table, "expired", options);
    auto stalled = SlotWatch::Create(table, "stalled", options);
    auto handoff = SlotWatch::Create(table, "handoff", options);
    for (const auto& watch : {alpha, expired, stalled, handoff}) assert(watch->Activate());
    const auto revision = Set(*writer, 1U);
    const auto entry = feed_test::Next(*observed);
    assert(entry->position.revision == revision);
    FeedSlotTestAccess::Sync(*table);

    // A join must wait for the entire clean leave, including its queued
    // mutation and OK, even though the worker has finished.
    SlotAckDeadlineTestAccess::UseTransport(*alpha);
    assert(SlotAckDeadlineTestAccess::Publish(*alpha, entry));
    alpha->Unwatch();
    assert(alpha->WorkStep() && alpha->Finished());
    const auto group = SlotAckDeadlineTestAccess::Group(*alpha);
    std::promise<void> reserved;
    std::once_flag signal;
    const FeedOptions joining{.ack_timeout_ms = 1000U,
        .notify = [&] { std::call_once(signal, [&] { reserved.set_value(); }); }, .member = "beta"};
    auto next = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "consumer", joining); });
    Cleanup release([&] { alpha->SocketClosed(); });
    assert(reserved.get_future().wait_for(10s) == std::future_status::ready);
    assert(!alpha->Rebalancing());
    const auto before = group->ReadyClaims();
    assert(before.size() == 1U && before.front()->member == "alpha" && before.front()->partitions.size() == 2U);
    assert(!alpha->Take(4096U, true)); // The handoff path cannot take a mutation as a terminal frame.
    AckDeadlineIoTestAccess::DrainMemberLeave(harness.server(), alpha, revision);
    const auto beta = next.get();
    const auto after = group->ReadyClaims();
    assert(after.size() == 1U && after.front()->member == "beta" && after.front()->partitions.size() == 2U);
    assert(before.front()->member == "alpha" && before.front()->partitions.size() == 2U);
    assert(beta->member_partitions().size() == 2U);

    // The I/O thread observes the disconnect after an ACK deadline that the
    // worker has not checked yet. It must not start a second timeout.
    const auto sent_at = Clock::now();
    assert(SlotAckDeadlineTestAccess::Publish(*expired, entry));
    while (const auto frame = expired->Take(4096U)) expired->Consumed(frame->bytes->size());
    SlotAckDeadlineTestAccess::Sent(*expired, revision, sent_at);
    const auto expired_group = SlotAckDeadlineTestAccess::Group(*expired);
    SlotAckDeadlineTestAccess::Disconnect(*expired, sent_at + 1005ms);
    assert(expired->WorkStep() && expired->AckTimedOut());
    assert(!expired_group->Refresh(sent_at + 1005ms));
    assert(SlotWatch::Create(table, "expired", options)->member_partitions().size() == 2U);

    assert(SlotAckDeadlineTestAccess::Publish(*stalled, entry));
    SlotAckDeadlineTestAccess::UseTransport(*stalled);
    const auto stalled_group = SlotAckDeadlineTestAccess::Group(*stalled);
    AckDeadlineIoTestAccess::StalledMember(harness.server(), stalled, 5s);
    const auto closed_at = SlotAckDeadlineTestAccess::DisconnectedAt(*stalled);
    assert(stalled_group->Refresh(closed_at + 999ms) && stalled_group->ReadyClaims().empty());
    assert(!stalled_group->Refresh(closed_at + 1000ms));

    assert(SlotAckDeadlineTestAccess::Publish(*handoff, entry));
    SlotAckDeadlineTestAccess::UseTransport(*handoff);
    std::promise<void> fenced;
    std::once_flag fence_signal;
    auto handoff_join = joining;
    handoff_join.notify = [&] { std::call_once(fence_signal, [&] { fenced.set_value(); }); };
    std::future<std::shared_ptr<SlotWatch>> successor;
    Cleanup close_handoff([&] { handoff->SocketClosed(); });
    AckDeadlineIoTestAccess::RebalancingMember(harness.server(), handoff, [&] {
        successor = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "handoff", handoff_join); });
        assert(fenced.get_future().wait_for(10s) == std::future_status::ready);
    });
    assert(successor.get()->member_partitions() == std::vector<std::uint16_t>{1U});
}

void SlotMemberRestart(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(), alpha = harness.Connect(), beta = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    writer->Ok("CREATE SLOT 'other' ON t PARTITIONS 2");
    const auto initial = Start(alpha->Command(kAlphaMemberWatch)).second;
    beta->Line(kBetaMemberWatch);
    MemberRebalance(*alpha, initial);
    const auto previous = MemberAssignmentReply(beta->Read(), {1U});
    assert(previous.ends_with("-2"));
    const auto zero = Set(*writer, 1U, 28);
    const auto one = Set(*writer, 2U);
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    assert(Change(NextChange(*beta)) == one);
    alpha->Close(); beta->Close(); writer->Close();
    harness.Restart(true);
    writer = harness.Connect();
    const auto other = MemberAssignmentReply(writer->Command("WATCH t SLOT 'other' MEMBER 'unrelated' ACK TIMEOUT 3600000"),
        {0U, 1U});
    assert(other.ends_with("-1"));
    Unwatch(*writer);
    beta = harness.Connect();
    const auto current = MemberAssignmentReply(beta->Command(kBetaMemberWatch), {0U, 1U});
    assert(current != previous && current.ends_with("-2"));
    assert(Change(NextChange(*beta)) == zero && Change(NextChange(*beta)) == one);
    Error(beta->Command(MemberAck(one, previous)), "INVALID_ARGUMENT reason=slot_generation");
    Unwatch(*beta);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    for (const auto& partition : Field(Slot(listed, "t", "consumer"), "partitions").items)
        assert(Number(Field(partition, "acked")) == initial);
}

void SlotMemberListing(bool) {
    struct ListingSchedule : FeedSlotTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool sampled = false, granted = false, released = false;
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kAfterMemberClaim && point != Point::kAfterMemberHolder) return;
            std::unique_lock lock(mutex);
            if (point == Point::kAfterMemberClaim) {
                granted = true;
                changed.notify_all();
            } else if (!sampled) {
                sampled = true;
                changed.notify_all();
                changed.wait(lock, [&] { return released; });
            }
        }
        void Wait(const bool& point) {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, 10s, [&] { return point; }));
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } schedule;
    test::ScopedTempDir directory("chunkdb-slot-member-listing");
    TableCatalog catalog(feed_test::Config(directory.path()));
    auto table = feed_test::CreateDefault(catalog);
    (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
    auto alpha = SlotWatch::Create(table, "workers", {.ack_timeout_ms = 3600000U, .member = "alpha"}, false, {}, {}, "alpha");
    assert(alpha->Activate());
    SlotAckDeadlineTestAccess::UseTransport(*alpha);
    FeedSlotTestAccess::SetHook(*table, &schedule);
    std::promise<void> planned;
    std::once_flag signal;
    const FeedOptions options{.ack_timeout_ms = 3600000U, .notify = [&] {
        std::call_once(signal, [&] { planned.set_value(); });
    }, .member = "beta"};
    auto joining = std::async(std::launch::async, [&] {
        return SlotWatch::Create(table, "workers", options, false, {}, {}, "beta");
    });
    assert(planned.get_future().wait_for(10s) == std::future_status::ready);
    assert(alpha->WorkStep() && alpha->Finished());

    auto listing = std::async(std::launch::async, [&] { return table->ListFeedSlots().front(); });
    Cleanup release([&] { schedule.Release(); alpha->SocketClosed(); });
    schedule.Wait(schedule.sampled);
    alpha->SocketClosed();
    schedule.Wait(schedule.granted); // Beta acquires partition 1 during the listing.
    schedule.Release();
    const auto previous = listing.get();
    const auto beta = joining.get();
    const auto current = table->ListFeedSlots().front();
    assert(previous.peer == "alpha" && previous.partition_holders[0] &&
        previous.partition_holders[0] == previous.partition_holders[1]);
    assert(beta->member_partitions() == std::vector<std::uint16_t>{1U});
    assert(current.peer == "beta" && !current.partition_holders[0] && current.partition_holders[1]);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void SlotMemberClearedHook(bool) {
    struct ClaimCounter final : FeedSlotTestHook {
        std::atomic<unsigned> calls{0U};
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kAfterMemberClaim) ++calls;
        }
    } old_hook, new_hook;
    test::ScopedTempDir directory("chunkdb-slot-member-clear-hook");
    TableCatalog catalog(feed_test::Config(directory.path()));
    auto table = feed_test::CreateDefault(catalog);
    (void)table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
    auto alpha = SlotWatch::Create(table, "workers", {.ack_timeout_ms = 3600000U, .member = "alpha"});
    assert(alpha->Activate());
    FeedSlotTestAccess::SetHook(*table, &old_hook);
    std::promise<void> planned;
    std::once_flag signal;
    const FeedOptions options{.ack_timeout_ms = 3600000U, .notify = [&] {
        std::call_once(signal, [&] { planned.set_value(); });
    }, .member = "beta"};
    auto joining = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "workers", options); });
    assert(planned.get_future().wait_for(10s) == std::future_status::ready);
    assert(alpha->Rebalancing());
    FeedSlotTestAccess::SetHook(*table, nullptr);
    // Keep the old hook alive to detect a stale callback without a use-after-free.
    FeedSlotTestAccess::SetHook(*table, &new_hook);
    assert(alpha->WorkStep() && alpha->Finished());
    auto beta = joining.get();
    assert(beta->member_partitions() == std::vector<std::uint16_t>{1U});
    assert(old_hook.calls == 0U && new_hook.calls == 1U);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void SlotMemberDisconnect(bool tls) {
    struct DisconnectSchedule : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool queued = false, accepted = false, cancelled = false, closed = false, released = false;
        void Run(Point point, std::size_t) override {
            std::unique_lock lock(mutex);
            if (point == Point::kAfterAdmission && !queued) {
                queued = true; changed.notify_all();
                changed.wait(lock, [&] { return released; });
            } else if (point == Point::kAfterSlotAck) accepted = true;
            else if (point == Point::kAfterSlotCancel) cancelled = true;
            else if (point == Point::kAfterSlotSocketClose) closed = true;
            changed.notify_all();
        }
        void Wait(const bool& point) {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, 10s, [&] { return point; }));
        }
        void Release() { std::lock_guard lock(mutex); released = true; changed.notify_all(); }
    } schedule;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(), alpha = harness.Connect(), beta = harness.Connect();
    Create(*writer, " PARTITIONS 2");
    const auto table = harness.catalog->Find("t");
    const auto initial = Start(alpha->Command(kAlphaMemberWatch)).second;
    beta->Line(kBetaMemberWatch);
    MemberRebalance(*alpha, initial);
    const auto beta_generation = MemberAssignmentReply(beta->Read(), {1U});
    (void)MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U});
    const auto alpha_state = FeedDeliveryTestAccess::Member(harness.server(), "alpha");
    const auto beta_state = FeedDeliveryTestAccess::Member(harness.server(), "beta");
    assert(alpha_state && beta_state);
    const auto group = SlotAckDeadlineTestAccess::Group(*beta_state);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });

    const auto accepted = Set(*writer, 1U);
    FeedSlotTestAccess::Sync(*table);
    schedule.Wait(schedule.queued);
    // The catch-up thread is paused after enqueueing and before its next ACK
    // flush. Wake I/O independently so the peer can receive and ACK the frame.
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    assert(Change(NextChange(*beta)) == accepted);
    beta->Line(MemberAck(accepted, beta_generation));
    schedule.Wait(schedule.accepted);
    assert(table->ListFeedSlots().front().partitions[1].written == initial);
    const auto replay = Set(*writer, 2U);
    FeedSlotTestAccess::Sync(*table);
    beta->Close();
    schedule.Wait(schedule.cancelled);
    schedule.Release();
    schedule.Wait(schedule.closed);
    const auto saved = table->ListFeedSlots().front();
    assert(saved.partitions[0].written == initial && saved.partitions[1].written == accepted);
    assert(saved.partition_holders[0] && !saved.partition_holders[1]);
    const auto closed_at = SlotAckDeadlineTestAccess::DisconnectedAt(*beta_state);
    assert(group->Refresh(closed_at + 1h - 1ms) && !alpha_state->Rebalancing());
    assert(group->Refresh(closed_at + 1h) && alpha_state->Rebalancing());
    FeedDeliveryTestAccess::SetHook(harness.server(), &schedule);
    MemberRebalance(*alpha, initial);
    (void)MemberAssignmentReply(alpha->Command(kAlphaMemberWatch), {0U, 1U});
    assert(Change(NextChange(*alpha)) == replay);
    Unwatch(*alpha);
}

void SlotMemberHandoffFailure(bool) {
    enum class Failure { kBeforeReplace, kAfterReplace, kRetention };
    for (const auto failure_point : {Failure::kBeforeReplace, Failure::kAfterReplace, Failure::kRetention}) {
        struct RetentionFailure final : FeedSlotTestHook {
            void Run(Point point, std::uint64_t) override {
                if (point == Point::kAfterRetention)
                    throw std::filesystem::filesystem_error("injected archive unlink failure",
                        std::make_error_code(std::errc::permission_denied));
            }
        } retention_failure;
        test::ScopedTempDir directory("chunkdb-slot-member-handoff-failure");
        auto config = feed_test::Config(directory.path());
        config.slot_sync_interval = 1h;
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        const auto initial = table->CreateFeedSlot("workers", false, {}, std::nullopt, false, 2U);
        auto alpha = SlotWatch::Create(table, "workers", {.ack_timeout_ms = 3600000U, .member = "alpha"});
        const auto group = SlotAckDeadlineTestAccess::Group(*alpha);
        assert(alpha->Activate());
        { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, feed_test::Bits(1U)); }
        FeedSlotTestAccess::Sync(*table);
        const auto revision = table->ListFeedSlots().front().durable_watermark;
        alpha->Sent(revision);
        assert(revision > initial.position.revision && alpha->Ack(revision, alpha->member_generation()) == SlotWatch::AckResult::kAccepted);
        assert(table->ListFeedSlots().front().position == initial.position);
        std::promise<void> planned;
        std::once_flag signal;
        const FeedOptions joining{.ack_timeout_ms = 3600000U, .notify = [&] {
            std::call_once(signal, [&] { planned.set_value(); });
        }, .member = "beta"};
        auto waiting = std::async(std::launch::async, [&] { return SlotWatch::Create(table, "workers", joining); });
        assert(planned.get_future().wait_for(10s) == std::future_status::ready);
        assert(alpha->Rebalancing() && group->ReadyClaims().size() == 1U);
        if (failure_point == Failure::kRetention) {
            FeedSlotTestAccess::SetHook(*table, &retention_failure);
            assert(alpha->WorkStep() && alpha->Finished());
            FeedSlotTestAccess::SetHook(*table, nullptr);
            const auto output = alpha->Take(4096U);
            assert(output && output->terminal && output->bytes->starts_with("-ERR INTERNAL"));
            assert(output->bytes->find("injected archive unlink failure") != std::string::npos);
            alpha->Consumed(output->bytes->size());
            auto beta = waiting.get();
            assert(beta->position().revision == revision && beta->member_partitions() == (std::vector<std::uint16_t>{0U, 1U}));
            assert(group->ReadyClaims().size() == 1U);
        } else {
            const bool replaced = failure_point == Failure::kAfterReplace;
            txn_test::ScopedEnv failure(replaced ? "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE"
                : "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
            assert(alpha->WorkStep() && alpha->Finished());
            try { (void)waiting.get(); assert(false); }
            catch (const WriteOutcomeUnknownError& error) { assert(replaced && error.stage() == "slot_records"); }
            catch (const std::runtime_error& error) {
                assert(!replaced && std::string_view(error.what()).find("injected") != std::string_view::npos);
            }
            assert(group->ReadyClaims().empty());
        }
        const auto records = ReadFeedSlotRecords(directory.path() / "tables" / "default", initial.position.epoch);
        assert(records && records->slots.size() == 1U);
        for (const auto& partition : records->slots.front().partitions)
            assert(partition.written == (failure_point == Failure::kBeforeReplace ? initial.position.revision : revision));
    }
}

// TAKEOVER of a partition's holder publishes the holder's accepted ACK first;
// the watch of the other partition goes on.
void PartitionTakeover(bool tls) {
    TakeoverSchedule schedule;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'workers' ON t PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    assert(FeedSlotPartitionOf({7, 0, 0}, 2U) == 0U); // Block 28.
    auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'workers' PARTITION 0"));
    auto other = harness.Connect(); (void)Start(other->Command("WATCH t SLOT 'workers' PARTITION 1"));
    const auto first = Set(*writer, 1, 28); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*old)) == first);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    old->Line("ACK " + std::to_string(first)); schedule.Wait(schedule.accepted, "accepted partition ACK");
    const auto second = Set(*writer, 2, 28); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*old)) == second);
    auto replacement = harness.Connect(); replacement->Line("WATCH t SLOT 'workers' PARTITION 0 TAKEOVER");
    schedule.Wait(schedule.fenced, "partition holder fence");
    schedule.Release();
    const auto start = Start(replacement->Read());
    schedule.Wait(schedule.closed, "partition holder close");
    assert(start.second == first && Change(NextChange(*replacement)) == second);
    for (;;) { const auto reply = old->Read(); if (reply.type == '-') { Error(reply, "KILLED"); break; } }
    Closed(*old);
    const auto listed = writer->Command("SHOW SLOTS ON t");
    const auto& partitions = Field(Slot(listed, "t", "workers"), "partitions").items;
    assert(Number(Field(partitions[0], "acked")) == first && Number(Field(partitions[1], "acked")) < first);
    assert(Boolean(Field(partitions[0], "attached")) && Boolean(Field(partitions[1], "attached")));
    assert(!other->Ready(100ms));
    replacement->Line("ACK " + std::to_string(second)); Unwatch(*replacement); Unwatch(*other);
    assert(Number(Field(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "workers"), "partitions").items[0], "acked")) == second);
}

void TakeoverReservesFreePartition(bool tls) {
    TakeoverSchedule schedule;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " PARTITIONS 2");
    const auto table = harness.catalog->Find("t");
    auto old = harness.Connect(); (void)Start(old->Command("WATCH t SLOT 'consumer' PARTITION 0"));
    auto competitor = harness.Connect(); (void)Start(competitor->Command("WATCH t SLOT 'consumer' PARTITION 1"));
    auto replacement = harness.Connect();
    constexpr auto takeover = "WATCH t SLOT 'consumer' PARTITION 0, 1 TAKEOVER";

    Error(replacement->Command(takeover), "SLOT_BUSY"); // The competitor arrived before reservation.
    const auto first = Set(*writer, 1U, 28); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*old)) == first); // A refused takeover never fenced the old watch.
    Unwatch(*competitor);

    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { schedule.Release(); FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    replacement->Line(takeover);
    schedule.Wait(schedule.fenced, "takeover reserved the free partition");
    const auto busy = competitor->Command("WATCH t SLOT 'consumer' PARTITION 1");
    Error(busy, "SLOT_BUSY");
    assert(busy.value.find("reason=takeover_pending") != std::string::npos);
    const auto waiting = writer->Command("SHOW SLOTS ON t");
    const auto& partitions = Field(Slot(waiting, "t", "consumer"), "partitions").items;
    assert(Boolean(Field(partitions[0], "attached")) && !Boolean(Field(partitions[1], "attached")));
    schedule.Release();
    (void)Start(replacement->Read()); // The reservation survives eviction and the replacement attaches.
    schedule.Wait(schedule.closed, "old partition holder closed");
    Error(old->Read(), "KILLED"); Closed(*old);
    assert(Change(NextChange(*replacement)) == first);
    const auto second = Set(*writer, 2U, 0); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*replacement)) == second);
    Unwatch(*replacement);
}

void PartitionHolderDetails(bool tls) {
    TakeoverSchedule schedule;
    Harness harness(tls, true, kDefaultSlotMaxBytes, 1h);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    Client reader_view(harness.port, tls); reader_view.Login("reader", "pw");
    const auto initial = Start(reader.Command("WATCH t SLOT 'consumer' PARTITION 0"));
    auto other = harness.Connect();
    (void)Start(other->Command("WATCH t SLOT 'consumer' PARTITION 1"));
    const auto reader_peer = "[127.0.0.1]:" + std::to_string(reader.LocalPort());
    const auto other_peer = "[127.0.0.1]:" + std::to_string(other->LocalPort());

    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &schedule);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    const auto first = Set(*admin, 3U, 28); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(reader)) == first);
    reader.Line("ACK " + std::to_string(first));
    schedule.Wait(schedule.accepted, "accepted ACK of partition 0");
    const auto listed = admin->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(listed, "t", "consumer");
    ExpectType(Field(slot, "peer"), '_', &listed);
    const auto& partitions = Field(slot, "partitions").items;
    assert(partitions.size() == 2U && partitions[0].items.size() == 10U && partitions[1].items.size() == 10U);
    assert(Field(partitions[0], "peer").value == reader_peer && Field(partitions[1], "peer").value == other_peer);
    assert(Number(Field(partitions[0], "last_ack_ms")) == Number(Field(slot, "last_ack_ms")));
    ExpectType(Field(partitions[1], "last_ack_ms"), '_', &listed);
    assert(Number(Field(partitions[1], "acked")) == initial.second);
    const auto viewed = reader_view.Command("SHOW SLOTS ON t");
    const auto& visible = Field(Slot(viewed, "t", "consumer"), "partitions").items;
    assert(Field(visible[0], "peer").value == reader_peer);
    ExpectType(Field(visible[1], "peer"), '_', &viewed);
    Unwatch(reader);
    const auto detached = admin->Command("SHOW SLOTS ON t");
    const auto& saved = Field(Slot(detached, "t", "consumer"), "partitions").items[0];
    assert(Number(Field(saved, "acked")) == first && !Boolean(Field(saved, "attached")));
    ExpectType(Field(saved, "peer"), '_', &detached);
    ExpectType(Field(saved, "last_ack_ms"), '_', &detached);
    Unwatch(*other);
}

// Partitions apply after the slot's AREA, NO BEFORE and CHUNKS filters, live and from history.
void PartitionFilters(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    (void)Set(*writer, 5, 0); // So that the later change of block 0 has a before row to leave out.
    writer->Ok("CREATE SLOT 'blocks' ON t PARTITIONS 2 AREA 0 0 TO 7 0 NO BEFORE");
    writer->Ok("CREATE SLOT 'forms' ON t PARTITIONS 2 CHUNKS");
    auto table = harness.catalog->Find("t");
    // Chunks (0, 0) and (9, 0) are in partition 1 and chunk (7, 0) in partition 0; the AREA leaves out (9, 0).
    assert(FeedSlotPartitionOf({0, 0, 0}, 2U) == 1U && FeedSlotPartitionOf({9, 0, 0}, 2U) == 1U);
    assert(FeedSlotPartitionOf({7, 0, 0}, 2U) == 0U);
    auto blocks = harness.Connect(); (void)Start(blocks->Command("WATCH t SLOT 'blocks' PARTITION 1"));
    auto forms = harness.Connect(); (void)Start(forms->Command("WATCH t SLOT 'forms' PARTITION 0"));
    writer->Ok("BEGIN");
    for (const auto x : {0, 28, 36})
        ExpectType(writer->Command("SET BLOCK " + std::to_string(x) + " 0 IN t n = 1"), '_');
    const auto group = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    const auto change = NextChange(*blocks);
    assert(Change(change) == group && change.items[6].items[0].items[0].value == "0");
    ExpectType(change.items[6].items[0].items[2], '_', &change);
    const auto chunks = NextChunks(*forms);
    assert(Number(chunks.items[2]) == group && chunks.items[6].items.size() == 1U && chunks.items[6].items[0].items[0].value == "7");
    assert(!blocks->Ready(100ms) && !forms->Ready(100ms));
    // Without an ACK, the next watch reads the same parts from history.
    Unwatch(*blocks); Unwatch(*forms);
    (void)Start(blocks->Command("WATCH t SLOT 'blocks' PARTITION 1"));
    assert(NextChange(*blocks) == change);
    (void)Start(forms->Command("WATCH t SLOT 'forms' PARTITION 0"));
    assert(NextChunks(*forms) == chunks);
    Unwatch(*blocks); Unwatch(*forms);
}

// A three-dimensional table routes chunks by all three coordinates.
void PartitionDimensional(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 2 x 2 x 2");
    writer->Ok("CREATE SLOT 'space' ON t PARTITIONS 2");
    auto table = harness.catalog->Find("t");
    // Blocks (0, 0, 0) and (0, 0, 2) are in chunks (0, 0, 0) and (0, 0, 1), which only z tells apart.
    assert(FeedSlotPartitionOf({0, 0, 0}, 2U) == 1U && FeedSlotPartitionOf({0, 0, 1}, 2U) == 0U);
    const auto next = [](Client& client) {
        auto reply = client.Read();
        while (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = client.Read();
        ExpectType(reply, '>');
        assert(reply.items.size() == 10U && reply.items[0].value == "change");
        return reply;
    };
    auto zero = harness.Connect(); (void)Start(zero->Command("WATCH t SLOT 'space' PARTITION 0"));
    auto one = harness.Connect(); (void)Start(one->Command("WATCH t SLOT 'space' PARTITION 1"));
    const auto low = Number(writer->Command("SET BLOCK 0 0 0 IN t n = 1"));
    const auto high = Number(writer->Command("SET BLOCK 0 0 2 IN t n = 2"));
    FeedSlotTestAccess::Sync(*table);
    // Windows headers define near and far as macros, so the names say z.
    const auto at_z0 = next(*one);
    assert(Number(at_z0.items[2]) == low && at_z0.items[6].items.size() == 1U && at_z0.items[6].items[0].items[2].value == "0");
    const auto at_z2 = next(*zero);
    assert(Number(at_z2.items[2]) == high && at_z2.items[6].items.size() == 1U && at_z2.items[6].items[0].items[2].value == "2");
    assert(!zero->Ready(100ms) && !one->Ready(100ms));
    Unwatch(*zero); Unwatch(*one);
}

void PartitionMessages(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 4 x 4");
    (void)Set(*writer, 1U); // The next SET at block 0 can publish without changing data.
    writer->Ok("CREATE SLOT 'workers' ON t PARTITIONS 2 CHANNEL 'audit'");
    writer->Ok("CREATE SLOT 'areas' ON t AREA 0 0 TO 0 0, AREA 7 0 TO 7 0 PARTITIONS 2 CHANNEL 'audit'");
    const auto table = harness.catalog->Find("t");
    auto zero = harness.Connect(); const auto initial = Start(zero->Command("WATCH t SLOT 'workers' PARTITION 0"));
    auto one = harness.Connect(); (void)Start(one->Command("WATCH t SLOT 'workers' PARTITION 1"));
    auto area = harness.Connect(); (void)Start(area->Command("WATCH t SLOT 'areas' PARTITION 1"));
    (void)Number(writer->Command("SET BLOCK 1 0 IN t n=3 PUBLISH 'other' 'skip'"));
    const auto message_only = Number(writer->Command("SET BLOCK 0 0 IN t n=1 PUBLISH 'audit' 'same'"));
    writer->Ok("BEGIN");
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n=2 PUBLISH 'audit' 'both'"), '_');
    ExpectType(writer->Command("SET BLOCK 28 0 IN t n=2"), '_');
    const auto mixed = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    // Chunk (0,0) hashes to partition 1 and (7,0) to partition 0.
    const auto next = [](Client& client, std::uint64_t revision, std::size_t blocks, std::string_view payload) {
        auto reply = client.Read();
        if (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = client.Read();
        ExpectType(reply, '>');
        assert(reply.items.size() == 11U && reply.items[0].value == "change");
        assert(Number(reply.items[2]) == revision && reply.items[6].items.size() == blocks);
        const auto& messages = reply.items[10].items;
        assert(messages.size() == 1U && messages[0].items.size() == 2U);
        assert(messages[0].items[0].value == "audit" && messages[0].items[1].value == payload);
        return reply;
    };
    const auto same = next(*one, message_only, 0U, "same");
    const auto left = next(*one, mixed, 1U, "both");
    const auto right = next(*zero, mixed, 1U, "both");
    assert(Number(left.items[6].items[0].items[0]) == 0U && Number(right.items[6].items[0].items[0]) == 28U);
    assert(next(*area, mixed, 1U, "both") == left);
    // Resume each watch without an ACK. Replay must make the same choices.
    Unwatch(*one); Unwatch(*zero); Unwatch(*area);
    (void)Start(one->Command("WATCH t SLOT 'workers' PARTITION 1"));
    (void)Start(zero->Command("WATCH t SLOT 'workers' PARTITION 0"));
    (void)Start(area->Command("WATCH t SLOT 'areas' PARTITION 1"));
    assert(next(*one, message_only, 0U, "same") == same && next(*one, mixed, 1U, "both") == left);
    assert(next(*zero, mixed, 1U, "both") == right && next(*area, mixed, 1U, "both") == left);
    one->Line("ACK " + std::to_string(mixed));
    Unwatch(*one); Unwatch(*zero); Unwatch(*area);
    const auto shown = writer->Command("SHOW SLOTS ON t");
    const auto& partitions = Field(Slot(shown, "t", "workers"), "partitions").items;
    assert(Number(Field(partitions[0], "acked")) == initial.second);
    assert(Number(Field(partitions[1], "acked")) == mixed);
}

void HistoricalSchemas(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    const auto first = Set(*writer, 7); const auto first_entry = ordinary->Read();
    { auto lease = table->Acquire(); lease->store().CheckpointForTests(0, 0); }
    writer->Ok("ALTER TABLE t ADD COLUMN extra u16 DEFAULT 9");
    const auto alteration = ordinary->Read();
    assert(alteration.items[0].value == "schema" && Number(Field(alteration.items[1], "schema_version")) == 2U);
    const auto second = Set(*writer, 8); const auto second_entry = ordinary->Read();
    { auto lease = table->Acquire(); lease->store().CheckpointForTests(0, 0); }
    FeedSlotTestAccess::Sync(*table);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto old_schema = watch->Read();
    assert(old_schema.items[0].value == "schema" && Number(Field(old_schema.items[1], "schema_version")) == 1U);
    assert(Field(old_schema.items[1], "columns").items.size() == 2U);
    assert(Field(Field(old_schema.items[1], "columns").items[0], "name").value == "n");
    assert(watch->Read() == first_entry && Change(first_entry) == first);
    const auto new_schema = watch->Read();
    assert(new_schema.items[0].value == "schema" && Number(Field(new_schema.items[1], "schema_version")) == 2U);
    assert(Field(new_schema.items[1], "columns").items == Field(alteration.items[1], "columns").items);
    const auto replay = watch->Read(); assert(replay == second_entry && Change(replay) == second);
    assert(replay.items[6].items[0].items[2].items.size() == 3U);
    assert(replay.items[6].items[0].items[2].items[2].value == "9");
    Unwatch(*watch); Unwatch(*ordinary);
}

// Catch-up schemas of a three-dimensional table carry its dimensions and the
// chunk columns of each historical schema version, for changes and chunk forms.
void HistoricalSchemasDimensional(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (value u8 DEFAULT 0) CHUNK 2 x 2 x 2 LARGE 2 x 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)");
    writer->Ok("CREATE SLOT 'consumer' ON t");
    writer->Ok("CREATE SLOT 'forms' ON t CHUNKS");
    auto table = harness.catalog->Find("t");
    auto ordinary = harness.Connect(); (void)Start(ordinary->Command("WATCH t"));
    const auto first = Number(writer->Command("SET CHUNK 0 0 0 IN t META owner=7"));
    const auto first_entry = ordinary->Read();
    assert(first_entry.items[0].value == "change" && Number(first_entry.items[2]) == first);
    writer->Ok("ALTER TABLE t ADD CHUNK COLUMN tag u8 DEFAULT 3");
    const auto alteration = ordinary->Read();
    assert(alteration.items[0].value == "schema" && Number(Field(alteration.items[1], "schema_version")) == 2U);
    assert(Number(Field(alteration.items[1], "dims")) == 3U && Field(alteration.items[1], "chunk_columns").items.size() == 2U);
    const auto second = Number(writer->Command("SET BLOCK 0 0 1 IN t value=9"));
    const auto second_entry = ordinary->Read(); assert(Change(second_entry) == second);
    FeedSlotTestAccess::Sync(*table);
    const auto old_schema = [](const Reply& schema) {
        assert(schema.items[0].value == "schema" && Number(Field(schema.items[1], "schema_version")) == 1U);
        assert(Number(Field(schema.items[1], "dims")) == 3U);
        const auto& chunk_columns = Field(schema.items[1], "chunk_columns").items;
        assert(chunk_columns.size() == 1U && Field(chunk_columns[0], "name").value == "owner");
        assert(Field(schema.items[1], "columns").items.size() == 1U);
    };
    const auto new_schema = [&](const Reply& schema) {
        assert(schema.items[0].value == "schema" && Number(Field(schema.items[1], "schema_version")) == 2U);
        assert(Number(Field(schema.items[1], "dims")) == 3U);
        assert(Field(schema.items[1], "chunk_columns").items == Field(alteration.items[1], "chunk_columns").items);
        assert(Field(schema.items[1], "columns").items == Field(alteration.items[1], "columns").items);
    };
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    old_schema(watch->Read());
    assert(watch->Read() == first_entry);
    new_schema(watch->Read());
    assert(watch->Read() == second_entry);
    Unwatch(*watch);
    auto forms = harness.Connect(); (void)Start(forms->Command("WATCH t SLOT 'forms'"));
    old_schema(forms->Read());
    const auto first_forms = forms->Read(); assert(first_forms.items[0].value == "chunks" && Number(first_forms.items[2]) == first);
    new_schema(forms->Read());
    const auto second_forms = forms->Read(); assert(second_forms.items[0].value == "chunks" && Number(second_forms.items[2]) == second);
    Unwatch(*forms); Unwatch(*ordinary);
}

void ArchiveWhileLeaseHeld(bool tls) {
    // The sender barrier guarantees a real ring reset while the slot worker
    // still has a live subscription. A witness proves the reset happened.
    feed_test::Pause pause(FeedTestHook::Point::kBeforeMerge);
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, 4096);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto watch = harness.Connect(); const auto start = Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    const auto first_entry = NextChange(*watch);
    assert(Change(first_entry) == first); // Subscribe/setup must be complete before the held lease.
    const auto label = first_entry.items[6].items[0].items[3].items[1];
    ExpectType(label, '$', &first_entry);
    assert(label.value.empty());
    auto witness = table->SubscribeFeed();
    auto held_lease = table->Acquire(); assert(held_lease);
    FeedTestAccess::SetHook(*table, &pause);
    Cleanup cleanup([&] { pause.Release(); FeedTestAccess::SetHook(*table, nullptr); });
    (void)pause.Wait();
    std::vector<std::uint64_t> revisions;
    for (unsigned value = 2; value <= 101; ++value) revisions.push_back(Set(*writer, value));
    FeedSlotTestAccess::Sync(*table);
    pause.Release();
    const auto reset = witness->Next(10s);
    assert(reset && reset->kind == FeedEntry::Kind::kResync && reset->position.revision == revisions.back());
    for (std::size_t i = 0; i < revisions.size(); ++i) {
        const auto change = NextChange(*watch);
        assert(Change(change) == revisions[i] && change.items[1].value == start.first);
        const auto& block = change.items[6].items[0];
        assert(block.items[0].value == "0" && block.items[1].value == "0");
        assert(block.items[2].items.size() == 2U && block.items[3].items.size() == 2U);
        assert(block.items[2].items[0].value == std::to_string(i + 1U));
        assert(block.items[3].items[0].value == std::to_string(i + 2U));
        assert(block.items[2].items[1] == label && block.items[3].items[1] == label);
    }
    assert(!watch->Ready(100ms));
    held_lease.reset(); // Reader progress above must not have needed an exclusive table lease.
    FeedTestAccess::SetHook(*table, nullptr); witness.reset(); Unwatch(*watch);
}

void ArchiveLogsAfterOpening(bool tls) {
    feed_test::Pause pause(FeedTestHook::Point::kBeforeMerge);
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, 4096);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto watch = SlotWatch::Create(table, "consumer", {});
    watch->Activate();
    auto witness = table->SubscribeFeed();

    FeedTestAccess::SetHook(*table, &pause);
    Cleanup clear_pause([&] { pause.Release(); FeedTestAccess::SetHook(*table, nullptr); });
    (void)pause.Wait();
    std::uint64_t live = 0U;
    for (unsigned value = 1; value <= 100; ++value) live = Set(*writer, value);
    pause.Release();
    const auto reset = witness->Next(10s);
    assert(reset && reset->kind == FeedEntry::Kind::kResync && reset->position.revision == live);

    struct SlowOpen : FeedDeliveryTestHook {
        void Run(Point, std::size_t) override {}
        Clock::duration ArchiveOpenElapsed(Clock::duration) const noexcept override { return 1s; }
    } slow_open;
    SlotAckDeadlineTestAccess::Hook(*watch, &slow_open);
    std::vector<std::string> lines;
    const auto caller = std::this_thread::get_id();
    SetLogSinkForTests([&](const std::string& line) {
        if (std::this_thread::get_id() != caller) return;
        if (line.find("slot archive reader was slow to open") != std::string::npos ||
            line.find("slot watch reads the archive") != std::string::npos) lines.push_back(line);
    });
    Cleanup clear_log([] { ResetLogSinkForTests(); });
    const auto cursor = watch->position().revision;
    assert(table->ListFeedSlots().front().durable_watermark == cursor);
    assert(watch->WorkStep()); // Observes the reset but cannot open the archive.
    (void)watch->WorkStep();
    assert(lines.empty());

    FeedSlotTestAccess::Sync(*table);
    assert(watch->WorkStep());
    assert(lines.size() == 2U);
    assert(lines[0].find(" INFO server ") != std::string::npos);
    assert(lines[0].ends_with(" slot=consumer cursor=" + std::to_string(cursor) + " live=" + std::to_string(live) +
        " durable=" + std::to_string(live)));
    assert(lines[1].find(" WARN server ") != std::string::npos);
    assert(lines[1].ends_with("slot archive reader was slow to open slot=consumer ms=1000"));
    SlotAckDeadlineTestAccess::Hook(*watch, nullptr);
}

void AfterWaitsForDurable(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    const auto baseline = writer->Command("SHOW SLOTS ON t");
    const auto& slot = Slot(baseline, "t", "consumer");
    const auto written = Number(Field(slot, "acked"));
    const auto epoch = Field(slot, "epoch").value;
    const auto processed = Set(*writer, 1); assert(processed > written);
    auto watch = harness.Connect();
    assert(Start(watch->Command("WATCH t SLOT 'consumer' AFTER " + epoch + " " + std::to_string(processed))) ==
        std::make_pair(epoch, processed)); // Completed consumer position may exceed the durable frontier.
    assert(!watch->Ready(100ms));
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == written);
    const auto next = Set(*writer, 2);
    assert(!watch->Ready(100ms));
    FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*watch)) == next); // Only changes strictly after AFTER.
    assert(!watch->Ready(100ms)); Unwatch(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == written);
    const auto pending = Set(*writer, 3);
    assert(Start(watch->Command("WATCH t SLOT 'consumer' AFTER " + epoch + " " + std::to_string(pending))) ==
        std::make_pair(epoch, pending));
    watch->Line("ACK " + std::to_string(pending)); Unwatch(*watch);
    // An explicit ACK of the accepted start must sync its pending WAL prefix
    // rather than waiting for the configured one-hour storage sync interval.
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == pending);
}

void TinyBudgetTerminates(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, 1U);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    (void)Set(*writer, 7); FeedSlotTestAccess::Sync(*table);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    Error(watch->Read(), "OUT_OF_RANGE"); Closed(*watch);
    const auto pong = writer->Command("PING");
    ExpectType(pong, '+');
    assert(pong.value == "PONG");
    const auto listed = writer->Command("SHOW SLOTS ON t");
    assert(!Boolean(Field(Slot(listed, "t", "consumer"), "lost")));
}
// One transaction writing `blocks` fresh blocks with long labels from block row `row`.
std::uint64_t LabelTransaction(Client& writer, unsigned blocks, unsigned row = 0U) {
    writer.Ok("BEGIN");
    for (unsigned i = 0U; i < blocks; ++i)
        ExpectType(writer.Command("SET BLOCK " + std::to_string(i % 64U) + " " + std::to_string(row + i / 64U) +
            " IN t label = '" + std::string(120U, 'x') + "'"), '_');
    return Number(writer.Command("COMMIT"));
}
std::vector<std::unique_ptr<Client>> OrdinaryWatches(Harness& harness, std::size_t count) {
    std::vector<std::unique_ptr<Client>> watches;
    for (std::size_t i = 0U; i < count; ++i) {
        watches.push_back(harness.Connect()); (void)Start(watches.back()->Command("WATCH t"));
    }
    return watches;
}
void ShareIndependentDelivery(bool tls) {
    constexpr std::size_t budget = 16384U, kOrdinary = 31U; // A share of 512 bytes.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto ordinary = OrdinaryWatches(harness, kOrdinary);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    // Every watch delivers a change, so the I/O thread has applied the
    // 32-watch share to the slot before the large change is admitted.
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    for (const auto& client : ordinary) assert(Change(NextChange(*client)) == first);
    assert(Change(NextChange(*watch)) == first);
    const auto large = LabelTransaction(*writer, 24U); FeedSlotTestAccess::Sync(*table);
    const auto change = watch->Read();
    assert(Change(change, 24U) == large); // About 4 KiB: above the share, within the table budget.
    watch->Line("ACK " + std::to_string(large)); Unwatch(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == large);
    for (const auto& client : ordinary) Unwatch(*client); // Ordinary watches above their share resync.
}
// A three-dimensional chunk-column change above the watch share takes the
// table pool like a block change, from the live feed and from the archive.
void ShareMetadataDelivery(bool tls) {
    constexpr std::size_t budget = 16384U, kOrdinary = 31U; // A share of 512 bytes.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 4 x 4 x 2 CHUNK COLUMNS (note text(12000) NULL)");
    writer->Ok("CREATE SLOT 'consumer' ON t");
    auto table = harness.catalog->Find("t");
    const auto read_change = [](Client& client) {
        auto reply = client.Read();
        while (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = client.Read();
        ExpectType(reply, '>');
        if (reply.items.size() != 10U || reply.items[0].value != "change")
            throw std::runtime_error("expected change, got " + DescribeReply(reply));
        return reply;
    };
    const auto meta = [&](int x, std::size_t size) {
        return Number(writer->Command("SET CHUNK " + std::to_string(x) + " 0 0 IN t META note = '" + std::string(size, 'm') + "'"));
    };
    auto ordinary = OrdinaryWatches(harness, kOrdinary);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto first = Number(writer->Command("SET BLOCK 0 0 0 IN t n = 1")); FeedSlotTestAccess::Sync(*table);
    for (const auto& client : ordinary) assert(Number(read_change(*client).items[2]) == first);
    assert(Number(read_change(*watch).items[2]) == first);
    watch->Line("ACK " + std::to_string(first));
    // About 4 KiB of chunk metadata: above the share, within the table budget.
    const auto live = meta(1, 4000U); FeedSlotTestAccess::Sync(*table);
    const auto change = read_change(*watch);
    assert(Number(change.items[2]) == live && change.items[6].items.empty() && change.items[9].items.size() == 1U);
    watch->Line("ACK " + std::to_string(live)); Unwatch(*watch);
    for (const auto& client : ordinary) Unwatch(*client); // Ordinary watches above their share resync.
    ordinary.clear(); watch.reset(); // Idle connections would hold the workers.
    // A larger change read back from the archive: its decoded value and its
    // frame together exceed the table budget, the frame alone does not.
    const auto archived = meta(2, 8000U); FeedSlotTestAccess::Sync(*table);
    auto replay = harness.Connect(); (void)Start(replay->Command("WATCH t SLOT 'consumer'"));
    const auto replayed = read_change(*replay);
    assert(Number(replayed.items[2]) == archived && replayed.items[9].items.size() == 1U);
    replay->Line("ACK " + std::to_string(archived)); Unwatch(*replay);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == archived);
}
void TableBudgetStillTerminates(bool tls) {
    constexpr std::size_t budget = 16384U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto ordinary = OrdinaryWatches(harness, 7U);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    for (const auto& client : ordinary) assert(Change(NextChange(*client)) == first);
    assert(Change(NextChange(*watch)) == first);
    (void)LabelTransaction(*writer, 128U); FeedSlotTestAccess::Sync(*table); // About 20 KiB.
    const auto refused = watch->Read();
    Error(refused, "OUT_OF_RANGE"); assert(refused.value.find("table feed buffer") != std::string::npos);
    Closed(*watch);
    assert(!Boolean(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "lost")));
    for (const auto& client : ordinary) Unwatch(*client);
}
// A filtered slot reading from the archive is measured by the frame it
// sends. One transaction writes about 19 KiB of labels outside chunk (0,0)
// and n = 1 at block (0,0); the slot 'consumer' with `filters` reads it back
// within a 16 KiB table budget, and `check` receives its first data frame.
constexpr unsigned kArchivedLabels = 128U;
template <typename Check> void FilteredArchiveChange(bool tls, std::string_view filters, Check check) {
    constexpr std::size_t budget = 16384U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer, filters);
    auto table = harness.catalog->Find("t");
    writer->Ok("BEGIN");
    for (unsigned i = 0U; i < kArchivedLabels; ++i)
        ExpectType(writer->Command("SET BLOCK " + std::to_string(i % 64U) + " " + std::to_string(4U + i / 64U) +
            " IN t n = 2, label = '" + std::string(120U, 'x') + "'"), '_');
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n = 1"), '_');
    const auto transaction = Number(writer->Command("COMMIT"));
    FeedSlotTestAccess::Sync(*table);
    // The unfiltered change does not fit the budget.
    auto archive = table->ReadFeedArchive(table->ListFeedSlots().front().position);
    const auto whole = archive.Next();
    assert(whole && whole->position.revision == transaction && whole->protocol_frame->size() > budget);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    auto reply = watch->Read();
    while (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = watch->Read();
    ExpectType(reply, '>');
    assert(Number(reply.items[2]) == transaction);
    check(reply);
    watch->Line("ACK " + std::to_string(transaction)); Unwatch(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == transaction);
}
void FilteredArchiveArea(bool tls) {
    FilteredArchiveChange(tls, " AREA 0 0 TO 0 0", [](const Reply& change) {
        (void)Change(change);
        const auto& block = change.items[6].items[0];
        assert(Number(block.items[0]) == 0 && Number(block.items[1]) == 0 && Number(block.items[3].items[0]) == 1U);
    });
}
void FilteredArchiveColumns(bool tls) {
    FilteredArchiveChange(tls, " COLUMNS n", [](const Reply& change) {
        (void)Change(change, kArchivedLabels + 1U);
        for (const auto& block : change.items[6].items) assert(block.items[3].items.size() == 1U);
    });
}
void FilteredArchiveChannel(bool tls) {
    constexpr std::size_t budget = 16384U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer, " CHANNEL 'audit'");
    auto table = harness.catalog->Find("t");
    const auto large = LabelTransaction(*writer, kArchivedLabels, 4U);
    const auto published = Number(writer->Command("SET BLOCK 0 4 IN t n = 1 PUBLISH 'audit' 'kept'"));
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(table->ListFeedSlots().front().position);
    const auto whole = archive.Next();
    assert(whole && whole->position.revision == large && whole->protocol_frame->size() > budget);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    // Replay must apply the large commit for the following preimage, but
    // its rows must never count against this watch's output budget.
    const auto change = NextMessageChange(*watch);
    assert(Number(change.items[2]) == published && change.items[6].items.size() == 1U);
    const auto& row = change.items[6].items[0].items;
    assert(row[2].items[1].value == std::string(120U, 'x') && row[3].items[1].value == row[2].items[1].value);
    Unwatch(*watch);
}
void FilteredArchiveChunks(bool tls) {
    FilteredArchiveChange(tls, " CHUNKS AREA 0 0 TO 0 0", [](const Reply& chunks) {
        assert(chunks.items[0].value == "chunks" && chunks.items[6].items.size() == 1U);
        assert(Number(chunks.items[6].items[0].items[0]) == 0 && Number(chunks.items[6].items[0].items[1]) == 0);
    });
}

void FilteredArchivePartitions(bool tls) {
    struct DecodeCount : FeedWalPrefixTestHook {
        std::atomic<std::size_t> frames{0U};
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kArchiveSegmentStart || point == Point::kArchiveFrameDecoded) ++frames;
        }
    } decoded;
    constexpr std::size_t budget = 4096U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(300000)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'consumer' ON t AREA 0 0 TO 0 0, AREA 7 0 TO 7 0 PARTITIONS 2 COLUMNS n NO BEFORE");
    writer->Ok("BEGIN");
    // Chunk 7 belongs to partition 0, and chunk 9 is outside both areas.
    // One excluded row also exceeds the shared capture window. Replay
    // projects that revision before applying the watch's output budget.
    writer->Line("SET BLOCK 28 0 IN t n = 2, label = $1");
    writer->Send("$300000\r\n" + std::string(300000U, 'x') + "\r\n");
    ExpectType(writer->Read(), '_');
    ExpectType(writer->Command("SET BLOCK 36 0 IN t n = 2, label = '" + std::string(5000U, 'x') + "'"), '_');
    ExpectType(writer->Command("SET BLOCK 0 0 IN t n = 1"), '_');
    const auto transaction = Number(writer->Command("COMMIT"));
    std::vector<std::uint64_t> revisions;
    for (unsigned value = 2U; value <= 5U; ++value)
        revisions.push_back(SetLabel(*writer, value, 300000U, value % 2U == 0U ? 'a' : 'b'));
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));

    FeedWalPrefixTestAccess::SetHook(&decoded);
    Cleanup clear([] { FeedWalPrefixTestAccess::SetHook(nullptr); });
    auto watch = harness.Connect();
    (void)Start(watch->Command("WATCH t SLOT 'consumer' PARTITION 1"));
    const auto change = NextChange(*watch);
    assert(Change(change) == transaction && Number(change.items[6].items[0].items[0]) == 0U);
    for (const auto revision : revisions) {
        const auto push = watch->Read();
        assert(Change(push) == revision && push.items[6].items[0].items[3].items.size() == 1U);
    }
    // Three WAL frames in the transaction and one per later update, each
    // decoded by the shared reader and the same projection-first reader.
    assert(decoded.frames.load() == 2U * (3U + revisions.size()));
    Unwatch(*watch);
}

void SharedArchiveSkipsOversizedFormEncoding(bool tls) {
    struct EncodeCount : FeedWalPrefixTestHook {
        std::atomic<std::size_t> forms{0U};
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kBeforeArchiveChunkFormEncode) ++forms;
        }
    } encoded;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, 4096U);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label text(300000)) CHUNK 4 x 4");
    writer->Ok("CREATE SLOT 'forms' ON t CHUNKS COLUMNS n");
    const auto revision = SetLabel(*writer, 2U, 300000U, 'a');
    const auto expected = writer->Command("GET CHUNK 0 0 FROM t COLUMNS n");
    FeedSlotTestAccess::Sync(*harness.catalog->Find("t"));
    FeedWalPrefixTestAccess::SetHook(&encoded);
    Cleanup clear([] { FeedWalPrefixTestAccess::SetHook(nullptr); });
    auto watch = harness.Connect();
    (void)Start(watch->Command("WATCH t SLOT 'forms'"));
    const auto change = NextChunks(*watch);
    assert(Number(change.items[2]) == revision && change.items[6].items.size() == 1U);
    assert(change.items[6].items[0].items[3].value == expected.value);
    assert(encoded.forms.load() == 1U);
    watch->Ok("UNWATCH");
}

void ExcessPoolBound(bool tls) {
    constexpr std::size_t budget = 4096U, share = 1024U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"first", "second", "third"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto small = Set(*writer, 1);
    const auto large = LabelTransaction(*writer, 20U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto small_entry = archive.Next(), large_entry = archive.Next();
    assert(small_entry && large_entry && small_entry->position.revision == small && large_entry->position.revision == large);
    const auto take = [](SlotWatch& state) {
        std::size_t bytes = 0U;
        while (auto output = state.Take(budget)) bytes += output->bytes->size();
        return bytes;
    };
    const auto bounded = [&](const SlotWatch& state) {
        assert(SlotAckDeadlineTestAccess::Charged(state) <= budget && SlotAckDeadlineTestAccess::Excess(state) <= budget);
    };
    auto first = SlotWatch::Create(table, "first", {});
    auto second = SlotWatch::Create(table, "second", {});
    auto third = SlotWatch::Create(table, "third", {});
    for (const auto& state : {first, second, third}) state->SetQuota(share);
    // A frame above the share uses the excess pool; a second one waits for it.
    assert(SlotAckDeadlineTestAccess::Publish(*first, large_entry));
    const auto excess = SlotAckDeadlineTestAccess::Excess(*first);
    assert(excess > budget / 2U && excess <= budget && SlotAckDeadlineTestAccess::Charged(*first) == 0U);
    assert(!SlotAckDeadlineTestAccess::Publish(*second, large_entry));
    assert(SlotAckDeadlineTestAccess::Excess(*second) == excess); bounded(*second);
    // Output within a share does not wait for the excess pool.
    assert(SlotAckDeadlineTestAccess::Publish(*third, small_entry));
    const auto within = take(*third);
    assert(within != 0U && within <= share && SlotAckDeadlineTestAccess::Charged(*third) == within); bounded(*third);
    // The same watch queues nothing above its share while output is unsent.
    assert(take(*first) == excess);
    first->Consumed(excess - 1U);
    assert(SlotAckDeadlineTestAccess::Excess(*first) == 1U && SlotAckDeadlineTestAccess::Charged(*first) == within);
    first->Consumed(1U);
    assert(SlotAckDeadlineTestAccess::Excess(*first) == 0U);
    assert(SlotAckDeadlineTestAccess::Publish(*second, large_entry));
    assert(SlotAckDeadlineTestAccess::Excess(*second) == excess); bounded(*second);
    third->Consumed(within); // Its earlier output was sent, but the pool holds another frame.
    assert(!SlotAckDeadlineTestAccess::Publish(*third, large_entry));
    assert(take(*second) == excess); second->Consumed(excess);
    assert(SlotAckDeadlineTestAccess::Publish(*third, large_entry));
    assert(SlotAckDeadlineTestAccess::Excess(*third) > share); bounded(*third);
    for (const auto& state : {first, second, third}) { state->Cancel(); state->WorkStep(); }
    assert(SlotAckDeadlineTestAccess::Charged(*first) == 0U && SlotAckDeadlineTestAccess::Excess(*first) == 0U);
}
void ExcessPoolReceipts(bool tls) {
    constexpr std::size_t budget = 4096U, share = 1024U, receipt = SlotAckDeadlineTestAccess::kReceipt;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"acker", "holder", "waiter", "queue"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto small = Set(*writer, 1), second = Set(*writer, 2), third = Set(*writer, 3);
    const auto large = LabelTransaction(*writer, 20U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto small_entry = archive.Next(), second_entry = archive.Next(), third_entry = archive.Next(), large_entry = archive.Next();
    assert(small_entry && small_entry->position.revision == small && second_entry && second_entry->position.revision == second);
    assert(third_entry && third_entry->position.revision == third && large_entry && large_entry->position.revision == large);
    std::atomic<std::size_t> notified{0U};
    FeedOptions options; options.ack_timeout_ms = 600000U; options.notify = [&] { notified.fetch_add(1U); };
    const auto drain = [](SlotWatch& state) {
        std::size_t bytes = 0U;
        while (auto output = state.Take(std::numeric_limits<std::size_t>::max())) {
            bytes += output->bytes->size(); state.Consumed(output->bytes->size());
            if (output->revision) state.Sent(*output->revision);
        }
        return bytes;
    };
    {
        // Receipts filling the share make a frame wait for ACK; they never move it to the pool.
        auto acker = SlotWatch::Create(table, "acker", options);
        acker->SetQuota(share);
        assert(SlotAckDeadlineTestAccess::Publish(*acker, small_entry)); (void)drain(*acker);
        assert(SlotAckDeadlineTestAccess::Publish(*acker, second_entry));
        const auto frame = drain(*acker);
        assert(SlotAckDeadlineTestAccess::Count(*acker) == 2U);
        acker->SetQuota(2U * receipt + frame + receipt / 2U); // The next frame fits alone, not beside two receipts.
        assert(!SlotAckDeadlineTestAccess::Publish(*acker, third_entry));
        assert(SlotAckDeadlineTestAccess::Excess(*acker) == 0U);
        assert(acker->Ack(second) == SlotWatch::AckResult::kAccepted);
        assert(SlotAckDeadlineTestAccess::Publish(*acker, third_entry) && SlotAckDeadlineTestAccess::Excess(*acker) == 0U);
        (void)drain(*acker);
        acker->Cancel(); acker->WorkStep();
    }
    auto holder = SlotWatch::Create(table, "holder", options);
    auto waiter = SlotWatch::Create(table, "waiter", options);
    holder->SetQuota(share); waiter->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*holder, large_entry));
    const auto size = SlotAckDeadlineTestAccess::Excess(*holder);
    assert(size > budget / 2U && size <= budget - receipt);
    // A refused pool frame neither keeps a receipt charge nor wakes the worker
    // into an immediate retry, and it is built only once.
    auto unframed = std::make_shared<FeedEntry>(*large_entry); unframed->protocol_frame.reset(); // Encoded per build.
    const auto charged = SlotAckDeadlineTestAccess::Charged(*waiter);
    const auto wakes = notified.load();
    assert(!SlotAckDeadlineTestAccess::Publish(*waiter, unframed));
    const auto prepared = SlotAckDeadlineTestAccess::Prepared(*waiter); // Held: its address is not reused.
    assert(prepared != nullptr);
    for (int retry = 0; retry < 3; ++retry) assert(!SlotAckDeadlineTestAccess::Publish(*waiter, unframed));
    assert(notified.load() == wakes && SlotAckDeadlineTestAccess::Charged(*waiter) == charged);
    assert(SlotAckDeadlineTestAccess::Excess(*waiter) == size && SlotAckDeadlineTestAccess::Prepared(*waiter) == prepared);
    (void)drain(*holder);
    assert(SlotAckDeadlineTestAccess::Excess(*holder) == 0U);
    assert(SlotAckDeadlineTestAccess::Publish(*waiter, unframed) && SlotAckDeadlineTestAccess::Prepared(*waiter) == nullptr);
    const auto schema = waiter->Take(std::numeric_limits<std::size_t>::max());
    const auto data = waiter->Take(std::numeric_limits<std::size_t>::max());
    assert(schema && data && schema->excess && data->excess && data->bytes == prepared);
    // Cancelling keeps the taken, unconsumed part charged until its socket queue is dropped.
    waiter->Consumed(schema->bytes->size() + 1U);
    waiter->Cancel(); waiter->WorkStep();
    assert(SlotAckDeadlineTestAccess::Excess(*waiter) == data->bytes->size() - 1U);
    waiter->Consumed(data->bytes->size() - 1U);
    assert(SlotAckDeadlineTestAccess::Excess(*waiter) == 0U);
    holder->Cancel(); holder->WorkStep();
    assert(SlotAckDeadlineTestAccess::Charged(*holder) == 0U);
    // The I/O side takes a pool batch beside uncharged replies and releases a dropped queue.
    auto queue = SlotWatch::Create(table, "queue", {});
    queue->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*queue, large_entry));
    AckDeadlineIoTestAccess::ExcessQueue(harness.server(), queue, SlotAckDeadlineTestAccess::Excess(*queue), budget);
    queue->Cancel(); queue->WorkStep();
}
void ExcessStalledHolder(bool tls) {
    // Driven through the I/O watch state, so no host's socket buffering decides when the holder stalls.
    constexpr std::size_t budget = 4096U, share = 1024U;
    constexpr auto timeout = 3000ms;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget, {}, 60000ms, timeout);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"holder", "waiter"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto large = LabelTransaction(*writer, 20U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto entry = archive.Next();
    assert(entry && entry->position.revision == large);
    auto holder = SlotWatch::Create(table, "holder", {});
    auto waiter = SlotWatch::Create(table, "waiter", {});
    holder->SetQuota(share); waiter->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*holder, entry) && SlotAckDeadlineTestAccess::Excess(*holder) > budget / 2U);
    assert(!SlotAckDeadlineTestAccess::Publish(*waiter, entry));
    AckDeadlineIoTestAccess::StalledWrite(harness.server(), holder, waiter, entry, timeout);
    for (const auto& state : {holder, waiter}) {
        while (auto output = state->Take(std::numeric_limits<std::size_t>::max())) state->Consumed(output->bytes->size());
        state->Cancel(); state->WorkStep();
    }
    assert(SlotAckDeadlineTestAccess::Charged(*holder) == 0U && SlotAckDeadlineTestAccess::Excess(*holder) == 0U);
}
void ClosingOutputDeadline(bool tls) {
    if (tls) return; // Independent of the transport: runs once, with the plain groups.
    constexpr auto timeout = 3000ms;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 60000ms, timeout);
    AckDeadlineIoTestAccess::ClosingOutputDeadline(harness.server(), harness.directory.path() / "users", timeout);
}
void TlsWriteCap(bool tls) {
#ifdef CHUNKDB_WITH_OPENSSL
    if (!tls) return; // Independent of the transport: runs once, with the TLS groups.
    Harness harness(tls);
    AckDeadlineIoTestAccess::TlsWriteCap(harness.server());
#else
    (void)tls;
#endif
}
void ExcessPoolFifo(bool tls) {
    constexpr std::size_t budget = 4096U, share = 1024U;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"first", "second", "third"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto one = LabelTransaction(*writer, 20U), two = LabelTransaction(*writer, 20U, 1U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto one_entry = archive.Next(), two_entry = archive.Next();
    assert(one_entry && one_entry->position.revision == one && two_entry && two_entry->position.revision == two);
    const auto drain = [](SlotWatch& state) {
        std::size_t bytes = 0U;
        while (auto output = state.Take(std::numeric_limits<std::size_t>::max())) {
            bytes += output->bytes->size(); state.Consumed(output->bytes->size());
        }
        return bytes;
    };
    auto first = SlotWatch::Create(table, "first", {});
    auto second = SlotWatch::Create(table, "second", {});
    auto third = SlotWatch::Create(table, "third", {});
    for (const auto& state : {first, second, third}) state->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*first, one_entry));
    assert(SlotAckDeadlineTestAccess::Excess(*first) > budget / 2U);
    // Waiters queue in arrival order; only the head keeps its built frame.
    assert(!SlotAckDeadlineTestAccess::Publish(*second, one_entry) && SlotAckDeadlineTestAccess::Prepared(*second));
    assert(!SlotAckDeadlineTestAccess::Publish(*third, one_entry) && !SlotAckDeadlineTestAccess::Prepared(*third));
    // A watch with unsent output does not queue and keeps nothing built.
    assert(!SlotAckDeadlineTestAccess::Publish(*first, two_entry) && !SlotAckDeadlineTestAccess::Prepared(*first));
    assert(drain(*first) > budget / 2U && SlotAckDeadlineTestAccess::Excess(*first) == 0U);
    // The free pool goes to the earlier waiters, not to the first watch's next large frame.
    assert(!SlotAckDeadlineTestAccess::Publish(*first, two_entry));
    assert(SlotAckDeadlineTestAccess::Publish(*second, one_entry)); (void)drain(*second);
    assert(!SlotAckDeadlineTestAccess::Publish(*first, two_entry));
    assert(SlotAckDeadlineTestAccess::Publish(*third, one_entry)); (void)drain(*third); // Rebuilt at its turn.
    assert(SlotAckDeadlineTestAccess::Publish(*first, two_entry)); (void)drain(*first);
    for (const auto& state : {first, second, third}) { state->Cancel(); state->WorkStep(); }
    assert(SlotAckDeadlineTestAccess::Charged(*first) == 0U && SlotAckDeadlineTestAccess::Excess(*first) == 0U);
}
void ExcessPoolControlFrames(bool tls) {
    constexpr std::size_t budget = 4096U, share = 1024U, receipt = SlotAckDeadlineTestAccess::kReceipt;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"holder", "waiter", "first", "second", "acker"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto small = Set(*writer, 1);
    const auto one = LabelTransaction(*writer, 20U), two = LabelTransaction(*writer, 20U, 1U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto small_entry = archive.Next(), one_entry = archive.Next(), two_entry = archive.Next();
    assert(small_entry && small_entry->position.revision == small && one_entry && one_entry->position.revision == one);
    assert(two_entry && two_entry->position.revision == two);
    const auto drain = [](SlotWatch& state) {
        std::size_t bytes = 0U;
        while (auto output = state.Take(std::numeric_limits<std::size_t>::max())) {
            bytes += output->bytes->size(); state.Consumed(output->bytes->size());
            if (output->revision) state.Sent(*output->revision);
        }
        return bytes;
    };
    const auto progress = [&] {
        auto entry = std::make_shared<FeedEntry>(); // A new object for every attempt, as Progress builds it.
        entry->kind = FeedEntry::Kind::kProgress; entry->position = small_entry->position;
        return entry;
    };
    auto holder = SlotWatch::Create(table, "holder", {});
    auto waiter = SlotWatch::Create(table, "waiter", {});
    auto first = SlotWatch::Create(table, "first", {});
    auto second = SlotWatch::Create(table, "second", {});
    holder->SetQuota(share); waiter->SetQuota(share);
    first->SetQuota(16U); second->SetQuota(16U); // Smaller than a progress frame.
    assert(SlotAckDeadlineTestAccess::Publish(*holder, one_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*waiter, one_entry)); // Heads the queue: the pool lacks room for it.
    const auto held = SlotAckDeadlineTestAccess::Excess(*holder);
    // Progress frames above a share never queue behind the waiter, nor swap places with each other.
    for (int round = 0; round < 3; ++round) {
        assert(SlotAckDeadlineTestAccess::Publish(*first, progress()));
        assert(SlotAckDeadlineTestAccess::Publish(*second, progress()));
        assert(SlotAckDeadlineTestAccess::Excess(*holder) > held);
        assert(drain(*first) != 0U && drain(*second) != 0U);
        assert(SlotAckDeadlineTestAccess::Excess(*holder) == held);
    }
    (void)drain(*holder);
    assert(SlotAckDeadlineTestAccess::Publish(*waiter, one_entry)); (void)drain(*waiter);
    // A head that must wait for its own ACKs gives up its place to the next waiter.
    std::atomic<std::size_t> woken{0U};
    FeedOptions options; options.ack_timeout_ms = 600000U; options.notify = [&] { woken.fetch_add(1U); };
    auto acker = SlotWatch::Create(table, "acker", options);
    acker->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*acker, small_entry)); (void)drain(*acker); // One receipt held.
    assert(SlotAckDeadlineTestAccess::Publish(*holder, two_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*acker, one_entry));  // Head of the queue.
    assert(!SlotAckDeadlineTestAccess::Publish(*waiter, two_entry)); // Behind it.
    (void)drain(*holder);
    assert(SlotAckDeadlineTestAccess::Prepared(*acker)); // The head keeps its built change.
    acker->SetQuota(receipt); // A smaller share: its receipt now leaves no room.
    const auto before = woken.load();
    assert(!SlotAckDeadlineTestAccess::Publish(*acker, one_entry));
    assert(!SlotAckDeadlineTestAccess::Prepared(*acker) && woken.load() > before); // It woke the next waiter.
    assert(SlotAckDeadlineTestAccess::Publish(*waiter, two_entry)); (void)drain(*waiter);
    // After its ACK it queues again at the back.
    assert(acker->Ack(small) == SlotWatch::AckResult::kAccepted);
    acker->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*acker, one_entry)); (void)drain(*acker);
    for (const auto& state : {holder, waiter, first, second, acker}) { state->Cancel(); state->WorkStep(); }
    assert(SlotAckDeadlineTestAccess::Charged(*holder) == 0U && SlotAckDeadlineTestAccess::Excess(*holder) == 0U);
}
void ExcessPoolLeave(bool tls) {
    constexpr std::size_t budget = 4096U, share = 1024U, receipt = SlotAckDeadlineTestAccess::kReceipt;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, budget);
    auto writer = harness.Connect(); Create(*writer);
    for (const auto* name : {"holder", "leaver", "middle", "last", "schema"}) writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t");
    auto table = harness.catalog->Find("t");
    const auto initial = table->ListFeedSlots().front().position;
    const auto small = Set(*writer, 1);
    const auto one = LabelTransaction(*writer, 20U), two = LabelTransaction(*writer, 20U, 1U);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    const auto small_entry = archive.Next(), one_entry = archive.Next(), two_entry = archive.Next();
    assert(small_entry && small_entry->position.revision == small && one_entry && one_entry->position.revision == one);
    assert(two_entry && two_entry->position.revision == two);
    const auto drain = [](SlotWatch& state) {
        std::size_t bytes = 0U;
        while (auto output = state.Take(std::numeric_limits<std::size_t>::max())) {
            bytes += output->bytes->size(); state.Consumed(output->bytes->size());
            if (output->revision) state.Sent(*output->revision);
        }
        return bytes;
    };
    std::atomic<std::size_t> woken{0U};
    FeedOptions timed; timed.ack_timeout_ms = 600000U; timed.notify = [&] { woken.fetch_add(1U); };
    auto holder = SlotWatch::Create(table, "holder", {});
    auto leaver = SlotWatch::Create(table, "leaver", timed);
    auto middle = SlotWatch::Create(table, "middle", {});
    auto last = SlotWatch::Create(table, "last", {});
    auto schema_watch = SlotWatch::Create(table, "schema", {});
    for (const auto& state : {holder, leaver, middle, last}) state->SetQuota(share);
    assert(SlotAckDeadlineTestAccess::Publish(*leaver, small_entry)); (void)drain(*leaver); // One receipt held.
    assert(SlotAckDeadlineTestAccess::Publish(*holder, two_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, one_entry)); // Queue: leaver, middle, last.
    assert(!SlotAckDeadlineTestAccess::Publish(*middle, one_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*last, one_entry));
    (void)drain(*holder);
    // A larger share fits the change, but not beside the held receipt: the head leaves.
    leaver->SetQuota(SlotAckDeadlineTestAccess::PreparedSize(*leaver) + receipt + receipt / 2U);
    auto before = woken.load();
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, one_entry));
    assert(woken.load() > before && SlotAckDeadlineTestAccess::Prepared(*leaver)); // Within its share it stays built.
    assert(SlotAckDeadlineTestAccess::Publish(*middle, one_entry));
    // Rejoining puts it behind the watch that waited meanwhile.
    assert(leaver->Ack(small) == SlotWatch::AckResult::kAccepted);
    leaver->SetQuota(share);
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, one_entry));
    (void)drain(*middle);
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, one_entry));
    assert(SlotAckDeadlineTestAccess::Publish(*last, one_entry)); (void)drain(*last);
    assert(SlotAckDeadlineTestAccess::Publish(*leaver, one_entry)); (void)drain(*leaver);
    // A head whose receipt finds the table counter full waits for table room, so it leaves too.
    assert(SlotAckDeadlineTestAccess::Publish(*holder, one_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, two_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*middle, two_entry));
    (void)drain(*holder);
    const auto filler = budget - SlotAckDeadlineTestAccess::Charged(*leaver) - receipt + 1U;
    SlotAckDeadlineTestAccess::ChargeTable(*leaver, filler);
    before = woken.load();
    assert(!SlotAckDeadlineTestAccess::Publish(*leaver, two_entry));
    assert(woken.load() > before && !SlotAckDeadlineTestAccess::Prepared(*leaver) && SlotAckDeadlineTestAccess::Excess(*leaver) == 0U);
    SlotAckDeadlineTestAccess::ReleaseTable(*leaver, filler);
    assert(SlotAckDeadlineTestAccess::Publish(*middle, two_entry)); (void)drain(*middle);
    assert(SlotAckDeadlineTestAccess::Publish(*leaver, two_entry)); (void)drain(*leaver);
    // A schema frame above its share queues like a change and keeps nothing built behind the head.
    auto schema_entry = std::make_shared<FeedEntry>();
    schema_entry->kind = FeedEntry::Kind::kSchema; schema_entry->position = small_entry->position;
    schema_entry->schema_version = small_entry->schema_version;
    schema_entry->columns = table->geometry().LayoutAt(schema_entry->schema_version).schema().columns;
    schema_watch->SetQuota(16U);
    assert(SlotAckDeadlineTestAccess::Publish(*holder, two_entry));
    assert(!SlotAckDeadlineTestAccess::Publish(*last, two_entry)); // Head: no room beside the holder.
    assert(!SlotAckDeadlineTestAccess::Publish(*schema_watch, schema_entry)); // The pool has room, but not its turn.
    assert(!SlotAckDeadlineTestAccess::Prepared(*schema_watch) && SlotAckDeadlineTestAccess::PreparedSize(*schema_watch) > 16U);
    (void)drain(*holder);
    assert(SlotAckDeadlineTestAccess::Publish(*last, two_entry)); (void)drain(*last);
    assert(SlotAckDeadlineTestAccess::Publish(*schema_watch, schema_entry)); (void)drain(*schema_watch);
    for (const auto& state : {holder, leaver, middle, last, schema_watch}) { state->Cancel(); state->WorkStep(); }
    assert(SlotAckDeadlineTestAccess::Charged(*holder) == 0U && SlotAckDeadlineTestAccess::Excess(*holder) == 0U);
}
void LiveSchemaAcknowledgement(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    auto watch = harness.Connect(); const auto initial = Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 7); FeedSlotTestAccess::Sync(*table);
    assert(Change(NextChange(*watch)) == first); // Live subscription exists before ALTER.
    writer->Ok("ALTER TABLE t ADD COLUMN extra u16 DEFAULT 9");
    FeedSlotTestAccess::Sync(*table);
    const auto schema = watch->Read();
    ExpectType(schema, '>');
    assert(schema.items.size() == 2U && schema.items[0].value == "schema");
    assert(Number(Field(schema.items[1], "schema_version")) == 2U && Field(schema.items[1], "columns").items.size() == 3U);
    const auto revision = Number(Field(schema.items[1], "revision")); assert(revision > first);
    watch->Line("ACK " + std::to_string(revision));
    Error(watch->Read(), "INVALID_ARGUMENT"); // Schema never advances the delivered ACK bound.
    assert(!watch->Ready(100ms));
    const auto next = Set(*writer, 8); FeedSlotTestAccess::Sync(*table);
    const auto change = NextChange(*watch); assert(Change(change) == next && Number(change.items[5]) == 2U);
    const auto& block = change.items[6].items[0];
    assert(block.items[2].items.size() == 3U && block.items[3].items.size() == 3U);
    assert(block.items[2].items[2].value == "9" && block.items[3].items[2].value == "9");
    watch->Line("ACK " + std::to_string(next));
    WaitAck(*writer, "t", "consumer", next);
    Unwatch(*watch);
    assert(Start(watch->Command("WATCH t SLOT 'consumer'")) == std::make_pair(initial.first, next));
    Unwatch(*watch);
}

void FilteredAndIdleProgress(bool tls) {
    struct ProgressObserver : FeedDeliveryTestHook {
        std::mutex mutex;
        std::vector<Clock::time_point> times;
        void Run(Point point, std::size_t) override {
            if (point != Point::kAfterProgressAdmission) return;
            std::lock_guard lock(mutex); times.push_back(Clock::now());
        }
    } observer; // Outlives the server and both delivery threads.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 100ms, kDefaultFeedBufferBytes, {}, 100ms);
    FeedDeliveryTestAccess::SetHook(harness.server(), &observer);
    Cleanup clear_hook([&] { FeedDeliveryTestAccess::SetHook(harness.server(), nullptr); });
    auto writer = harness.Connect(); Create(*writer, " AREA 0 0 TO 0 0 CHANNEL 'audit'");
    auto table = harness.catalog->Find("t");
    auto watch = harness.Connect();
    const auto start = Start(watch->Command("WATCH t SLOT 'consumer' AREA 0 0 TO 0 0"));
    (void)Number(writer->Command("SET BLOCK 4 0 IN t n = 7 PUBLISH 'audit' 'outside'"));
    const auto revision = Number(writer->Command("SET BLOCK 0 0 IN t n = 7 PUBLISH 'other' 'skip'"));
    FeedSlotTestAccess::Sync(*table);
    const auto deadline = Clock::now() + 10s;
    std::uint64_t progress = start.second;
    do {
        assert(Clock::now() < deadline);
        const auto event = watch->Read();
        ExpectType(event, '>');
        assert(event.items.size() == 3U && event.items[0].value == "progress");
        assert(event.items[1].value == start.first);
        progress = Number(event.items[2]);
        assert(progress <= table->ListFeedSlots().front().durable_watermark);
    } while (progress < revision);
    // The filtered mutation was never sent; delivered progress now covers it.
    watch->Line("ACK " + std::to_string(progress));
    WaitAck(*writer, "t", "consumer", progress);
    const auto idle = watch->Read();
    assert(idle.items[0].value == "progress" && Number(idle.items[2]) == progress);
    const auto next_idle = watch->Read();
    assert(next_idle.items[0].value == "progress" && Number(next_idle.items[2]) == progress);
    {
        std::lock_guard lock(observer.mutex);
        assert(observer.times.size() >= 3U);
        for (std::size_t index = 1U; index < observer.times.size(); ++index)
            assert(observer.times[index] - observer.times[index - 1U] >= 100ms);
    }
    watch->Line("ACK " + std::to_string(progress + 1U));
    for (;;) {
        const auto event = watch->Read();
        if (event.type == '>') { assert(event.items[0].value == "progress"); continue; }
        Error(event, "INVALID_ARGUMENT"); break;
    }
    Unwatch(*watch);
    assert(Start(watch->Command("WATCH t SLOT 'consumer'")) == std::make_pair(start.first, progress));
    Unwatch(*watch);

    // An ordinary filtered watch receives the same idle cut without ACK state.
    auto ordinary = harness.Connect();
    const auto ordinary_start = Start(ordinary->Command("WATCH t AREA 0 0 TO 0 0 CHANNEL 'audit'"));
    const auto skipped = Number(writer->Command("SET BLOCK 0 0 IN t n = 8 PUBLISH 'other' 'skip'"));
    do {
        assert(Clock::now() < deadline);
        const auto event = ordinary->Read();
        ExpectType(event, '>');
        assert(event.items.size() == 3U && event.items[0].value == "progress");
        assert(event.items[1].value == ordinary_start.first);
        progress = Number(event.items[2]);
    } while (progress < skipped);
    Unwatch(*ordinary);
}

void AckDeadlineLedgerMode(bool tls, bool chunks) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, chunks ? " CHUNKS" : "");
    for (const auto* name : {"without", "socket_clean", "socket_partial", "socket_tls", "budget", "late_ack", "late_unwatch"})
        writer->Ok("CREATE SLOT '" + std::string(name) + "' ON t" + (chunks ? " CHUNKS" : ""));
    auto table = harness.catalog->Find("t");
    auto chunk_feed = chunks ? table->SubscribeFeed({.chunks = true}) : nullptr;
    const auto initial = table->ListFeedSlots().front().position;
    const auto first = Set(*writer, 1), second = Set(*writer, 2);
    FeedSlotTestAccess::Sync(*table);
    auto archive = table->ReadFeedArchive(initial);
    auto first_entry = chunks ? feed_test::Next(*chunk_feed) : archive.Next();
    auto second_entry = chunks ? feed_test::Next(*chunk_feed) : archive.Next();
    assert(first_entry && second_entry && first_entry->position.revision == first && second_entry->position.revision == second);
    FeedOptions invalid; invalid.ack_timeout_ms = 100U;
    bool refused = false;
    try { (void)table->SubscribeFeed(invalid); } catch (const std::invalid_argument&) { refused = true; }
    assert(refused);
    const auto anchor = Clock::now();
    const auto drain = [&](SlotWatch& state, Clock::time_point sent_at, bool partial) {
        while (auto output = state.Take(1024U * 1024U)) {
            assert(!output->bytes->empty());
            state.Consumed(output->bytes->size() - 1U);
            if (partial) {
                // The I/O pump calls Sent only after this remaining byte is written.
                assert(!SlotAckDeadlineTestAccess::Deadline(state));
                assert(!SlotAckDeadlineTestAccess::Expire(state, sent_at + 1h));
                bool rejected = false;
                try { (void)state.Ack(first); } catch (const std::invalid_argument&) { rejected = true; }
                assert(rejected);
            }
            state.Consumed(1U);
            if (output->revision) SlotAckDeadlineTestAccess::Sent(state, *output->revision, sent_at);
        }
    };
    {
        auto state = SlotWatch::Create(table, "without", {});
        assert(SlotAckDeadlineTestAccess::Publish(*state, first_entry));
        drain(*state, anchor, false);
        assert(SlotAckDeadlineTestAccess::Count(*state) == 0U && SlotAckDeadlineTestAccess::Charged(*state) == 0U);
        assert(!SlotAckDeadlineTestAccess::Deadline(*state));
        assert(!SlotAckDeadlineTestAccess::Expire(*state, anchor + 1h));
        state->Cancel(); state->WorkStep();
    }
    {
        FeedOptions options; options.ack_timeout_ms = 100U;
        auto state = SlotWatch::Create(table, "consumer", options);
        assert(SlotAckDeadlineTestAccess::Publish(*state, first_entry));
        assert(SlotAckDeadlineTestAccess::Count(*state) == 1U);
        assert(!SlotAckDeadlineTestAccess::Expire(*state, anchor + 1h)); // queued is not sent
        drain(*state, anchor, true);
        assert(SlotAckDeadlineTestAccess::Deadline(*state) == anchor + 100ms);
        assert(SlotAckDeadlineTestAccess::Charged(*state) > 0U); // bounded receipt survives wire consumption
        assert(SlotAckDeadlineTestAccess::Publish(*state, second_entry));
        drain(*state, anchor + 40ms, false);
        assert(SlotAckDeadlineTestAccess::Deadline(*state) == anchor + 100ms);
        assert(!SlotAckDeadlineTestAccess::Expire(*state, anchor + 99ms));
        // A covering ACK removes the first timestamp; the second retains its own original send time.
        assert(state->Ack(first) == SlotWatch::AckResult::kAccepted && SlotAckDeadlineTestAccess::Count(*state) == 1U);
        assert(SlotAckDeadlineTestAccess::Deadline(*state) == anchor + 140ms);
        auto progress = std::make_shared<FeedEntry>(); progress->kind = FeedEntry::Kind::kProgress;
        progress->position = second_entry->position;
        assert(SlotAckDeadlineTestAccess::Publish(*state, progress)); drain(*state, anchor + 90ms, false);
        assert(SlotAckDeadlineTestAccess::Count(*state) == 1U);
        assert(SlotAckDeadlineTestAccess::Deadline(*state) == anchor + 140ms);
        assert(!SlotAckDeadlineTestAccess::Expire(*state, anchor + 139ms));
        assert(SlotAckDeadlineTestAccess::Expire(*state, anchor + 140ms));
        assert(!SlotAckDeadlineTestAccess::Deadline(*state));
        assert(state->Ack(second) == SlotWatch::AckResult::kTerminal);
        assert(SlotAckDeadlineTestAccess::Acked(*state) == first);
        state->Cancel(); state->WorkStep();
        assert(state->Finished() && SlotAckDeadlineTestAccess::Count(*state) == 0U && SlotAckDeadlineTestAccess::Charged(*state) == 0U);
    }
    for (const auto* name : {"late_ack", "late_unwatch"}) {
        FeedOptions options; options.ack_timeout_ms = 100U;
        auto state = SlotWatch::Create(table, name, options);
        assert(SlotAckDeadlineTestAccess::Publish(*state, first_entry)); drain(*state, Clock::now() - 200ms, false);
        if (std::string_view(name) == "late_ack") {
            assert(state->Ack(first) == SlotWatch::AckResult::kTerminal);
            assert(SlotAckDeadlineTestAccess::Acked(*state) == initial.revision);
        } else state->Unwatch();
        state->Activate(); state->WorkStep(); assert(state->AckTimedOut());
    }
    const char* socket_slots[] = {"socket_clean", "socket_partial", "socket_tls"};
    for (const auto mode : {0, 1, 2}) {
        FeedOptions options; options.ack_timeout_ms = 100U;
        auto state = SlotWatch::Create(table, socket_slots[mode], options);
        assert(SlotAckDeadlineTestAccess::Publish(*state, first_entry)); drain(*state, anchor, false);
        assert(SlotAckDeadlineTestAccess::Publish(*state, second_entry));
        AckDeadlineIoTestAccess::PendingClose(harness.server(), state, mode == 1, mode == 2);
    }
    {
        FeedOptions options; options.ack_timeout_ms = UINT64_MAX;
        auto state = SlotWatch::Create(table, "budget", options);
        state->SetQuota(1024U);
        bool blocked = false;
        for (std::uint64_t revision = second; revision < second + 100U; ++revision) {
            auto entry = std::make_shared<FeedEntry>(*second_entry); entry->position.revision = revision; entry->protocol_frame.reset();
            const auto before = SlotAckDeadlineTestAccess::Count(*state);
            if (!SlotAckDeadlineTestAccess::Publish(*state, entry)) {
                assert(before == SlotAckDeadlineTestAccess::Count(*state)); blocked = true; break;
            }
            drain(*state, anchor, false);
            assert(!SlotAckDeadlineTestAccess::Deadline(*state));
            assert(SlotAckDeadlineTestAccess::Charged(*state) <= 1024U);
        }
        assert(blocked && !SlotAckDeadlineTestAccess::Expire(*state, anchor + 1h));
        state->Cancel(); state->WorkStep();
        assert(SlotAckDeadlineTestAccess::Charged(*state) == 0U);
    }
}
void AckDeadlineLedger(bool tls) { AckDeadlineLedgerMode(tls, false); }
void ChunksDeadlineLedger(bool tls) { AckDeadlineLedgerMode(tls, true); }

// A CHUNKS slot's live reader receives ring entries, so the watch projects and
// encodes each change once, and it shares no projection with ordinary CHUNKS
// watches, which a slot catching up or held at the durable frontier would pin.
void ChunkSlotLiveReader(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " CHUNKS");
    auto table = harness.catalog->Find("t");
    auto state = SlotWatch::Create(table, "consumer", {});
    auto plain = table->SubscribeFeed();
    auto ordinary = table->SubscribeFeed({.chunks = true});
    const auto revision = Set(*writer, 1);
    auto chunks = feed_test::Next(*ordinary);
    assert(chunks->kind == FeedEntry::Kind::kChunks && chunks->position.revision == revision && chunks->protocol_frame);
    const auto frame = *chunks->protocol_frame;
    const std::weak_ptr<const FeedEntry> projected = chunks;
    chunks.reset();
    assert(projected.expired());
    const auto change = feed_test::Next(*plain);
    const auto live = feed_test::Next(SlotAckDeadlineTestAccess::Live(*state));
    assert(live == change && live->kind == FeedEntry::Kind::kChange);
    assert(SlotAckDeadlineTestAccess::Publish(*state, live));
    bool sent = false;
    while (auto output = state->Take(1024U * 1024U)) {
        sent = sent || *output->bytes == frame;
        state->Consumed(output->bytes->size());
    }
    assert(sent);
    state->Cancel(); state->WorkStep();
}

void LaggingChunksWatch(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    AckDeadlineIoTestAccess::LaggingChunks(harness.server(), *harness.catalog->Find("t"),
        [&](unsigned value, int x) { return Set(*writer, value, x); });
}

void OrdinaryBatchBackpressure(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u16) CHUNK 4 x 4");
    AckDeadlineIoTestAccess::OrdinaryBatchBackpressure(harness.server(), *harness.catalog->Find("t"));
}

void ChannelScanYields(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8) CHUNK 4 x 4");
    AckDeadlineIoTestAccess::ChannelScanYields(harness.server(), *harness.catalog->Find("t"));
}

void WatchAreaAfterBufferedChunks(bool tls) {
    for (const bool shrink_share : {false, true}) {
        Harness harness(tls);
        auto writer = harness.Connect(); Create(*writer);
        AckDeadlineIoTestAccess::WatchAreaAfterBufferedChunks(harness.server(), *harness.catalog->Find("t"), shrink_share,
            [&](unsigned value, int x) { return Set(*writer, value, x); });
    }
}

void WatchAreaReplySurvivesResync(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    AckDeadlineIoTestAccess::WatchAreaReplySurvivesResync(harness.server(), *harness.catalog->Find("t"), [&] {
        return Number(writer->Command("SET BLOCK 0 0 IN t n = 1, label = '" + std::string(120U, 'x') + "'"));
    });
}

// A CHUNKS slot whose output is unsent merges its next pushes into one push at
// the newest revision; acknowledging that revision covers every merged change.
void LaggingChunksSlot(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer, " CHUNKS");
    auto table = harness.catalog->Find("t");
    auto reference = table->SubscribeFeed({.chunks = true});
    auto state = SlotWatch::Create(table, "consumer", {});
    state->Activate();
    const auto step_until = [&](const auto& done) {
        const auto deadline = Clock::now() + 10s;
        for (;;) {
            (void)state->WorkStep();
            if (done()) return;
            if (Clock::now() > deadline) throw std::runtime_error("the CHUNKS slot did not reach the expected state");
            std::this_thread::sleep_for(1ms);
        }
    };
    // Output taken by the socket stays unsent until `send` reports it written.
    std::size_t taken = 0U;
    std::vector<std::uint64_t> revisions;
    const auto take = [&]() -> std::optional<SlotWatch::Output> {
        while (auto output = state->Take(std::numeric_limits<std::size_t>::max())) {
            taken += output->bytes->size();
            if (output->revision) revisions.push_back(*output->revision);
            if (output->bytes->starts_with(">9\r\n$6\r\nchunks\r\n")) return output;
        }
        return std::nullopt;
    };
    const auto send = [&] {
        state->Consumed(std::exchange(taken, 0U));
        for (const auto revision : revisions) state->Sent(revision);
        revisions.clear();
    };
    std::optional<SlotWatch::Output> frame;
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    step_until([&] { return (frame = take()).has_value(); });
    assert(frame->revision == first && *frame->bytes == *feed_test::Next(*reference)->protocol_frame);
    const auto a = Set(*writer, 2), b = Set(*writer, 3, 4), last = Set(*writer, 4, 1);
    FeedSlotTestAccess::Sync(*table);
    step_until([&] { return SlotAckDeadlineTestAccess::Cursor(*state) == last; });
    assert(!take()); // Nothing is published while the first frame is unsent.
    const auto at_a = feed_test::Next(*reference), at_b = feed_test::Next(*reference), at_last = feed_test::Next(*reference);
    assert(at_a->position.revision == a && at_b->position.revision == b && at_last->position.revision == last);
    FeedEntry expected = *at_a;
    expected.position = at_last->position; expected.commit_time_ms = at_last->commit_time_ms; expected.user = at_last->user;
    expected.chunk_forms = {at_last->chunk_forms.at(0), at_b->chunk_forms.at(0)};
    send();
    step_until([&] { return (frame = take()).has_value(); });
    assert(frame->revision == last && *frame->bytes == EncodeFeedEntry(expected));
    send();
    // Any revision up to the merged one is accepted.
    assert(state->Ack(a) == SlotWatch::AckResult::kAccepted && state->Ack(last) == SlotWatch::AckResult::kAccepted);
    assert(SlotAckDeadlineTestAccess::Acked(*state) == last);
    state->Cancel(); state->WorkStep();
}

void AckDeadlineWireMode(bool tls, bool chunks) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 10ms, kDefaultFeedBufferBytes, {}, 100ms);
    auto writer = harness.Connect(); Create(*writer, chunks ? " AREA 0 0 TO 0 0 CHUNKS" : " AREA 0 0 TO 0 0");
    // The 100 ms progress interval can push progress before any change.
    const auto mutation = [&](Client& client) { return chunks ? Number(NextChunks(client).items[2]) : Change(NextChangeAfterProgress(client)); };
    auto watch = harness.Connect();
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer' AREA 0 0 TO 0 0 ACK TIMEOUT 50"));
    const auto outside = Set(*writer, 1, 4);
    // Several can be from before the change on a slow machine.
    bool reached = false;
    for (int i = 0; i < 3 || !reached; ++i) {
        const auto event = watch->Read();
        ExpectType(event, '>');
        assert(event.items.size() == 3U && event.items[0].value == "progress");
        if (Number(event.items[2]) < outside) continue;
        reached = true;
        watch->Line("ACK " + event.items[2].value);
    }
    Unwatch(*watch); // Progress alone cannot start the 50 ms mutation clock.
    const auto resumed = Start(watch->Command("WATCH t SLOT 'consumer' ACK TIMEOUT 300"));
    assert(resumed.first == initial.first && resumed.second >= outside);
    const auto first = Set(*writer, 2);
    assert(mutation(*watch) == first);
    watch->Line("ACK " + std::to_string(first));
    WaitAck(*writer, "t", "consumer", first);
    const auto unacked = Set(*writer, 3); assert(mutation(*watch) == unacked);
    const auto deadline = Clock::now() + 5s;
    for (;;) {
        assert(Clock::now() < deadline);
        const auto event = watch->Read();
        if (event.type == '-') {
            Error(event, "TIMEOUT"); assert(event.value.find("reason=ack_timeout") != std::string::npos); break;
        }
        ExpectType(event, '>');
        assert(!event.items.empty() && event.items[0].value == "progress");
    }
    Closed(*watch);
    assert(Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == first);
    auto replacement = harness.Connect();
    assert(Start(replacement->Command("WATCH t SLOT 'consumer'")).second == first);
    assert(mutation(*replacement) == unacked); Unwatch(*replacement);
}

void AckDeadlineWire(bool tls) { AckDeadlineWireMode(tls, false); }
void ChunksDeadlineWire(bool tls) { AckDeadlineWireMode(tls, true); }

void TakeoverStalledSocket(bool tls) {
    struct Observer : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool partial = false, closed = false, partial_before_close = false;
        void Run(Point point, std::size_t) override {
            if (point != Point::kAfterPartialFeedWrite && point != Point::kAfterBlockedFeedWrite && point != Point::kAfterTakeoverClose) return;
            std::lock_guard lock(mutex);
            if (point != Point::kAfterTakeoverClose) {
                if (!partial) std::cout << "stalled socket milestone: partial or blocked write" << std::endl;
                partial = true;
            } else {
                closed = true; partial_before_close = partial;
                std::cout << "stalled socket milestone: accepted socket closed" << std::endl;
            }
            changed.notify_all();
        }
        void WaitClosed() {
            std::unique_lock lock(mutex);
            if (!changed.wait_for(lock, 10s, [&] { return closed; }))
                throw std::runtime_error("takeover did not close the stalled socket");
            assert(partial_before_close);
        }
    } observer; // Outlives all server observers.
    Harness harness(tls);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &observer);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label bytes(1048576)) CHUNK 4 x 4");
    writer->Ok("ALTER TABLE t SET var_max_chunk_bytes = 16777216");
    writer->Ok("CREATE SLOT 'consumer' ON t CHUNKS");
    const auto mutation = [&](Client& client) { return Number(NextChunks(client).items[2]); };
    auto watch = harness.Connect(); watch->SetReceiveBuffer(4096);
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto first = Set(*writer, 1); assert(mutation(*watch) == first);
    // Stop reading. Several large mutations fill the real TCP window and leave a partial frame.
    const std::string payload(1024U * 1024U, 'x');
    for (int x = 0; x < 8; ++x) {
        writer->Line("SET BLOCK " + std::to_string(x) + " 0 IN t label = $1");
        writer->Send("$" + std::to_string(payload.size()) + "\r\n" + payload + "\r\n");
        const auto reply = writer->Read();
        (void)Number(reply);
    }
    // Explicitly observe a real partial/blocked write before requesting takeover.
    { std::unique_lock lock(observer.mutex);
      if (!observer.changed.wait_for(lock, 10s, [&] { return observer.partial; }))
          throw std::runtime_error("takeover fixture did not stall output"); }
    auto replacement = harness.Connect();
    assert(Start(replacement->Command("WATCH t SLOT 'consumer' TAKEOVER")).second == initial.second);
    observer.WaitClosed(); // Actual socket closure, without reading a terminal error.
    const auto listed = writer->Command("SHOW SLOTS ON t");
    assert(Number(Field(Slot(listed, "t", "consumer"), "acked")) == initial.second);

    assert(mutation(*replacement) == first);
    replacement->Close(); watch->Close();
}


void AckDeadlineStalledSocketMode(bool tls, bool chunks) {
    struct Observer : FeedDeliveryTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool partial = false, closed = false, partial_before_close = false;
        void Run(Point point, std::size_t) override {
            if (point != Point::kAfterPartialFeedWrite && point != Point::kAfterBlockedFeedWrite && point != Point::kAfterAckTimeoutClose) return;
            std::lock_guard lock(mutex);
            if (point != Point::kAfterAckTimeoutClose) {
                if (!partial) std::cout << "stalled socket milestone: partial or blocked write" << std::endl;
                partial = true;
            } else {
                closed = true; partial_before_close = partial;
                std::cout << "stalled socket milestone: accepted socket closed" << std::endl;
            }
            changed.notify_all();
        }
        void WaitClosed() {
            std::unique_lock lock(mutex);
            if (!changed.wait_for(lock, 10s, [&] { return closed; }))
                throw std::runtime_error("expired ACK timeout did not close the stalled socket");
            assert(partial_before_close);
        }
    } observer; // Outlives all server observers.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 10ms);
    FeedDeliveryTestAccess::SetObserverHook(harness.server(), &observer);
    Cleanup clear([&] { FeedDeliveryTestAccess::SetObserverHook(harness.server(), nullptr); });
    auto writer = harness.Connect();
    writer->Ok("CREATE TABLE t (n u8, label bytes(1048576)) CHUNK 4 x 4");
    writer->Ok("ALTER TABLE t SET var_max_chunk_bytes = 16777216");
    writer->Ok(chunks ? "CREATE SLOT 'consumer' ON t CHUNKS" : "CREATE SLOT 'consumer' ON t");
    const auto mutation = [&](Client& client) { return chunks ? Number(NextChunks(client).items[2]) : Change(NextChange(client)); };
    auto watch = harness.Connect(); watch->SetReceiveBuffer(4096);
    const auto initial = Start(watch->Command("WATCH t SLOT 'consumer' ACK TIMEOUT 1000"));
    const auto first = Set(*writer, 1); assert(mutation(*watch) == first);
    // Stop reading. Several large mutations fill the real TCP window and leave a partial frame.
    const std::string payload(1024U * 1024U, 'x');
    for (int x = 0; x < 8; ++x) {
        writer->Line("SET BLOCK " + std::to_string(x) + " 0 IN t label = $1");
        writer->Send("$" + std::to_string(payload.size()) + "\r\n" + payload + "\r\n");
        const auto reply = writer->Read();
        (void)Number(reply);
    }
    observer.WaitClosed(); // Observes actual CloseClient; receiving TIMEOUT is unnecessary.
    const auto listed = writer->Command("SHOW SLOTS ON t");
    assert(Number(Field(Slot(listed, "t", "consumer"), "acked")) == initial.second);
    auto replacement = harness.Connect();
    assert(Start(replacement->Command("WATCH t SLOT 'consumer'")).second == initial.second);
    assert(mutation(*replacement) == first);
    replacement->Close(); watch->Close();
}

void AckDeadlineStalledSocket(bool tls) { AckDeadlineStalledSocketMode(tls, false); }
void ChunksDeadlineStalledSocket(bool tls) { AckDeadlineStalledSocketMode(tls, true); }

class AckPersistCount : public FeedSlotTestHook {
  public:
    void Run(Point point, std::uint64_t) override {
        if (point == Point::kAfterAckPersist) writes_.fetch_add(1U, std::memory_order_relaxed);
    }
    std::size_t writes() const { return writes_.load(std::memory_order_relaxed); }
  private:
    std::atomic<std::size_t> writes_{0U};
};
void SlotDeliveryDuringAckPersistence(bool tls) {
    struct PausePersistence : FeedSlotTestHook {
        std::promise<void> entered;
        std::promise<void> release;
        std::shared_future<void> resumed = release.get_future().share();
        std::once_flag first;
        std::once_flag released;
        void Run(Point point, std::uint64_t) override {
            if (point == Point::kAfterAckPersist) std::call_once(first, [&] {
                entered.set_value();
                resumed.wait();
            });
        }
        void Release() { std::call_once(released, [&] { release.set_value(); }); }
    } pause;
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h, kDefaultFeedBufferBytes, {}, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'second' ON t");
    const auto table = harness.catalog->Find("t");
    const auto epoch = table->Info().store_id;
    auto peer = SlotWatch::Create(table, "second", {});
    assert(peer->Activate());
    auto witness = table->SubscribeFeed();
    const auto first = Set(*writer, 1U);
    assert(feed_test::Next(*witness)->position.revision == first);
    FeedSlotTestAccess::Sync(*table);
    const auto take_change = [&] {
        while (auto output = peer->Take(kDefaultFeedBufferBytes)) {
            peer->Consumed(output->bytes->size());
            if (output->revision) return *output->revision;
        }
        throw std::runtime_error("no mutation ready to send");
    };
    assert(peer->WorkStep() && take_change() == first);
    peer->Sent(first);
    assert(peer->Ack(first) == SlotWatch::AckResult::kAccepted);

    const auto second = Set(*writer, 2U);
    assert(feed_test::Next(*witness)->position.revision == second);
    FeedSlotTestAccess::Sync(*table);
    FeedSlotTestAccess::SetHook(*table, &pause);
    Cleanup clear([&] { pause.Release(); FeedSlotTestAccess::SetHook(*table, nullptr); });
    FeedSlotTestAccess::StageAck(*table, "consumer", {epoch, first});
    auto flush = std::async(std::launch::async, [&] {
        FeedSlotTestAccess::FlushAcks(*table, true, std::chrono::steady_clock::now());
    });
    Cleanup release([&] { pause.Release(); });
    auto entered = pause.entered.get_future();
    assert(entered.wait_for(10s) == std::future_status::ready);
    auto delivered = std::async(std::launch::async, [&] {
        assert(peer->WorkStep());
        return take_change();
    });
    const bool made_progress = delivered.wait_for(10s) == std::future_status::ready;
    pause.Release();
    flush.get();
    assert(made_progress && delivered.get() == second);
    assert(FeedSlotTestAccess::GetStatus(*table, "second").position.revision < first);
    peer->Unwatch();
    assert(peer->WorkStep() && peer->Finished());
    assert(FeedSlotTestAccess::GetStatus(*table, "second").position.revision == first);
}
void TableAckBatching(bool tls) {
    AckPersistCount count; // Outlives the manager's background callbacks.
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    writer->Ok("CREATE SLOT 'second' ON t");
    auto table = harness.catalog->Find("t");
    const auto epoch = table->Info().store_id;
    const auto position = [&](std::string_view name) {
        return Number(Field(Slot(writer->Command("SHOW SLOTS ON t"), "t", name), "acked"));
    };
    FeedSlotTestAccess::SetHook(*table, &count);
    Cleanup hook_cleanup([&] { FeedSlotTestAccess::SetHook(*table, nullptr); });
    // Direct clock control checks actual metadata writes without blocking the
    // single socket catch-up worker. The other groups exercise wire ACKs.
    const auto anchor = std::chrono::steady_clock::now() + 1h;
    const auto first = Set(*writer, 1); FeedSlotTestAccess::Sync(*table);
    FeedSlotTestAccess::StageAck(*table, "consumer", {epoch, first});
    FeedSlotTestAccess::StageAck(*table, "second", {epoch, first});
    assert(FeedSlotTestAccess::FlushAcks(*table, true, anchor));
    assert(count.writes() == 1U && position("consumer") == first && position("second") == first);

    const auto next = Set(*writer, 2); FeedSlotTestAccess::Sync(*table);
    FeedOptions resume; resume.after = FeedPosition{epoch, next};
    auto cancelled = SlotWatch::Create(table, "consumer", resume);
    assert(cancelled->position().revision == next && position("consumer") == first); // AFTER does not ACK.
    cancelled->Ack(next); cancelled->Cancel(); cancelled->WorkStep();
    assert(cancelled->Finished() && !cancelled->Take(4096U)); cancelled.reset();
    FeedSlotTestAccess::StageAck(*table, "second", {epoch, next});
    assert(!FeedSlotTestAccess::FlushAcks(*table, false, anchor + 99ms));
    assert(count.writes() == 1U && position("consumer") == first && position("second") == first);
    assert(FeedSlotTestAccess::FlushAcks(*table, false, anchor + 100ms));
    assert(count.writes() == 2U && position("consumer") == next && position("second") == next);

    const auto pending = Set(*writer, 3); FeedSlotTestAccess::Sync(*table);
    FeedSlotTestAccess::StageAck(*table, "consumer", {epoch, pending});
    FeedSlotTestAccess::StageAck(*table, "second", {epoch, pending});
    writer->Ok("ALTER TABLE t ADD COLUMN extra u16 DEFAULT 9");
    FeedSlotTestAccess::SetHook(*table, &count); // The manager was replaced by ALTER.
    assert(!FeedSlotTestAccess::FlushAcks(*table, false, anchor + 199ms));
    assert(count.writes() == 2U && position("consumer") == next && position("second") == next);
    // A third watch has no new ACK of its own. Its UNWATCH must still flush
    // both other slots before returning OK, bypassing the shared timer.
    writer->Ok("CREATE SLOT 'idle' ON t");
    const auto idle_written = position("idle");
    auto idle = SlotWatch::Create(table, "idle", {});
    idle->Activate(); idle->Unwatch(); idle->WorkStep();
    assert(idle->Finished());
    const auto completed = idle->Take(4096U);
    assert(completed && completed->resume && !completed->close && *completed->bytes == "+OK\r\n");
    idle->Consumed(completed->bytes->size()); idle.reset();
    assert(count.writes() == 3U && position("consumer") == pending && position("second") == pending);
    assert(position("idle") == idle_written);

    const auto dropped = Set(*writer, 4); FeedSlotTestAccess::Sync(*table);
    FeedSlotTestAccess::StageAck(*table, "consumer", {epoch, dropped});
    writer->Ok("DROP SLOT 'consumer' ON t"); writer->Ok("CREATE SLOT 'consumer' ON t");
    assert(position("consumer") == dropped);
    assert(!FeedSlotTestAccess::FlushAcks(*table, true, anchor + 200ms));
    // UNWATCH restored the real flush clock. The background sweep may have
    // persisted this one ACK before DROP removed its pending entry.
    const auto writes_after_drop = count.writes();
    assert(writes_after_drop >= 3U && writes_after_drop <= 4U);
    assert(position("consumer") == dropped && position("second") == pending);
    const auto immediate = Set(*writer, 5); FeedSlotTestAccess::Sync(*table);
    table->AdvanceFeedSlot("second", {epoch, immediate}); // Public C++ advance remains immediate.
    assert(position("second") == immediate && count.writes() == writes_after_drop);
    // The last cancelled watch leaves an accepted ACK for the manager's
    // background sweep. No active watch or manual flush may drive it.
    const auto background = Set(*writer, 6); FeedSlotTestAccess::Sync(*table);
    resume.after = FeedPosition{epoch, background};
    cancelled = SlotWatch::Create(table, "consumer", resume);
    assert(cancelled->position().revision == background && position("consumer") == dropped);
    cancelled->Ack(background); cancelled->Cancel(); cancelled->WorkStep();
    assert(cancelled->Finished() && !cancelled->Take(4096U)); cancelled.reset();
    WaitAck(*writer, "t", "consumer", background, 2s);
    assert(count.writes() == writes_after_drop + 1U && position("second") == immediate);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void Fence(Client& writer) {
    txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
    const auto migration_error = writer.Command("MIGRATE 'fence' ALTER TABLE default ADD COLUMN extra u8 NULL");
    Error(migration_error, "OUTCOME_UNKNOWN");
    assert(migration_error.value.find("stage=migration_completion") != std::string::npos);
}

void TempDirectoryOwnership(bool) {
    const test::ScopedTempDir root("chunkdb-temp-directory-ownership");
    const test::ScopedTempDir first(root.path(), "fixture");
    const auto marker = first.path() / "marker";
    assert(std::filesystem::create_directory(marker));
    std::filesystem::path second_path;
    {
        const test::ScopedTempDir second(root.path(), "fixture");
        second_path = second.path();
        assert(second_path != first.path());
        assert(std::filesystem::is_directory(second_path));
    }
    assert(!std::filesystem::exists(second_path));
    assert(std::filesystem::is_directory(marker));
}

void FencedWatch(bool tls) {
    Harness harness(tls); auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    const auto revision = Set(*writer, 7); assert(Change(NextChange(*watch)) == revision);
    Fence(*writer);
    const auto failure = watch->Read(); Error(failure, "INTERNAL");
    assert(failure.value == "ERR INTERNAL reason=slot_watch_failed " + std::string(kMigrationRecoveryRequiredMessage));
    Closed(*watch);
    // A live subscription was destroyed under the fence. The affected stream
    // ends, while the listener and statement workers still answer commands.
    auto observer = harness.Connect();
    const auto reply = observer->Command("PING"); Error(reply, "INTERNAL");
    assert(reply.value == "ERR INTERNAL reason=internal " + std::string(kMigrationRecoveryRequiredMessage));
}
void MigrationRecoveryEndsOrdinaryWatch(bool tls) {
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto watch = harness.Connect(); (void)Start(watch->Command("WATCH t"));
    const auto revision = Set(*writer, 7); assert(Change(NextChange(*watch)) == revision);
    txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
    const auto migration = writer->Command("MIGRATE 'fence' ALTER TABLE t ADD COLUMN extra u8 NULL");
    assert(migration.type == '-' && migration.value.starts_with("ERR OUTCOME_UNKNOWN stage=migration_completion "));
    const auto terminal = watch->Read();
    assert(terminal.type == '-' &&
        terminal.value == "ERR INTERNAL reason=watch_feed_failed " + std::string(kMigrationRecoveryRequiredMessage));
    Closed(*watch);
}

void DropUserDuringSlotAttach(bool tls) {
    struct Pause final : CommandEngineTestHook {
        void Run(Point point, std::string_view table) override {
            if (point != Point::kBeforeSlotWatchUserRecheck || table != "t") return;
            std::unique_lock lock(mutex);
            reached = true;
            changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
        void Wait() {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, 10s, [&] { return reached; }));
        }
        void Release() {
            { std::lock_guard lock(mutex); released = true; }
            changed.notify_all();
        }
        std::mutex mutex;
        std::condition_variable changed;
        bool reached = false, released = false;
    } pause;
    Harness harness(tls, true);
    auto admin = harness.Connect(); Create(*admin, " OWNER reader");
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = scram::FormatVerifier(test::PrepareLoginVerifier("pw", salt, scram::kMinIterations));
    admin->Ok("CREATE USER reader VERIFIER '" + verifier + "'");
    admin->Ok("GRANT READ ON t TO reader");
    Client reader(harness.port, tls); reader.Login("reader", "pw");
    harness.engine().SetHookForTests(&pause);
    Cleanup cleanup([&] { pause.Release(); harness.engine().SetHookForTests(nullptr); });
    reader.Send("WATCH t SLOT 'consumer'\r\nPING\r\n");
    pause.Wait();
    admin->Ok("DROP USER reader");
    pause.Release();
    const auto reply = reader.Read();
    assert(reply.type == '-' && reply.value == "ERR AUTH_REQUIRED reason=user_dropped the user of this connection was dropped; log in again");
    Closed(reader);
}

void FencedCancelledAck(bool tls) {
    Harness harness(tls, false, kDefaultSlotMaxBytes, 1h);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    const auto original = table->ListFeedSlots().front().position;
    const auto revision = Set(*writer, 8); FeedSlotTestAccess::Sync(*table);
    FeedOptions options; options.after = FeedPosition{original.epoch, revision};
    auto watch = SlotWatch::Create(table, "consumer", options);
    watch->Ack(revision); watch->Cancel();
    Fence(*writer);
    watch->WorkStep();
    assert(watch->Finished() && !watch->Take(4096U)); watch.reset();
    const auto slots = ReadFeedSlotRecords(harness.directory.path()/"tables/t", original.epoch);
    assert(slots && slots->slots.front().written == original.revision);
    auto observer = harness.Connect(); Error(observer->Command("PING"), "INTERNAL");
}

template <typename Write, typename Check>
std::uint64_t WithPausedWriter(Table& table, feed_test::Pause& pause, Write write, Check check) {
    // Keep the hook installed until server shutdown. A client transport
    // failure can finish the future while the server still owns the write.
    FeedTestAccess::SetWriteHook(table, &pause);
    std::packaged_task<std::uint64_t()> publish(std::move(write));
    auto published = publish.get_future();
    std::jthread writer([&] {
        publish();
        // The future already holds the writer's result when the waiter wakes.
        pause.WriterFinished();
    });
    Cleanup release([&] { pause.Release(); });
    test::FeedPhaseWatchdog::Phase("waiting for writer revision or reply");
    const auto revision = pause.WaitForEntryOrWriterFinish(25s); // Allow the client's send and read deadlines to report.
    if (!revision) {
        (void)published.get(); // Report a wire or transport error from the writer.
        throw std::runtime_error("writer replied before reaching the revision hook");
    }
    check();
    pause.Release();
    const auto committed = published.get();
    assert(committed == *revision);
    return committed;
}

void SnapshotBusyOnFirstWrite(bool tls) {
    feed_test::Pause pause(FeedTestHook::Point::kAfterVersion);
    Harness harness(tls);
    auto admin = harness.Connect(); Create(*admin);
    auto watch = harness.Connect();
    (void)Start(watch->Command("WATCH t SLOT 'consumer'"));
    auto writer = harness.Connect();
    auto table = harness.catalog->Find("t");
    const auto revision = WithPausedWriter(*table, pause, [&] { return Set(*writer, 1); }, [&] {
        // BEGIN starts the clock after the barrier. The first SET takes the cut.
        admin->Ok("BEGIN");
        Error(admin->Command("SET BLOCK 1 5 IN t n = 7, label = 'a'"), "CONFLICT reason=snapshot_busy ");
        admin->Ok("ROLLBACK");
    });
    assert(Change(NextChange(*watch)) == revision);
    ExpectType(admin->Command("GET BLOCK 1 5 FROM t"), '_');
    Unwatch(*watch);
}

void SnapshotBusyReportsEarlyWriterReply(bool tls) {
    feed_test::Pause pause(FeedTestHook::Point::kAfterVersion);
    Harness harness(tls);
    auto writer = harness.Connect(); Create(*writer);
    auto table = harness.catalog->Find("t");
    try {
        (void)WithPausedWriter(*table, pause, [&] {
            return Number(writer->Command("SET BLOCK 0 0 IN t no_such_column = 1"));
        }, [] { throw std::runtime_error("refused writer reached the revision hook"); });
    } catch (const std::runtime_error& error) {
        constexpr std::string_view reply =
            R"("-" "ERR INVALID_ARGUMENT reason=invalid_argument the table has no column no_such_column; use DESCRIBE <table> to check column names")";
        if (std::string_view(error.what()).find(reply) == std::string_view::npos) throw;
        return;
    }
    throw std::runtime_error("expected an early writer error");
}

void SubscriberReplyDiagnostics(bool) {
    const Reply expected{'>', "3", {{'$', "change", {}}, {':', "42", {}}, {'*', "1", {{'$', "expected", {}}}}}};
    auto actual = expected;
    auto& row = actual.items[2].items[0];
    row = {':', "7", {}};
    const auto diagnostic = [](const auto& check) -> std::string {
        try { check(); }
        catch (const std::runtime_error& error) { return error.what(); }
        throw std::runtime_error("expected a reply mismatch");
    };
    constexpr std::string_view expected_frame = R"(">" "3" ["$" "change", ":" "42", "*" "1" ["$" "expected"]])";
    constexpr std::string_view actual_frame = R"(">" "3" ["$" "change", ":" "42", "*" "1" [":" "7"]])";
    const auto mismatch = diagnostic([&] { ExpectSameReply(actual, expected); });
    assert(mismatch.find(expected_frame) != std::string::npos && mismatch.find(actual_frame) != std::string::npos);
    const auto wrong_type = diagnostic([&] { ExpectType(row, '$', &actual); });
    assert(wrong_type.find(R"(got ":" "7" in reply )") != std::string::npos);
    assert(wrong_type.find(actual_frame) != std::string::npos);
}

// Every watch of a table receives the same feed, whatever their number: each
// committed change once, in revision order, with its previous and new values.
// Writers on several connections finish together, so the sender can also be
// woken for scans that publish nothing.
void ManySubscribers(bool tls) {
    constexpr std::size_t kOrdinary = 4U, kSlots = 3U, kWriters = 3U, kWrites = 25U;
    Harness harness(tls);
    auto admin = harness.Connect();
    admin->Ok("CREATE TABLE t (n u8, label text(128)) CHUNK 4 x 4");
    for (std::size_t i = 0; i < kSlots; ++i) admin->Ok("CREATE SLOT 'fan_" + std::to_string(i) + "' ON t");
    std::vector<std::unique_ptr<Client>> ordinary, slots, writers;
    for (std::size_t i = 0; i < kOrdinary; ++i) {
        ordinary.push_back(harness.Connect());
        (void)Start(ordinary.back()->Command("WATCH t"));
    }
    for (std::size_t i = 0; i < kSlots; ++i) {
        slots.push_back(harness.Connect());
        (void)Start(slots.back()->Command("WATCH t SLOT 'fan_" + std::to_string(i) + "'"));
    }
    for (std::size_t i = 0; i < kWriters; ++i) writers.push_back(harness.Connect());
    // Capture the transaction's directory snapshot before writers can make
    // the table unavailable for this attempt. Staging and COMMIT still overlap them.
    admin->Ok("BEGIN");
    const auto pong = admin->Command("PING");
    ExpectType(pong, '+');
    assert(pong.value == "PONG");

    // Each writer owns one block of its own chunk: values 1..kWrites, then a delete.
    std::vector<std::exception_ptr> errors(kWriters);
    std::vector<std::jthread> threads;
    for (std::size_t w = 0; w < kWriters; ++w) threads.emplace_back([&, w] {
        try {
            const auto x = std::to_string(w * 4U);
            for (std::size_t i = 1; i <= kWrites; ++i)
                (void)Number(writers[w]->Command("SET BLOCK " + x + " 0 IN t n = " + std::to_string(i) +
                    ", label = 'w" + std::to_string(w) + "-" + std::to_string(i) + "'"));
            (void)Number(writers[w]->Command("DELETE BLOCK " + x + " 0 FROM t"));
        } catch (const std::exception&) { errors[w] = std::current_exception(); }
    });
    // One transaction changes two chunks in one change.
    ExpectType(admin->Command("SET BLOCK 1 5 IN t n = 7, label = 'a'"), '_');
    ExpectType(admin->Command("SET BLOCK 9 5 IN t n = 8, label = 'b'"), '_');
    const auto committed = Number(admin->Command("COMMIT"));
    for (auto& thread : threads) thread.join();
    for (const auto& error : errors) if (error) std::rethrow_exception(error);
    const std::size_t changes = kWriters * (kWrites + 1U) + 1U;
    std::vector<Reply> expected;
    const auto read_push = [](Client& watch) {
        auto reply = watch.Read();
        ExpectType(reply, '>');
        return reply;
    };
    for (std::size_t i = 0; i < changes; ++i) expected.push_back(read_push(*ordinary.front()));
    for (std::size_t c = 1; c < kOrdinary; ++c)
        for (std::size_t i = 0; i < changes; ++i) ExpectSameReply(ordinary[c]->Read(), expected[i]);
    for (const auto& slot : slots) {
        (void)ChangeFrom(*slot, slot->Read(), &expected.front());
        for (std::size_t i = 1; i < changes; ++i) ExpectSameReply(slot->Read(), expected[i]);
    }
    // The shared feed itself: increasing revisions, each block's previous
    // value is its last new value, and every write is present.
    // The collected frames own the rows throughout these checks.
    struct RowAtChange {
        const Reply* row = nullptr;
        const Reply* change = nullptr;
    };
    std::map<std::string, std::vector<RowAtChange>> history;
    std::uint64_t previous = 0U;
    bool transaction = false;
    for (const auto& change : expected) {
        const auto revision = Change(change, change.items.size() == 10U ? change.items[6].items.size() : 0U);
        assert(revision > previous);
        previous = revision;
        if (revision == committed) transaction = change.items[6].items.size() == 2U;
        for (const auto& block : change.items[6].items) {
            ExpectType(block, '*', &change);
            assert(block.items.size() == 4U);
            const auto key = block.items[0].value + " " + block.items[1].value;
            auto& rows = history[key];
            if (rows.empty()) ExpectType(block.items[2], '_', &change);
            else ExpectSameReply(block.items[2], *rows.back().row, &change);
            rows.push_back({&block.items[3], &change});
        }
    }
    assert(transaction);
    for (std::size_t w = 0; w < kWriters; ++w) {
        const auto& values = history[std::to_string(w * 4U) + " 0"];
        assert(values.size() == kWrites + 1U);
        ExpectType(*values.back().row, '_', values.back().change);
        for (std::size_t i = 1; i <= kWrites; ++i) {
            const auto& [after, change] = values[i - 1U];
            const auto& row = *after;
            ExpectType(row, '*', change);
            assert(row.items.size() == 2U && Number(row.items[0], change) == i);
            assert(row.items[1].value == "w" + std::to_string(w) + "-" + std::to_string(i));
        }
    }
    for (const auto& watch : ordinary) Unwatch(*watch);
    for (const auto& watch : slots) Unwatch(*watch);
}

} // namespace

int main(int argc, char** argv) {
    test::FeedPhaseWatchdog::SuppressWindowsDialogs();
    std::string_view selected;
    std::optional<bool> transport;
    bool fence_only = false, shares_only = false;
    for (int argument = 1; argument < argc; ++argument) {
        const std::string_view option(argv[argument]);
        if (option == "--tls") transport = true;
        else if (option == "--plain") transport = false;
        else if (option == "--migration-fence-only") fence_only = true;
        else if (option == "--shares-only") shares_only = true;
        else if (option == "--group" && argument + 1 < argc) selected = argv[++argument];
        else { std::cerr << "unknown test option: " << option << '\n'; return 2; }
    }
    if (selected == "PhaseWatchdogStall") test::FeedPhaseWatchdog::StalledControl();
    std::size_t failures = 0, total = 0;
    for (const bool tls : {false, true}) {
#ifndef CHUNKDB_WITH_OPENSSL
        if (tls) continue;
#endif
        if (transport && *transport != tls) continue;
        std::size_t passed = 0, executed = 0;
        const auto run = [&](const char* name, auto function) {
            if (!selected.empty() && selected != name) return;
            ++executed; ++total;
            if (RunGroup(tls, name, function)) ++passed;
            else ++failures;
        };
        if (selected == "client-exception") run("client-exception", [](bool use_tls) {
            Harness harness(use_tls); auto client = harness.Connect(); client->Close(); (void)client->Read();
        });
        // Feed share and excess-pool groups run as their own ctest entry.
        if (shares_only || !selected.empty()) {
            run("share-independent-delivery", ShareIndependentDelivery); run("share-metadata-delivery", ShareMetadataDelivery); run("table-budget-terminates", TableBudgetStillTerminates);
            run("filtered-archive-area", FilteredArchiveArea); run("filtered-archive-columns", FilteredArchiveColumns);
            run("filtered-archive-chunks", FilteredArchiveChunks);
            run("excess-pool-bound", ExcessPoolBound); run("excess-pool-receipts", ExcessPoolReceipts);
            run("excess-stalled-holder", ExcessStalledHolder); run("TLS-write-cap", TlsWriteCap);
            run("closing-output-deadline", ClosingOutputDeadline);
            run("excess-pool-FIFO", ExcessPoolFifo); run("excess-pool-control", ExcessPoolControlFrames);
            run("excess-pool-leave", ExcessPoolLeave);
            run("filtered-archive-partitions", FilteredArchivePartitions);
            run("shared-archive-skips-oversized-form-encoding", SharedArchiveSkipsOversizedFormEncoding);
            run("filtered-archive-channel", FilteredArchiveChannel);
        }
        if (shares_only) {
            std::cout << (tls ? "TLS" : "plain") << ": " << passed << "/" << executed << " feed share groups passed\n";
            continue;
        }
        run("migration-fence-watch", FencedWatch);
        run("migration-fence-cancelled-ACK", FencedCancelledAck);
        run("migration-fence-ordinary-watch", MigrationRecoveryEndsOrdinaryWatch);
        if (fence_only) {
            std::cout << (tls ? "TLS" : "plain") << ": " << passed << "/" << executed << " migration fence groups passed\n";
            continue;
        }
        run("temp-directory-ownership", TempDirectoryOwnership);
        run("conditional-objects", ConditionalObjects);
        run("slot-record-outcome", SlotRecordOutcome);
        run("takeover-fence", TakeoverFence); run("takeover", Takeover); run("takeover-rights", TakeoverRights); run("takeover-UNWATCH-return", TakeoverUnwatchReturn); run("takeover-stalled-socket", TakeoverStalledSocket);
        run("takeover-cancellation", TakeoverCancellation);
        run("lifecycle", Lifecycle); run("rights", Rights); run("watch-revoke", WatchRevoke); run("watch-revoke-dimensional", WatchRevokeDimensional); run("watch-ACK-revoke", WatchAckRevoke); run("watch-dropped-user", WatchDroppedUser); run("slot-owners", SlotOwners); run("first-attach-owner", FirstAttachOwner); run("archive-handover", ArchiveHandover);
        run("reconnect-revoke", [](bool tls) { ReconnectAfterRevoke(tls, ReconnectSchedule::FinishObservation::kImmediate); });
        run("reconnect-revoke-close-before-finish-observation", [](bool tls) {
            ReconnectAfterRevoke(tls, ReconnectSchedule::FinishObservation::kAfterClose);
        });
        run("reconnect-ACK-timeout", ReconnectAfterAckTimeout); run("reconnect-write-deadline", ReconnectAfterWriteDeadline);
        run("durable-gate", DurableGate); run("lost-and-drop", LostAndDrop); run("replacement", ReplacementClaim);
        run("terminal-ACK", TerminalErrorBeforeAck);
        run("drop-user-during-slot-attach", DropUserDuringSlotAttach);
        run("chunk-forms", ChunkForms);
        run("write-tags", WriteTags);
        run("persistent-filters", PersistentFilterDelivery);
        run("several-area-slot", SeveralAreaSlot);
        run("historical-schema", HistoricalSchemas); run("historical-schema-dimensional", HistoricalSchemasDimensional); run("held-lease", ArchiveWhileLeaseHeld);
        run("archive-diagnostics", ArchiveLogsAfterOpening);
        run("AFTER-durable", AfterWaitsForDurable); run("tiny-budget", TinyBudgetTerminates);
        run("live-schema-ACK", LiveSchemaAcknowledgement);
        run("filtered-idle-progress", FilteredAndIdleProgress);
        run("admitted-share", AdmittedChangeSurvivesShareShrink);
        run("table-ACK-batch", TableAckBatching);
        run("ACK-deadline-ledger", AckDeadlineLedger);
        run("CHUNKS-ACK-deadline-ledger", ChunksDeadlineLedger);
        run("CHUNKS-slot-live-reader", ChunkSlotLiveReader);
        run("CHUNKS-lagging-watch", LaggingChunksWatch); run("CHUNKS-lagging-slot", LaggingChunksSlot);
        run("ACK-deadline-wire", AckDeadlineWire);
        run("CHUNKS-ACK-deadline-wire", ChunksDeadlineWire);
        run("ACK-deadline-stalled-socket", AckDeadlineStalledSocket);
        run("CHUNKS-ACK-deadline-stalled-socket", ChunksDeadlineStalledSocket);
        run("many-subscribers", ManySubscribers);
        run("WATCH-AREA-buffered-CHUNKS", WatchAreaAfterBufferedChunks);
        run("WATCH-AREA-reply-resync", WatchAreaReplySurvivesResync);
        run("migration-unit-drop-slot", UnitDropsClaimedSlot);
        run("slot-partitions", SlotPartitions); run("partition-takeover", PartitionTakeover);
        run("partitioned-several-areas", PartitionedSeveralAreas);
        run("partition-filters", PartitionFilters); run("partition-dimensional", PartitionDimensional);
        run("takeover-reserves-free-partition", TakeoverReservesFreePartition);
        run("partition-holder-details", PartitionHolderDetails);
        run("migration-unit-drop-partitioned-slot", UnitDropsPartitionedSlot);
        run("partition-messages", PartitionMessages);
        run("watch-admission-precedes-slot-changes", WatchAdmissionPrecedesSlotChanges);
        run("shutdown-before-slot-owner-bind", ShutdownBeforeSlotOwnerBind);
        run("slot-listing-reserves-reply", SlotListingReservesReply);
        run("channel-slot", ChannelSlotDelivery);
        run("channel-progress-before-undurable", ChannelProgressBeforeUndurableEntry);
        run("channel-catch-up-backlog", ChannelCatchUpBacklog);
        run("ordinary-batch-backpressure", OrdinaryBatchBackpressure);
        run("channel-scan-yields", ChannelScanYields);
        run("takeover-before-feed-activation", TakeoverBeforeFeedActivation);
        run("takeover-idle-adoption-failure", TakeoverIdleAdoptionFailure);
        run("slot-watch-reply-encoding-failure", SlotWatchReplyEncodingFailure);
        run("slot-member-engine", SlotMemberEngine); run("slot-members-wire", SlotMembersWire);
        run("slot-member-drop-during-rebalance", SlotMemberDropDuringRebalance);
        run("slot-member-catalog-mark", SlotMemberCatalogMark);
        run("slot-member-killed-after-reply", SlotMemberKilledAfterReply);
        run("slot-member-join-decision", SlotMemberJoinDecision); run("slot-member-allocation-failure", SlotMemberAllocationFailure);
        run("slot-member-unwatch-allocation-failure", SlotMemberUnwatchAllocationFailure);
        run("slot-member-retirement", SlotMemberRetirement); run("slot-member-restart", SlotMemberRestart);
        run("slot-member-listing", SlotMemberListing); run("slot-member-cleared-hook", SlotMemberClearedHook);
        run("slot-member-disconnect", SlotMemberDisconnect); run("slot-member-handoff-failure", SlotMemberHandoffFailure);
        run("feed-registration-failure", FeedRegistrationFailure); run("slot-controls-before-half-close", SlotControlsBeforeHalfClose);
        run("ACK-deadline-wakes-worker", AckDeadlineWakesWorker); run("slot-progress-stays-targeted", SlotProgressStaysTargeted);
        run("slot-push-batching", SlotPushBatching);
        run("slot-batch-ready-live-changes", [](bool tls) { SlotReadyChangeBatches(tls, false); });
        run("slot-batch-ready-archive-changes", [](bool tls) { SlotReadyChangeBatches(tls, true); });
#ifndef _WIN32
        if (!tls) run("slot-wide-archive-scatter", SlotArchiveScatter);
#endif
        run("slot-delivery-during-ack-persistence", SlotDeliveryDuringAckPersistence);
        run("slot-archive-read-keeps-ready-push", SlotArchiveReadDoesNotHoldReadyPush);
        run("slot-archive-open-keeps-live-delivery", SlotArchiveOpenDoesNotHoldLiveDelivery);
        run("slot-disconnect-during-discovery-keeps-delivery", SlotDisconnectDuringDiscoveryDoesNotHoldDelivery);
        run("slot-archive-opens-in-request-order", SlotArchiveOpensInRequestOrder);
        run("many-slots-resume-replay-and-partial-writes", [](bool tls) { ManySlotsResumeReplayAndPartialWrites(tls, false); });
        run("shared-archive-descending-attachments", [](bool tls) { ManySlotsResumeReplayAndPartialWrites(tls, true); });
        run("shared-archive-isolates-older-damage", SharedArchiveIsolatesOlderDamage);
        run("shared-archive-bounds-join-lead", SharedArchiveBoundsJoinLead);
        run("shared-archive-offers-before-eviction", [](bool tls) { SharedArchiveOffersBeforeEviction(tls, true); });
        run("shared-archive-batches-after-eviction", [](bool tls) { SharedArchiveOffersBeforeEviction(tls, false); });
        run("archive-projection-retains-selected-rows", ArchiveProjectionRetainsSelectedRows);
        run("shared-archive-slow-slot", SharedArchiveSlowSlot);
        run("shared-archive-restart", SharedArchiveRestart);
        run("slot-archive-continues-below-join-point", SlotArchiveContinuesBelowJoinPoint);
        run("snapshot-busy-on-first-write", SnapshotBusyOnFirstWrite);
        run("snapshot-busy-early-writer-reply", SnapshotBusyReportsEarlyWriterReply);
        run("subscriber-reply-diagnostics", SubscriberReplyDiagnostics);
        std::cout << (tls ? "TLS" : "plain") << ": " << passed << "/" << executed << " slot protocol groups passed\n";
    }
    if (total == 0U) { std::cerr << "no matching test group\n"; return 2; }
    return failures == 0U ? 0 : 1;
}
