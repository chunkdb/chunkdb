// SIGKILL cannot be simulated by an in-process server fixture.
#include <iostream>
#include "server_slots_test_utils.hpp"
#ifndef _WIN32
#include <csignal>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using namespace chunkdb::slot_socket_test;
class Process {
  public:
    std::uint16_t port = 0; // The port the server picked, from its ready line.
    // The data directory is `root`/data; each start writes its output to a new
    // log file in `root`.
    Process(const std::string& binary, const std::filesystem::path& root, const std::string& mode) {
        static int starts = 0;
        const auto log = root / ("server-" + std::to_string(++starts) + ".log");
        const std::string path = (root / "data").string();
        std::filesystem::create_directories(root / "data");
        const int output = open(log.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
        if (output < 0) throw std::runtime_error("cannot create server log " + log.string());
        pid_ = fork();
        if (pid_ < 0) { close(output); throw std::runtime_error("cannot fork the server"); }
        if (pid_ == 0) {
            signal(SIGPIPE, SIG_DFL);
            if (dup2(output, STDOUT_FILENO) < 0 || dup2(output, STDERR_FILENO) < 0) _exit(126);
            execl(binary.c_str(), binary.c_str(), "--host", "127.0.0.1", "--port", "0",
                "--auth", "none", "--data-dir", path.c_str(), "--log-level", "info", "--workers", "4",
                "--durability", mode.c_str(), "--checkpoint-updates", "2", "--checkpoint-wal-bytes", "1048576",
                "--wal-group-commit-updates", "1000", "--slot-sync-ms", "100",
                // Every read expects a change; an idle watch would receive progress.
                "--feed-progress-ms", "60000", static_cast<char*>(nullptr));
            _exit(127);
        }
        close(output);
        const auto deadline = Clock::now() + 20s;
        for (;;) {
            int status = 0;
            if (waitpid(pid_, &status, WNOHANG) == pid_) {
                pid_ = -1; throw std::runtime_error("server exited before listening: " + std::to_string(status));
            }
            if (const auto ready = chunkdb::test::ReadyLinePort(log)) { port = *ready; break; }
            if (Clock::now() >= deadline) { Kill(); throw std::runtime_error("server did not report listening in 20 s"); }
            std::this_thread::sleep_for(10ms); // Server startup only.
        }
    }
    ~Process() { if (pid_ > 0) Kill(); }
    void Kill() {
        assert(pid_ > 0 && kill(pid_, SIGKILL) == 0);
        int status = 0; assert(waitpid(pid_, &status, 0) == pid_);
        assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL); pid_ = -1;
    }
  private:
    pid_t pid_ = -1;
};
void CrashResume(const std::string& binary, const std::string& mode) {
    chunkdb::test::ScopedTempDir directory("chunkdb-slot-sigkill-" + mode);
    std::string epoch;
    std::uint64_t written = 0;
    std::uint64_t accepted = 0;
    std::uint64_t final_written = 0;
    std::vector<Reply> unacknowledged;
    {
        Process process(binary, directory.path(), mode);
        Client writer(process.port); writer.Hello();
        writer.Ok("CREATE TABLE t (n u8) CHUNK 4 x 4"); writer.Ok("CREATE SLOT 'consumer' ON t");
        Client watch(process.port); watch.Hello();
        epoch = Start(watch.Command("WATCH t SLOT 'consumer'")).first;
        written = Number(writer.Command("SET BLOCK 0 0 IN t n = 1"));
        assert(Change(NextChange(watch)) == written);
        watch.Line("ACK " + std::to_string(written)); Unwatch(watch); // Written position, no timing assumptions.
        assert(Number(Field(Slot(writer.Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == written);
        assert(Start(watch.Command("WATCH t SLOT 'consumer'")) == std::make_pair(epoch, written));
        for (unsigned value = 2; value <= 5; ++value) {
            const auto revision = Number(writer.Command("SET BLOCK 0 0 IN t n = " + std::to_string(value)));
            unacknowledged.push_back(NextChange(watch)); assert(Change(unacknowledged.back()) == revision);
        }
        const auto deleted = Number(writer.Command("DELETE BLOCK 0 0 FROM t"));
        unacknowledged.push_back(NextChange(watch)); assert(Change(unacknowledged.back()) == deleted);
        // The invalid ACK reply proves the preceding valid ACK was processed.
        // Killing after this barrier exercises either permitted batching outcome,
        // without assuming how quickly the 100 ms metadata writer ran.
        accepted = Change(unacknowledged[1]);
        watch.Send("ACK " + std::to_string(accepted) + "\r\nACK " + std::to_string(deleted + 1U) + "\r\n");
        Error(watch.Read(), "INVALID_ARGUMENT");
        process.Kill();
    }
    {
        Process restarted(binary, directory.path(), mode);
        Client observer(restarted.port); observer.Hello();
        const auto recovered = Number(Field(Slot(observer.Command("SHOW SLOTS ON t"), "t", "consumer"), "acked"));
        assert(recovered == written || recovered == accepted);
        std::cout << mode << ": accepted ACK at crash was " << (recovered == accepted ? "persisted" : "pending") << "\n";
        Client watch(restarted.port); watch.Hello();
        assert(Start(watch.Command("WATCH t SLOT 'consumer'")) == std::make_pair(epoch, recovered));
        for (const auto& expected : unacknowledged)
            if (Change(expected) > recovered) assert(NextChange(watch) == expected);
        assert(!watch.Ready(100ms)); Unwatch(watch);
        const auto own_position = Change(unacknowledged.back());
        // An independently stored AFTER suppresses the replay suffix without ACK.
        assert(Start(watch.Command("WATCH t SLOT 'consumer' AFTER " + epoch + " " + std::to_string(own_position))) ==
            std::make_pair(epoch, own_position));
        const auto live = Number(observer.Command("SET BLOCK 0 0 IN t n = 9")); final_written = live;
        const auto change = NextChange(watch); assert(Change(change) == live);
        assert(change.items[6].items[0].items[2].type == '_');
        watch.Line("ACK " + std::to_string(live)); Unwatch(watch);
        assert(Number(Field(Slot(observer.Command("SHOW SLOTS ON t"), "t", "consumer"), "acked")) == live);
        restarted.Kill();
    }
    {
        Process restarted(binary, directory.path(), mode);
        Client watch(restarted.port); watch.Hello();
        const auto start = Start(watch.Command("WATCH t SLOT 'consumer'"));
        assert(start == std::make_pair(epoch, final_written));
        assert(!watch.Ready(150ms)); Unwatch(watch);
    }
    std::cout << mode << ": SIGKILL/written ACK/AFTER/live restart passed\n";
}

void ChannelCrashResume(const std::string& binary) {
    chunkdb::test::ScopedTempDir directory("chunkdb-channel-slot-sigkill");
    std::pair<std::string, std::uint64_t> start;
    Reply published;
    {
        Process process(binary, directory.path(), "relaxed");
        Client writer(process.port); writer.Hello();
        writer.Ok("CREATE TABLE t (n u8) CHUNK 4 x 4");
        writer.Ok("CREATE SLOT 'consumer' ON t CHANNEL 'audit'");
        Client watch(process.port); watch.Hello();
        start = Start(watch.Command("WATCH t SLOT 'consumer'"));
        (void)Number(writer.Command("SET BLOCK 0 0 IN t n = 1"));
        (void)Number(writer.Command("SET BLOCK 0 0 IN t n = 2 PUBLISH 'other' 'skip'"));
        const auto revision = Number(writer.Command("SET BLOCK 0 0 IN t n = 2 PUBLISH 'audit' 'kept'"));
        // Delivery proves the commit reached the durable frontier.
        published = NextMessageChange(watch);
        assert(Number(published.items[2]) == revision && published.items[6].items.empty());
        process.Kill(); // Leave the matching revision unacknowledged.
    }
    {
        Process restarted(binary, directory.path(), "relaxed");
        Client watch(restarted.port); watch.Hello();
        const auto shown = watch.Command("SHOW SLOTS ON t");
        const auto& channels = Field(Field(Slot(shown, "t", "consumer"), "filters"), "channels");
        assert(channels.items.size() == 1U && channels.items[0].value == "audit");
        assert(Start(watch.Command("WATCH t SLOT 'consumer'")) == start);
        assert(NextMessageChange(watch) == published);
        Unwatch(watch);
    }
}
} // namespace
#endif
int main(int argc, char** argv) {
#ifndef _WIN32
    assert(argc == 2);
    // A caught failure unwinds, so each Process destructor kills its server.
    try { CrashResume(argv[1], "relaxed"); CrashResume(argv[1], "fsync-wal"); ChannelCrashResume(argv[1]); }
    catch (const std::exception& error) {
        std::cerr << "FAIL feed_slots_process: " << error.what() << "\n";
        return 1;
    }
#else
    (void)argc; (void)argv;
    std::cout << "SIGKILL slot restart requires POSIX\n";
#endif
}
