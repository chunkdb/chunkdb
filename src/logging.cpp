#include "chunkdb/logging.hpp"
#include "bounded_output_queue.hpp"

#include <array>
#include <chrono>
#include <ctime>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>

#ifdef _WIN32
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace chunkdb {

namespace {

std::atomic<LogLevel> g_log_level{LogLevel::kInfo};
std::mutex g_sink_mutex;
LogSink g_sink;

std::tm UtcTime(std::time_t now) {
    std::tm tm_utc{};
#ifdef _WIN32
    gmtime_s(&tm_utc, &now);
#else
    gmtime_r(&now, &tm_utc);
#endif
    return tm_utc;
}

bool IsControl(char c) {
    const auto byte = static_cast<unsigned char>(c);
    return byte < 0x20U || byte == 0x7fU;
}

bool NeedsQuotes(std::string_view value) {
    for (const char c : value) {
        if (c == ' ' || c == '"' || c == '\\' || IsControl(c)) {
            return true;
        }
    }
    return false;
}

std::string FormatFieldValue(std::string_view value) {
    if (!NeedsQuotes(value)) {
        return std::string(value);
    }

    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('"');
    for (const char c : value) {
        if (IsControl(c)) {
            // A value can come from another server, and a line feed in it would
            // start a line of its own.
            constexpr std::string_view digits = "0123456789abcdef";
            const auto byte = static_cast<unsigned char>(c);
            out += "\\x";
            out.push_back(digits[byte >> 4U]);
            out.push_back(digits[byte & 15U]);
            continue;
        }
        if (c == '"' || c == '\\') {
            out.push_back('\\');
        }
        out.push_back(c);
    }
    out.push_back('"');
    return out;
}

std::string FormatTimestampIso8601Ms() {
    const auto now = std::chrono::system_clock::now();
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()) % 1000;
    const std::time_t now_time = std::chrono::system_clock::to_time_t(now);
    const std::tm utc_tm = UtcTime(now_time);

    std::ostringstream out;
    out << (utc_tm.tm_year + 1900) << "-";
    if (utc_tm.tm_mon + 1 < 10) {
        out << "0";
    }
    out << (utc_tm.tm_mon + 1) << "-";
    if (utc_tm.tm_mday < 10) {
        out << "0";
    }
    out << utc_tm.tm_mday << "T";
    if (utc_tm.tm_hour < 10) {
        out << "0";
    }
    out << utc_tm.tm_hour << ":";
    if (utc_tm.tm_min < 10) {
        out << "0";
    }
    out << utc_tm.tm_min << ":";
    if (utc_tm.tm_sec < 10) {
        out << "0";
    }
    out << utc_tm.tm_sec << ".";
    if (millis.count() < 100) {
        out << "0";
    }
    if (millis.count() < 10) {
        out << "0";
    }
    out << millis.count() << "Z";
    return out.str();
}

}  // namespace

LogLevel ParseLogLevel(std::string_view text) {
    if (text == "info") {
        return LogLevel::kInfo;
    }
    if (text == "warn") {
        return LogLevel::kWarn;
    }
    if (text == "error") {
        return LogLevel::kError;
    }
    throw std::invalid_argument("invalid log level: " + std::string(text) + " (expected info|warn|error)");
}

const char* LogLevelName(LogLevel level) noexcept {
    switch (level) {
        case LogLevel::kInfo:
            return "INFO";
        case LogLevel::kWarn:
            return "WARN";
        case LogLevel::kError:
            return "ERROR";
    }
    return "UNKNOWN";
}

const char* LogComponentName(LogComponent component) noexcept {
    switch (component) {
        case LogComponent::kServer:
            return "server";
        case LogComponent::kStore:
            return "store";
        case LogComponent::kLock:
            return "lock";
        case LogComponent::kRecovery:
            return "recovery";
    }
    return "unknown";
}

std::uint64_t CurrentProcessId() noexcept {
#ifdef _WIN32
    return static_cast<std::uint64_t>(GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

void SetLogLevel(LogLevel level) noexcept {
    g_log_level.store(level, std::memory_order_relaxed);
}

LogLevel GetLogLevel() noexcept {
    return g_log_level.load(std::memory_order_relaxed);
}

void SetLogSink(LogSink sink) {
    std::lock_guard lock(g_sink_mutex);
    g_sink = std::move(sink);
}

void SetLogSinkForTests(LogSink sink) {
    SetLogSink(std::move(sink));
}

void ResetLogSinkForTests() {
    std::lock_guard lock(g_sink_mutex);
    g_sink = nullptr;
}

namespace {

std::string FormatLogLine(
    LogLevel level,
    LogComponent component,
    std::string_view message,
    std::initializer_list<LogField> fields) {
    std::ostringstream out;
    out << FormatTimestampIso8601Ms()
        << " " << LogLevelName(level)
        << " " << LogComponentName(component)
        << " pid=" << CurrentProcessId()
        << " " << message;

    for (const auto& field : fields) {
        if (field.key.empty()) {
            continue;
        }
        out << " " << field.key << "=" << FormatFieldValue(field.value);
    }

    return out.str();
}

void WriteLogLine(LogLevel level, const std::string& line) {
    std::lock_guard lock(g_sink_mutex);
    if (g_sink) {
        g_sink(line);
        return;
    }

    std::cout << line << "\n";
    if (level != LogLevel::kInfo) {
        std::cout.flush();
    }
}

struct DeferredLine {
    LogLevel level = LogLevel::kInfo;
    std::string text{};
};

}  // namespace

void LogMessage(LogLevel level, LogComponent component, std::string_view message,
                std::initializer_list<LogField> fields) {
    if (level < GetLogLevel()) return;
    WriteLogLine(level, FormatLogLine(level, component, message, fields));
}

void DeferLogMessage(LogLevel level, LogComponent component, std::string_view message,
                     std::initializer_list<LogField> fields) noexcept {
    if (level < GetLogLevel()) return;
    try {
        static BoundedOutputQueue<DeferredLine, 64U> queue(
            [](const DeferredLine& line) { WriteLogLine(line.level, line.text); },
            [](std::size_t count) {
                LogMessage(LogLevel::kWarn, LogComponent::kLock, "dropped deferred log lines",
                    {{"count", std::to_string(count)}});
            });
        auto line = FormatLogLine(level, component, message, fields);
        if (line.size() <= 8192U) queue.Submit({level, std::move(line)});
        else queue.RecordDrop();
    } catch (const std::exception&) {
        // Output and allocation failures cannot stall the producer.
    }
}

void FlushLog() {
    std::lock_guard lock(g_sink_mutex);
    if (!g_sink) std::cout.flush();
}

}  // namespace chunkdb
