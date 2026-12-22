#pragma once

#include <cassert>
#include <chrono>
#include <future>
#include <utility>

#include "../src/wait_test_hook.hpp"

namespace chunkdb::test {

using WaitPoint = WaitTestHook::Point;

// The caller still holds the contested resource when this returns.
template <class F>
auto RunUntilWaiting(WaitPoint point, F operation) {
    std::promise<void> reached;
    auto waiting = reached.get_future();
    auto result = std::async(std::launch::async, [point, operation = std::move(operation), signal = std::move(reached)]() mutable {
        WaitTestHook hook(point, &signal);
        return operation();
    });
    assert(waiting.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    waiting.get();
    assert(result.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    return result;
}

}  // namespace chunkdb::test
