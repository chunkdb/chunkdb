#pragma once

#include "chunkdb/table_catalog.hpp"

namespace chunkdb {

struct TableStatsTestAccess {
    static void Stop(TableCatalog& catalog) {
        std::call_once(catalog.table_stats_sampler_started_, [] {});
        catalog.table_stats_sampler_.request_stop();
        if (catalog.table_stats_sampler_.joinable()) catalog.table_stats_sampler_.join();
    }
    static void Sample(TableCatalog& catalog, const std::function<void()>& between_batches = {}) {
        catalog.SampleTableFiles({}, between_batches);
    }
    static bool Running(const TableCatalog& catalog) { return catalog.table_stats_sampler_.joinable(); }
};

}  // namespace chunkdb
