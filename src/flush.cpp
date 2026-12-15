#include "flush.h"

#include <algorithm>
#include <chrono>
#include <deque>
#include <iostream>
#include <optional>
#include <thread>

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

int flushCollection(SqliteStorage& storage, CollectionMap& collections, std::mutex& mutex, const std::string& name)
{
    const auto startedAt = Clock::now();
    std::size_t written = 0;
    int code = SQLITE_OK;
    while (true)
    {
        Collection::FlushBatch batch;
        {
            std::lock_guard<std::mutex> lock(mutex);
            auto it = collections.find(name);
            if (it == collections.end())
            {
                break;
            }
            batch = it->second->beginFlush();
        }
        if (!batch.rows)
        {
            break;
        }

        const auto result = batch.completion.get();
        written += result.written();
        {
            // The original collection may have been dropped while SQLite ran.
            std::lock_guard<std::mutex> lock(mutex);
            auto it = collections.find(name);
            if (it != collections.end())
            {
                it->second->finishFlush(batch, result);
            }
        }
        if (!result.rejected.empty())
        {
            const auto& first = batch.rows->at(result.rejected.front());
            std::cerr << "SQLite rejected " << result.rejected.size() << " records in collection "
                      << name << " firstDoc=" << first.document << " firstTs=" << first.timestamp << '\n';
        }
        if (!result.ok())
        {
            code = result.code;
            break;
        }
    }
    if (written > 0)
    {
        const auto elapsed = Clock::now() - startedAt;
        const auto stats = storage.queueStats();
        std::cerr << "Flushed " << written << " records to SQLite for collection " << name
                  << " in " << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()
                  << " ms queuedJobs=" << stats.jobs << " queuedBytes=" << stats.bytes
                  << " totalQueueWaits=" << stats.waits << '\n';
    }
    return code;
}

} // namespace

void flushCollections(SqliteStorage& storage, CollectionMap& collections, std::mutex& mutex, bool shutdown)
{
    // Start each pass once. Retries resume the unfinished portion, leaving new
    // writes and individually rejected rows for the next periodic pass.
    std::deque<std::string> pending;
    {
        std::lock_guard<std::mutex> lock(mutex);
        for (const auto& [name, collection] : collections)
        {
            if (collection->startFlushPass())
            {
                pending.push_back(name);
            }
        }
    }

    std::optional<Clock::time_point> deadline;
    auto delay = 25ms;
    while (!pending.empty())
    {
        auto name = std::move(pending.front());
        pending.pop_front();
        const int code = flushCollection(storage, collections, mutex, name);
        const int error = code & 0xff;
        if (shutdown && (error == SQLITE_BUSY || error == SQLITE_LOCKED))
        {
            // Every collection writes to the same database. Share one backoff
            // budget, then stop probing if the final attempt is still locked.
            const auto now = Clock::now();
            if (!deadline)
            {
                deadline = now + 175ms;
            }
            if (now >= *deadline)
            {
                std::cerr << "Shutdown: SQLite lock retry deadline reached, sqliteCode=" << code << '\n';
                break;
            }
            pending.push_back(std::move(name));
            std::this_thread::sleep_until(std::min(*deadline, now + delay));
            delay *= 2;
        }
        else if (code != SQLITE_OK)
        {
            std::cerr << "Failed to flush collection " << name << " sqliteCode=" << code << '\n';
        }
    }
    storage.checkpointWal(false);
}
