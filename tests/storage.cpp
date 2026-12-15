#include "flush.h"

#include <chrono>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <random>
#include <stdexcept>
#include <utility>

struct StorageTestAccess {
    static sqlite3* connection(SqliteStorage& storage) { return storage.m_db; }
};

namespace {

using namespace std::chrono_literals;

void check(bool success, const char* message)
{
    if (!success)
    {
        throw std::runtime_error(message);
    }
}

struct TempDatabase {
    std::filesystem::path path = std::filesystem::temp_directory_path() /
        ("fluxion-test-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));

    TempDatabase() { check(std::filesystem::create_directory(path), "create temporary directory"); }
    ~TempDatabase() { std::filesystem::remove_all(path); }

    void exec(const char* sql)
    {
        sqlite3* db = nullptr;
        check(sqlite3_open((path / "fluxion.db").c_str(), &db) == SQLITE_OK, "open test database");
        const int result = sqlite3_exec(db, sql, nullptr, nullptr, nullptr);
        sqlite3_close(db);
        check(result == SQLITE_OK, "configure test database");
    }
};

SqliteStorage::WriteResult finish(Collection& col, Collection::FlushBatch& batch)
{
    auto result = batch.completion.get();
    col.finishFlush(batch, result);
    return result;
}

std::size_t flush(Collection& col, std::size_t expectedRejected = 0)
{
    std::size_t count = 0;
    std::size_t rejected = 0;
    col.startFlushPass();
    for (;;)
    {
        auto batch = col.beginFlush();
        if (!batch.rows)
        {
            check(rejected == expectedRejected, "unexpected rejection count");
            return count;
        }
        const auto result = finish(col, batch);
        check(result.ok(), "flush failed");
        count += result.written();
        rejected += result.rejected.size();
        check(rejected <= expectedRejected, "retried rejected row in same pass");
    }
}

using History = std::map<std::int64_t, std::string>;
constexpr auto minTs = std::numeric_limits<std::int64_t>::min();
constexpr auto maxTs = std::numeric_limits<std::int64_t>::max();

void checkHistory(Collection& col, const History& expected)
{
    const auto rows = col.getAllRecordsForDocument("doc", minTs, maxTs);
    check(rows.size() == expected.size(), "history size");
    std::size_t i = 0;
    for (const auto& [ts, data] : expected)
    {
        check(rows[i]->timestamp == ts && rows[i]->data == data, "history order or value");
        ++i;
    }
}

void testMixedEdits()
{
    Collection col("c", nullptr);
    History expected;
    const auto put = [&](std::int64_t ts, std::string data) {
        col.insert(ts, "doc", data);
        expected[ts] = std::move(data);
    };
    const auto remove = [&](std::int64_t from, std::int64_t to) {
        col.deleteRecordsInRange("doc", from, to);
        expected.erase(expected.lower_bound(from), expected.upper_bound(to));
    };
    for (int ts = 3000; ts >= -3000; ts -= 2)
    {
        put(ts, std::to_string(ts));
    }
    put(minTs, "first");
    put(maxTs, "last");
    checkHistory(col, expected);

    std::mt19937 random(17);
    for (int i = 0; i < 6000; ++i)
    {
        const auto ts = static_cast<int>(random() % 6001) - 3000;
        if (i % 31 == 0)
        {
            remove(ts, ts + static_cast<int>(random() % 40));
        }
        else if (i % 5 == 0)
        {
            col.deleteRecord("doc", ts);
            expected.erase(ts);
        }
        else
        {
            put(ts, std::string(i % 81, static_cast<char>(i)));
        }
        auto* latest = col.getLatestRecordForDocument("doc", ts);
        auto* earliest = col.getEarliestRecordForDocument("doc", ts);
        check(latest && latest->timestamp == std::prev(expected.upper_bound(ts))->first, "latest in gap");
        check(earliest && earliest->timestamp == expected.lower_bound(ts)->first, "earliest in gap");
        if (i % 200 == 0) checkHistory(col, expected);
    }
    checkHistory(col, expected);
    remove(-4000, 4000);
    checkHistory(col, expected);
    auto session = col.getSessionData(-1, 1);
    check(session.count("doc") && session.at("doc").empty(), "session spanning a gap");
    remove(minTs, maxTs);
    check(col.isEmpty() && !col.getLatestRecordForDocument("doc", maxTs) &&
          !col.getEarliestRecordForDocument("doc", minTs), "delete entire history");
}

void testRangeQueries()
{
    Collection col("c", nullptr);
    for (int i = 1; i <= 1000; ++i)
    {
        col.insert(i, "doc", i % 200 ? "skip" : (i == 600 ? "match hidden" : "match"));
    }
    col.insert(700, "other", "match");
    auto rows = col.getAllRecordsForDocument("doc", 127, 900, true, 300);
    check(rows.size() == 300 && rows.front()->timestamp == 900 && rows.back()->timestamp == 601,
          "bounded reverse query");
    rows = col.getAllRecordsForDocument("doc", 127, 900, false, maxTs);
    check(rows.size() == 774 && rows.front()->timestamp == 127 && rows.back()->timestamp == 900,
          "inclusive range with oversized limit");
    rows = col.getAllRecordsForDocument("doc", 201, 900, false, 2, "match", "hidden");
    check(rows.size() == 2 && rows[0]->timestamp == 400 && rows[1]->timestamp == 800,
          "apply limit after predicates");
    const std::regex where("^match"), filter("hidden$"), doc("^do");
    rows = col.getAllRecordsForDocument("doc", 1, 999, true, 2, {}, {}, &where, &filter);
    check(rows.size() == 2 && rows[0]->timestamp == 800 && rows[1]->timestamp == 400,
          "reverse regex query");
    auto latest = col.getAllRecords(800, {}, 700, &doc, "match");
    check(latest.size() == 1 && latest.at("doc")->timestamp == 800, "latest per matching document");
    check(col.getAllRecords(799, "doc", 0, nullptr, "match").empty(), "filter only the latest");
    auto session = col.getSessionData(200, 800);
    check(session.size() == 2 && session.at("doc").size() == 601 &&
          session.at("other").size() == 1, "session across documents");
    check(col.getAllRecordsForDocument("doc", 900, 200).empty() && col.getSessionData(900, 200).empty(),
          "inverted range");
}

void testPayloadRelease()
{
    Collection col("c", nullptr);
    const std::string large(64 * 1024, 'x');
    for (int i = 1; i <= 256; ++i)
    {
        col.insert(i, "doc", i == 1 || i == 3 ? large : "small");
    }
    col.insert(3, "doc", "updated");
    col.deleteRecord("doc", 1);
    auto rows = col.getAllRecordsForDocument("doc", 1, 3);
    check(rows.size() == 2 && rows[0]->data == "small" && rows[1]->data == "updated",
          "move survivors after deleting a large payload");
    check(rows[0]->data.capacity() < large.size() && rows[1]->data.capacity() < large.size(),
          "small values retained deleted or overwritten buffers");
}

void testRelocationDuringFlush()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    Collection col("c", &store);
    History expected;
    const auto put = [&](int ts, const std::string& data) {
        col.insert(ts, "doc", data);
        expected[ts] = data;
    };
    for (int ts = 2; ts <= 10000; ts += 2) put(ts, std::to_string(ts));
    col.startFlushPass();
    auto first = col.beginFlush();
    check(first.rows && first.rows->size() == 4096, "first snapshot");

    // Split and compact blocks containing both submitted and waiting rows.
    for (int ts = 1; ts < 10000; ts += 2) put(ts, "backfill");
    put(2, "next pass");
    put(9000, "this pass");
    col.deleteRecordsInRange("doc", 7800, 8620);
    expected.erase(expected.lower_bound(7800), expected.upper_bound(8620));
    col.deleteRecord("doc", 9002);
    put(9002, "reinserted");
    check(first.rows->front().data == "2" && finish(col, first).written() == 4096, "snapshot changed");
    auto tail = col.beginFlush();
    check(tail.rows && tail.rows->size() == 689, "wrong waiting rows");
    for (const auto& row : *tail.rows)
    {
        check(row.timestamp > 8620 && row.timestamp % 2 == 0 && row.timestamp != 9002 &&
              row.data == expected.at(row.timestamp), "stale pending record");
    }
    check(finish(col, tail).written() == 689 && !col.beginFlush().rows, "finish relocated rows");
    check(flush(col) == 4592 && !col.unpersistedCount(), "missing newer writes");
    col.loadFromDisk();
    checkHistory(col, expected);
}

void testStreamingAndUpdates()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    Collection col("c", &store);
    const std::string binary("a\0b", 3);
    col.setValueForKey("key", binary);
    for (int i = 1; i <= 5000; ++i)
    {
        col.insert(i, "doc", "old");
    }
    col.insert(1, "doc", "before");
    check(col.startFlushPass(), "missing dirty rows");
    auto first = col.beginFlush();
    check(first.rows->size() == 4096 && first.rows->front().data == "before", "coalesce and bound batch");

    // Mutate both submitted and unsent rows before acknowledging the first batch.
    col.insert(1, "doc", binary);
    col.deleteRecord("doc", 2);
    col.insert(2, "doc", "old");
    col.deleteRecordsInRange("doc", 3, 4998);
    col.insert(4999, "doc", "late");
    check(finish(col, first).written() == 4096, "first commit");
    auto tail = col.beginFlush();
    check(tail.rows && tail.rows->size() == 2 && tail.rows->front().data == "late", "pending overwrite");
    check(finish(col, tail).written() == 2, "tail commit");
    check(flush(col) == 2 && flush(col) == 0, "new writes must survive confirmation");
    col.insert(1, "other", "x");
    col.startFlushPass();
    col.clearDocument("other");
    check(!col.beginFlush().rows, "cleared document kept dirty rows");
    store.shutdown();

    check(store.initialize(db.path.string()), "restart");
    Collection restored("c", &store);
    restored.loadFromDisk();
    check(!restored.startFlushPass(), "loaded rows must be clean");
    check(restored.getValueForKey("key") == binary, "key-value round trip");
    auto rows = restored.getAllRecordsForDocument("doc", 1, 5000);
    check(rows.size() == 4 && rows[0]->data == binary && rows[1]->timestamp == 2 &&
          rows[2]->data == "late" && rows[3]->timestamp == 5000, "restart contents");
}

void testRollback()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    db.exec("CREATE TABLE parent(id INTEGER PRIMARY KEY);"
            "CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);"
            "CREATE TRIGGER reject_commit AFTER INSERT ON records BEGIN INSERT INTO child VALUES(1); END;");
    Collection col("c", &store);
    constexpr int batchSize = 4096;
    for (int i = 1; i <= batchSize; ++i)
    {
        col.insert(i, "doc", "value");
    }
    auto* writer = StorageTestAccess::connection(store);
    int rollbacks = 0;
    sqlite3_rollback_hook(writer, [](void* data) { ++*static_cast<int*>(data); }, &rollbacks);
    col.startFlushPass();
    auto batch = col.beginFlush();
    auto deferred = finish(col, batch);
    sqlite3_rollback_hook(writer, nullptr, nullptr);
    check(deferred.code == SQLITE_CONSTRAINT_FOREIGNKEY && !deferred.processed &&
          deferred.rejected.empty() && rollbacks == 1 && col.unpersistedCount() == batchSize,
          "deferred commit failure must roll back once without rejecting individual rows");
    int count = 0;
    check(store.forEachRecord("c", [&](auto, auto, auto) { ++count; }) && !count, "rollback all rows");
    db.exec("DROP TRIGGER reject_commit;");
    // A transaction-wide veto must keep the entire batch pending, without splitting.
    int commits = 0;
    sqlite3_commit_hook(writer, [](void* data) {
        ++*static_cast<int*>(data);
        return 1;
    }, &commits);
    col.startFlushPass();
    auto veto = col.beginFlush();
    auto result = finish(col, veto);
    sqlite3_commit_hook(writer, nullptr, nullptr);
    check(!result.ok() && commits == 1 && !result.processed && col.unpersistedCount() == batchSize,
          "transaction failure was treated as a row rejection");
    col.insert(2, "doc", "replacement");
    col.insert(batchSize + 1, "doc", "new");
    check(flush(col) == batchSize + 1, "retry and merge dirty records");
    col.loadFromDisk();
    auto rows = col.getAllRecordsForDocument("doc", 1, batchSize + 1);
    check(rows.size() == batchSize + 1 && rows[1]->data == "replacement", "retry persisted stale values");
}

void testRepeatedOverwrite()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    Collection col("c", &store);
    col.insert(5000, "doc", "initial");
    for (int pass = 1; pass <= 4; ++pass)
    {
        const auto value = std::to_string(pass);
        for (int i = 1; i <= 4096; ++i)
        {
            col.insert(i, "doc", value);
        }
        col.startFlushPass();
        auto first = col.beginFlush();
        col.insert(5000, "doc", value);
        check(finish(col, first).written() == 4096, "first batch");
        auto last = col.beginFlush();
        check(last.rows && last.rows->size() == 1, "hot timestamp starved");
        col.insert(5000, "doc", "after submission");
        check(finish(col, last).written() == 1 && col.unpersistedCount() == 1, "lost newer write");
        std::string saved;
        check(store.forEachRecord("c", [&](auto, auto ts, auto data) {
            if (ts == 5000) saved = data;
        }) && saved == value, "hot timestamp did not advance");
    }
    check(flush(col) == 1, "final overwrite");
}

void testRejectedRow()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    db.exec("CREATE TRIGGER reject_one BEFORE INSERT ON records WHEN NEW.ts = 2 "
            "BEGIN SELECT RAISE(ABORT, 'bad row'); END;");
    Collection col("c", &store);
    for (int i = 1; i <= 5000; ++i)
    {
        col.insert(i, "doc", "value");
    }
    for (int pass = 0; pass < 3; ++pass)
    {
        col.insert(5001 + pass, "doc", "new");
        check(flush(col, 1) == (pass == 0 ? 5000 : 1), "valid rows blocked by rejected row");
        check(col.unpersistedCount() == 1, "rejected row lost");
        int count = 0;
        check(store.forEachRecord("c", [&](auto, auto ts, auto) {
            check(ts != 2, "rejected row persisted");
            ++count;
        }) && count == 5000 + pass, "unexpected persisted count");
    }
    db.exec("DROP TRIGGER reject_one;");
    check(flush(col) == 1 && !col.unpersistedCount(), "isolated row not retried");
}

void testCommitFailureAfterSplit()
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    db.exec("CREATE TABLE parent(id INTEGER PRIMARY KEY);"
            "CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);"
            "CREATE TRIGGER reject_row BEFORE INSERT ON records WHEN NEW.ts = 2 "
            "BEGIN SELECT RAISE(ABORT, 'bad row'); END;"
            "CREATE TRIGGER reject_commit AFTER INSERT ON records WHEN NEW.ts = 4 "
            "BEGIN INSERT INTO child VALUES(1); END;");
    Collection col("c", &store);
    for (int i = 1; i <= 4; ++i)
    {
        col.insert(i, "doc", "value");
    }
    col.startFlushPass();
    auto batch = col.beginFlush();
    auto result = finish(col, batch);
    check(result.code == SQLITE_CONSTRAINT_FOREIGNKEY && result.processed == 2 &&
          result.rejected == std::vector<std::size_t>{1} && col.unpersistedCount() == 3,
          "commit failure must leave the entire failed subrange pending");
    db.exec("DROP TRIGGER reject_row; DROP TRIGGER reject_commit;");
    check(flush(col) == 3 && col.unpersistedCount() == 0, "retry failed subrange and rejected row");
}

void testShutdownRetry(int collectionCount, int releaseOnAttempt)
{
    TempDatabase db;
    SqliteStorage store;
    check(store.initialize(db.path.string()), "initialize");
    sqlite3* other = nullptr;
    check(sqlite3_open((db.path / "fluxion.db").c_str(), &other) == SQLITE_OK, "open competing connection");
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> connection(other, sqlite3_close);
    check(sqlite3_exec(other, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr) == SQLITE_OK, "lock database");
    struct Lock {
        sqlite3* other;
        int attempts = 0;
        int releaseOnAttempt = 0;
    } lock{other};
    auto* writer = StorageTestAccess::connection(store);
    sqlite3_busy_handler(writer, [](void* context, int) {
        auto& state = *static_cast<Lock*>(context);
        if (++state.attempts == state.releaseOnAttempt)
        {
            sqlite3_exec(state.other, "ROLLBACK", nullptr, nullptr, nullptr);
        }
        return 0; // SQLite must surface SQLITE_BUSY even after releasing the lock.
    }, &lock);

    std::mutex mutex;
    CollectionMap collections;
    for (int i = 0; i < collectionCount; ++i)
    {
        const auto name = std::to_string(i);
        auto col = std::make_unique<Collection>(name, &store);
        col->insert(1, "doc", "first");
        col->insert(2, "doc", "second");
        collections.emplace(name, std::move(col));
    }
    auto& first = *collections.begin()->second;
    first.startFlushPass();
    auto normal = first.beginFlush();
    auto busy = finish(first, normal);
    check(busy.code == SQLITE_BUSY && !busy.processed && lock.attempts == 1, "split or retried a busy batch");
    lock.releaseOnAttempt = releaseOnAttempt;
    lock.attempts = 0;
    const auto started = std::chrono::steady_clock::now();
    flushCollections(store, collections, mutex, true);
    const auto elapsed = std::chrono::steady_clock::now() - started;
    sqlite3_busy_handler(writer, nullptr, nullptr);
    if (releaseOnAttempt)
    {
        check(lock.attempts == releaseOnAttempt, "expected a temporary lock");
        for (const auto& [name, col] : collections)
        {
            check(!col->unpersistedCount(), "earlier collection skipped after lock cleared");
            col->loadFromDisk();
            check(col->getAllRecordsForDocument("doc", 1, 2).size() == 2, "shutdown data lost");
        }
    }
    else
    {
        check(lock.attempts >= 2 && lock.attempts <= 4 && elapsed < 2s,
              "shutdown lock retries must share one deadline");
        for (const auto& [name, col] : collections)
        {
            check(col->unpersistedCount() == 2, "shutdown lost outstanding rows");
        }
    }
}

// Pause the SQLite writer deterministically without relying on disk speed.
struct Gate {
    std::promise<void> entered;
    std::promise<void> release;
};

void installHook(SqliteStorage& store, Gate& gate)
{
    sqlite3_update_hook(StorageTestAccess::connection(store), [](void* context, int op, const char*, const char* table, sqlite3_int64) {
        if (op == SQLITE_INSERT && std::string_view(table) == "records")
        {
            auto* g = static_cast<Gate*>(context);
            g->entered.set_value();
            g->release.get_future().wait_for(5s);
        }
    }, &gate);
}

void testQueue(std::size_t maxJobs, std::size_t maxBytes)
{
    TempDatabase db;
    Gate blocker;
    SqliteStorage store(maxJobs, maxBytes);
    check(store.initialize(db.path.string()), "initialize");
    installHook(store, blocker);
    Collection col("c", &store);
    col.insert(1, "doc", "data");
    col.startFlushPass();
    auto batch = col.beginFlush();
    check(blocker.entered.get_future().wait_for(5s) == std::future_status::ready, "hook timeout");
    check(store.deleteRecord("c", "doc", 1), "enqueue first delete");
    auto producer = std::async(std::launch::async, [&] { return store.deleteRecord("c", "doc", 2); });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!store.queueStats().waits && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::yield();
    }
    const auto stats = store.queueStats();
    blocker.release.set_value();
    check(stats.jobs == 1 && stats.bytes == 4 && stats.waits == 1, "queue did not apply backpressure");
    check(finish(col, batch).written() == 1 && producer.get(), "producer failed to resume");
    store.shutdown();
    check(store.initialize(db.path.string()), "restart");
    col.loadFromDisk();
    check(col.isEmpty(), "shutdown must drain FIFO deletes");
}

} // namespace

int main()
{
    try
    {
        testMixedEdits();
        testRangeQueries();
        testPayloadRelease();
        testRelocationDuringFlush();
        testStreamingAndUpdates();
        testRollback();
        testRepeatedOverwrite();
        testRejectedRow();
        testCommitFailureAfterSplit();
        testShutdownRetry(1, 1);
        testShutdownRetry(5, 2);
        testShutdownRetry(1000, 0);
        testQueue(1, 1024);
        testQueue(10, 5);
    }
    catch (const std::exception& error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
