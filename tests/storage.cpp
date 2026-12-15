#include "collection.h"

#include <chrono>
#include <filesystem>
#include <iostream>
#include <stdexcept>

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

std::size_t flush(Collection& col)
{
    std::size_t count = 0;
    col.startFlushPass();
    for (;;)
    {
        auto batch = col.beginFlush();
        if (!batch.rows)
        {
            return count;
        }
        check(batch.completion.get(), "flush failed");
        count += batch.rows->size();
        col.confirmFlush(batch);
    }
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
    check(first.completion.get(), "first commit");
    col.confirmFlush(first);
    auto tail = col.beginFlush();
    check(tail.rows->size() == 1 && tail.rows->front().timestamp == 5000, "pass boundary");
    check(tail.completion.get(), "tail commit");
    col.confirmFlush(tail);
    check(flush(col) == 3 && flush(col) == 0, "new writes must survive confirmation");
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
    col.insert(1, "doc", "first");
    col.insert(2, "doc", "second");
    col.startFlushPass();
    auto batch = col.beginFlush();
    check(!batch.completion.get(), "expected deferred commit failure");
    int count = 0;
    check(store.forEachRecord("c", [&](auto, auto, auto) { ++count; }) && !count, "rollback all rows");
    db.exec("DROP TRIGGER reject_commit;");
    col.insert(2, "doc", "replacement");
    col.insert(3, "doc", "third");
    check(flush(col) == 3, "retry and merge dirty records");
    col.loadFromDisk();
    auto rows = col.getAllRecordsForDocument("doc", 1, 3);
    check(rows.size() == 3 && rows[1]->data == "replacement", "retry persisted stale values");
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
    check(batch.completion.get() && producer.get(), "producer failed to resume");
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
        testStreamingAndUpdates();
        testRollback();
        testQueue(1, 1024);
        testQueue(10, 5);
    }
    catch (const std::exception& error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
