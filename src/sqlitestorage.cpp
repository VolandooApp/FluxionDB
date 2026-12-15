#include "sqlitestorage.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <unordered_set>

namespace {

class Statement {
public:
    Statement(sqlite3* db, std::string_view sql)
    {
        if (sqlite3_prepare_v2(db, sql.data(), static_cast<int>(sql.size()), &m_stmt, nullptr) != SQLITE_OK)
        {
            m_stmt = nullptr;
        }
    }

    ~Statement()
    {
        if (m_stmt != nullptr)
        {
            sqlite3_finalize(m_stmt);
        }
    }

    sqlite3_stmt* get() const { return m_stmt; }
    explicit operator bool() const { return m_stmt != nullptr; }

private:
    sqlite3_stmt* m_stmt = nullptr;
};

bool stepDone(sqlite3_stmt* stmt)
{
    return sqlite3_step(stmt) == SQLITE_DONE;
}

void logDeleteIfSignificant(std::string_view operation,
                            std::string_view collection,
                            std::string_view document,
                            sqlite3_int64 changedRows,
                            std::chrono::steady_clock::time_point startedAt)
{
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - startedAt).count();
    if (changedRows < 1000 && elapsedMs < 250)
    {
        return;
    }

    std::cerr << "SQLite delete "
              << "operation=" << operation
              << " collection=" << collection
              << " doc=" << (document.empty() ? "-" : std::string(document))
              << " rows=" << changedRows
              << " elapsedMs=" << elapsedMs
              << '\n';
}

} // namespace

SqliteStorage::SqliteStorage(std::size_t maxJobs, std::size_t maxBytes)
    : m_maxJobs(std::max<std::size_t>(1, maxJobs)), m_maxBytes(maxBytes)
{
}

SqliteStorage::~SqliteStorage()
{
    shutdown();
}

bool SqliteStorage::initialize(std::string_view dataFolder)
{
    if (dataFolder.empty())
    {
        std::cerr << "SQLite storage disabled because data folder is empty\n";
        return false;
    }

    if (m_db != nullptr)
    {
        return true;
    }

    std::filesystem::path dir{std::string(dataFolder)};
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    if (ec)
    {
        std::cerr << "Failed to create data directory for SQLite storage: " << dir << ": " << ec.message() << '\n';
        return false;
    }

    m_dbFilePath = (dir / "fluxion.db").string();
    if (sqlite3_open(m_dbFilePath.c_str(), &m_db) != SQLITE_OK)
    {
        logError("Failed to open SQLite database");
        shutdown();
        return false;
    }

    if (!ensureSchema())
    {
        shutdown();
        return false;
    }

    startWriteThread();

    std::cerr << "SQLite storage initialized at " << m_dbFilePath << '\n';
    return true;
}

void SqliteStorage::shutdown()
{
    if (m_db == nullptr)
    {
        return;
    }

    stopWriteThread();
    checkpointWalNow(true);
    sqlite3_close(m_db);
    m_db = nullptr;
}

bool SqliteStorage::isOpen() const
{
    return m_db != nullptr;
}

std::vector<std::string> SqliteStorage::collections() const
{
    std::vector<std::string> result;
    if (m_db == nullptr)
    {
        return result;
    }

    std::unordered_set<std::string> names;
    for (std::string_view sql : {
             std::string_view("SELECT DISTINCT collection FROM records"),
             std::string_view("SELECT DISTINCT collection FROM key_values")})
    {
        Statement stmt(m_db, sql);
        if (!stmt)
        {
            logError("Failed to fetch collection names");
            continue;
        }
        while (sqlite3_step(stmt.get()) == SQLITE_ROW)
        {
            names.insert(columnText(stmt.get(), 0));
        }
    }

    result.assign(names.begin(), names.end());
    std::sort(result.begin(), result.end());
    return result;
}

bool SqliteStorage::forEachRecord(std::string_view collection, const RecordVisitor& visit) const
{
    if (!m_db)
    {
        return false;
    }
    Statement stmt(m_db, "SELECT doc, ts, data FROM records WHERE collection = ? ORDER BY ts ASC");
    if (!stmt)
    {
        logError("Failed to prepare fetch records");
        return false;
    }
    if (!bindText(stmt.get(), 1, collection))
    {
        return false;
    }
    int rc;
    while ((rc = sqlite3_step(stmt.get())) == SQLITE_ROW)
    {
        visit(columnView(stmt.get(), 0), sqlite3_column_int64(stmt.get(), 1), columnView(stmt.get(), 2));
    }
    return rc == SQLITE_DONE;
}

bool SqliteStorage::forEachKeyValue(std::string_view collection, const KeyValueVisitor& visit) const
{
    if (!m_db)
    {
        return false;
    }
    Statement stmt(m_db, "SELECT key, value FROM key_values WHERE collection = ?");
    if (!stmt)
    {
        logError("Failed to prepare fetch key values");
        return false;
    }
    if (!bindText(stmt.get(), 1, collection))
    {
        return false;
    }
    int rc;
    while ((rc = sqlite3_step(stmt.get())) == SQLITE_ROW)
    {
        visit(columnView(stmt.get(), 0), columnView(stmt.get(), 1));
    }
    return rc == SQLITE_DONE;
}

SqliteStorage::QueueStats SqliteStorage::queueStats()
{
    std::lock_guard<std::mutex> lock(m_writeMutex);
    return {m_writeQueue.size(), m_queuedBytes, m_queueWaits};
}

bool SqliteStorage::submitWrite(std::function<WriteResult()> operation, std::size_t bytes,
                                std::unique_ptr<std::promise<WriteResult>> completion)
{
    std::unique_lock<std::mutex> lock(m_writeMutex);
    // Allow a single oversized operation to progress even with a small configured budget.
    const auto hasSpace = [&]() {
        return !m_acceptingWrites || m_writeQueue.empty() ||
               (m_writeQueue.size() < m_maxJobs && bytes <= m_maxBytes && m_queuedBytes <= m_maxBytes - bytes);
    };
    if (!hasSpace())
    {
        ++m_queueWaits;
        m_spaceCv.wait(lock, hasSpace);
    }
    if (!m_acceptingWrites)
    {
        if (completion)
        {
            completion->set_value(WriteResult{});
        }
        return false;
    }
    m_writeQueue.push_back({std::move(operation), std::move(completion), bytes});
    m_queuedBytes += bytes;
    lock.unlock();
    m_writeCv.notify_one();
    return true;
}

bool SqliteStorage::enqueueWrite(std::function<bool()> operation, bool waitForCompletion, std::size_t bytes)
{
    auto write = [operation = std::move(operation)] {
        WriteResult result;
        result.code = operation() ? SQLITE_OK : SQLITE_ERROR;
        return result;
    };
    if (!waitForCompletion)
    {
        return submitWrite(std::move(write), bytes, nullptr);
    }
    auto completion = std::make_unique<std::promise<WriteResult>>();
    auto result = completion->get_future();
    submitWrite(std::move(write), bytes, std::move(completion));
    return result.get().ok();
}

void SqliteStorage::startWriteThread()
{
    {
        std::lock_guard<std::mutex> lock(m_writeMutex);
        if (m_acceptingWrites)
        {
            return;
        }
        m_writeStopping = false;
        m_acceptingWrites = true;
    }

    m_writeThread = std::thread([this]() {
        writeLoop();
    });
}

void SqliteStorage::stopWriteThread()
{
    {
        std::lock_guard<std::mutex> lock(m_writeMutex);
        m_acceptingWrites = false;
        m_writeStopping = true;
    }
    m_writeCv.notify_all();
    m_spaceCv.notify_all();

    if (m_writeThread.joinable())
    {
        m_writeThread.join();
    }
}

void SqliteStorage::writeLoop()
{
    constexpr std::size_t maxDeleteBatch = 256;
    std::vector<WriteJob> jobs;
    while (true)
    {
        jobs.clear();
        {
            std::unique_lock<std::mutex> lock(m_writeMutex);
            m_writeCv.wait(lock, [this]() {
                return m_writeStopping || !m_writeQueue.empty();
            });

            if (m_writeStopping && m_writeQueue.empty())
            {
                return;
            }

            // Only deletes are fire-and-forget. Keep each synchronous operation
            // and record batch as a FIFO boundary.
            do
            {
                m_queuedBytes -= m_writeQueue.front().bytes;
                jobs.push_back(std::move(m_writeQueue.front()));
                m_writeQueue.pop_front();
            } while (!jobs.front().completion && jobs.size() < maxDeleteBatch &&
                     !m_writeQueue.empty() && !m_writeQueue.front().completion);
        }

        m_spaceCv.notify_all();
        auto& job = jobs.front();
        WriteResult result;
        try
        {
            if (jobs.size() > 1)
            {
                runDeletes(jobs);
                continue;
            }
            result = job.operation();
        }
        catch (const std::exception& error)
        {
            std::cerr << "SQLite write job failed: " << error.what() << '\n';
        }
        catch (...)
        {
            std::cerr << "SQLite write job failed with unknown error\n";
        }

        // Exceptions in a transaction must not leak it into the next job.
        if (!result.ok() && !sqlite3_get_autocommit(m_db))
        {
            execNow("ROLLBACK;");
        }
        if (job.completion)
        {
            job.completion->set_value(std::move(result));
        }
        else if (!result.ok())
        {
            logError("Asynchronous SQLite write failed");
        }
    }
}

std::future<SqliteStorage::WriteResult> SqliteStorage::upsertRecords(
    std::string_view collection, std::shared_ptr<const RecordBatch> rows, bool shutdown)
{
    std::size_t bytes = collection.size() + rows->capacity() * sizeof(StoredRecord);
    for (const auto& row : *rows)
    {
        bytes += row.document.size() + row.data.size();
    }
    auto completion = std::make_unique<std::promise<WriteResult>>();
    auto result = completion->get_future();
    submitWrite([this, name = std::string(collection), rows = std::move(rows), shutdown]() {
        return upsertRecordsNow(name, *rows, shutdown);
    }, bytes, std::move(completion));
    return result;
}

void SqliteStorage::runDeletes(const std::vector<WriteJob>& jobs)
{
    if (execNow("BEGIN IMMEDIATE TRANSACTION;"))
    {
        if (std::all_of(jobs.begin(), jobs.end(), [](const auto& job) { return job.operation().ok(); }) &&
            execNow("COMMIT;"))
        {
            return;
        }
        if (!sqlite3_get_autocommit(m_db))
        {
            execNow("ROLLBACK;");
        }
    }

    // Isolate failures so a single invalid delete cannot discard its neighbors.
    for (const auto& job : jobs)
    {
        if (!job.operation().ok())
        {
            logError("Asynchronous SQLite delete failed");
        }
    }
}

SqliteStorage::WriteResult SqliteStorage::upsertRecordsNow(std::string_view collection,
                                                           const RecordBatch& rows, bool shutdown)
{
    WriteResult result;
    constexpr int retryDelaysMs[] = {25, 50, 100};
    std::size_t nextRetry = 0;
    // Keep retries and splits in this FIFO job so later deletes cannot overtake them.
    const auto write = [&](auto& self, std::span<const StoredRecord> range) -> bool {
        for (;;)
        {
            result.code = writeRecordRange(collection, range);
            if (result.ok())
            {
                result.processed += range.size();
                return true;
            }
            if (!sqlite3_get_autocommit(m_db) && !execNow("ROLLBACK;"))
            {
                return false;
            }
            const int error = result.code & 0xff;
            if (shutdown && (error == SQLITE_BUSY || error == SQLITE_LOCKED) &&
                nextRetry < std::size(retryDelaysMs))
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(retryDelaysMs[nextRetry++]));
                continue;
            }
            if (result.code == SQLITE_CONSTRAINT_COMMITHOOK ||
                (error != SQLITE_CONSTRAINT && error != SQLITE_TOOBIG && error != SQLITE_MISMATCH))
            {
                return false;
            }
            // Only split errors attributable to individual rows. Each successful
            // subrange commits once, even if a later subrange hits a database error.
            if (range.size() > 1)
            {
                const auto mid = range.size() / 2;
                return self(self, range.first(mid)) && self(self, range.subspan(mid));
            }
            result.rejected.push_back(result.processed);
            ++result.processed;
            result.code = SQLITE_OK;
            return true;
        }
    };
    write(write, rows);
    return result;
}

int SqliteStorage::writeRecordRange(std::string_view collection, std::span<const StoredRecord> rows)
{
    Statement stmt(m_db, "INSERT OR REPLACE INTO records (ts, collection, doc, data) VALUES (?, ?, ?, ?)");
    if (!stmt || sqlite3_exec(m_db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr) != SQLITE_OK ||
        !bindText(stmt.get(), 2, collection))
    {
        return sqlite3_extended_errcode(m_db);
    }
    for (const auto& row : rows)
    {
        if (sqlite3_bind_int64(stmt.get(), 1, row.timestamp) != SQLITE_OK ||
            !bindText(stmt.get(), 3, row.document) || !bindText(stmt.get(), 4, row.data) ||
            !stepDone(stmt.get()) || sqlite3_reset(stmt.get()) != SQLITE_OK)
        {
            return sqlite3_extended_errcode(m_db);
        }
    }
    return sqlite3_exec(m_db, "COMMIT;", nullptr, nullptr, nullptr) == SQLITE_OK
        ? SQLITE_OK : sqlite3_extended_errcode(m_db);
}

bool SqliteStorage::deleteRecord(std::string_view collection, std::string_view document, std::int64_t timestamp)
{
    return enqueueWrite([this, collectionString = std::string(collection), documentString = std::string(document), timestamp]() {
        return deleteRecordNow(collectionString, documentString, timestamp);
    }, false, collection.size() + document.size());
}

bool SqliteStorage::deleteRecordNow(std::string_view collection, std::string_view document, std::int64_t timestamp)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "DELETE FROM records WHERE ts = ? AND collection = ? AND doc = ?");
    if (!stmt)
    {
        logError("Failed to prepare delete record");
        return false;
    }
    sqlite3_bind_int64(stmt.get(), 1, timestamp);
    bindText(stmt.get(), 2, collection);
    bindText(stmt.get(), 3, document);
    const auto startedAt = std::chrono::steady_clock::now();
    const bool ok = stepDone(stmt.get());
    if (ok)
    {
        logDeleteIfSignificant("record", collection, document, sqlite3_changes64(m_db), startedAt);
    }
    return ok;
}

bool SqliteStorage::deleteRecordsInRange(std::string_view collection, std::string_view document, std::int64_t fromTs, std::int64_t toTs)
{
    return enqueueWrite([this, collectionString = std::string(collection), documentString = std::string(document), fromTs, toTs]() {
        return deleteRecordsInRangeNow(collectionString, documentString, fromTs, toTs);
    }, false, collection.size() + document.size());
}

bool SqliteStorage::deleteRecordsInRangeNow(std::string_view collection, std::string_view document, std::int64_t fromTs, std::int64_t toTs)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "DELETE FROM records WHERE collection = ? AND doc = ? AND ts >= ? AND ts <= ?");
    if (!stmt)
    {
        logError("Failed to prepare delete records in range");
        return false;
    }
    bindText(stmt.get(), 1, collection);
    bindText(stmt.get(), 2, document);
    sqlite3_bind_int64(stmt.get(), 3, fromTs);
    sqlite3_bind_int64(stmt.get(), 4, toTs);
    const auto startedAt = std::chrono::steady_clock::now();
    const bool ok = stepDone(stmt.get());
    if (ok)
    {
        logDeleteIfSignificant("range", collection, document, sqlite3_changes64(m_db), startedAt);
    }
    return ok;
}

bool SqliteStorage::deleteDocument(std::string_view collection, std::string_view document)
{
    return enqueueWrite([this, collectionString = std::string(collection), documentString = std::string(document)]() {
        return deleteDocumentNow(collectionString, documentString);
    }, false, collection.size() + document.size());
}

bool SqliteStorage::deleteDocumentNow(std::string_view collection, std::string_view document)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "DELETE FROM records WHERE collection = ? AND doc = ?");
    if (!stmt)
    {
        logError("Failed to prepare delete document");
        return false;
    }
    bindText(stmt.get(), 1, collection);
    bindText(stmt.get(), 2, document);
    const auto startedAt = std::chrono::steady_clock::now();
    const bool ok = stepDone(stmt.get());
    if (ok)
    {
        logDeleteIfSignificant("document", collection, document, sqlite3_changes64(m_db), startedAt);
    }
    return ok;
}

bool SqliteStorage::deleteCollection(std::string_view collection)
{
    return enqueueWrite([this, collectionString = std::string(collection)]() {
        return deleteCollectionNow(collectionString);
    }, false, collection.size());
}

bool SqliteStorage::deleteCollectionNow(std::string_view collection)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement records(m_db, "DELETE FROM records WHERE collection = ?");
    if (!records)
    {
        logError("Failed to prepare delete collection records");
        return false;
    }
    bindText(records.get(), 1, collection);
    const auto startedAt = std::chrono::steady_clock::now();
    if (!stepDone(records.get()))
    {
        logError("Failed to delete collection records");
        return false;
    }
    const sqlite3_int64 recordRows = sqlite3_changes64(m_db);

    Statement kv(m_db, "DELETE FROM key_values WHERE collection = ?");
    if (!kv)
    {
        logError("Failed to prepare delete collection key values");
        return false;
    }
    bindText(kv.get(), 1, collection);
    if (!stepDone(kv.get()))
    {
        logError("Failed to delete collection key values");
        return false;
    }
    logDeleteIfSignificant("collection", collection, {}, recordRows + sqlite3_changes64(m_db), startedAt);
    return true;
}

bool SqliteStorage::upsertKeyValue(std::string_view collection, std::string_view key, std::string_view value)
{
    return enqueueWrite([this, collectionString = std::string(collection), keyString = std::string(key), valueString = std::string(value)]() {
        return upsertKeyValueNow(collectionString, keyString, valueString);
    }, true, collection.size() + key.size() + value.size());
}

bool SqliteStorage::upsertKeyValueNow(std::string_view collection, std::string_view key, std::string_view value)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "INSERT OR REPLACE INTO key_values (collection, key, value) VALUES (?, ?, ?)");
    if (!stmt)
    {
        logError("Failed to prepare upsert key value");
        return false;
    }
    bindText(stmt.get(), 1, collection);
    bindText(stmt.get(), 2, key);
    bindText(stmt.get(), 3, value);
    return stepDone(stmt.get());
}

bool SqliteStorage::removeKeyValue(std::string_view collection, std::string_view key)
{
    return enqueueWrite([this, collectionString = std::string(collection), keyString = std::string(key)]() {
        return removeKeyValueNow(collectionString, keyString);
    }, false, collection.size() + key.size());
}

bool SqliteStorage::removeKeyValueNow(std::string_view collection, std::string_view key)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "DELETE FROM key_values WHERE collection = ? AND key = ?");
    if (!stmt)
    {
        logError("Failed to prepare remove key value");
        return false;
    }
    bindText(stmt.get(), 1, collection);
    bindText(stmt.get(), 2, key);
    return stepDone(stmt.get());
}

bool SqliteStorage::upsertApiKey(std::string_view key, std::string_view scope, bool deletable)
{
    return enqueueWrite([this, keyString = std::string(key), scopeString = std::string(scope), deletable]() {
        return upsertApiKeyNow(keyString, scopeString, deletable);
    }, true, key.size() + scope.size());
}

bool SqliteStorage::upsertApiKeyNow(std::string_view key, std::string_view scope, bool deletable)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "INSERT OR REPLACE INTO api_keys (api_key, scope, deletable) VALUES (?, ?, ?)");
    if (!stmt)
    {
        logError("Failed to prepare upsert API key");
        return false;
    }
    bindText(stmt.get(), 1, key);
    bindText(stmt.get(), 2, scope);
    sqlite3_bind_int(stmt.get(), 3, deletable ? 1 : 0);
    return stepDone(stmt.get());
}

bool SqliteStorage::deleteApiKey(std::string_view key)
{
    return enqueueWrite([this, keyString = std::string(key)]() {
        return deleteApiKeyNow(keyString);
    }, false, key.size());
}

bool SqliteStorage::deleteApiKeyNow(std::string_view key)
{
    if (m_db == nullptr)
    {
        return false;
    }
    Statement stmt(m_db, "DELETE FROM api_keys WHERE api_key = ?");
    if (!stmt)
    {
        logError("Failed to prepare delete API key");
        return false;
    }
    bindText(stmt.get(), 1, key);
    return stepDone(stmt.get());
}

std::vector<SqliteStorage::ApiKeyRow> SqliteStorage::fetchApiKeys() const
{
    std::vector<ApiKeyRow> rows;
    if (m_db == nullptr)
    {
        return rows;
    }

    Statement stmt(m_db, "SELECT api_key, scope, deletable FROM api_keys");
    if (!stmt)
    {
        logError("Failed to fetch API keys");
        return rows;
    }
    while (sqlite3_step(stmt.get()) == SQLITE_ROW)
    {
        rows.push_back({
            columnText(stmt.get(), 0),
            columnText(stmt.get(), 1),
            sqlite3_column_int(stmt.get(), 2) != 0,
        });
    }
    return rows;
}

bool SqliteStorage::ensureSchema()
{
    if (m_db == nullptr)
    {
        return false;
    }

    return exec("PRAGMA foreign_keys = ON;") &&
           exec("PRAGMA journal_mode = WAL;") &&
           exec("PRAGMA synchronous = NORMAL;") &&
           exec("PRAGMA wal_autocheckpoint = 4096;") &&
           exec("PRAGMA journal_size_limit = 67108864;") &&
           exec("CREATE TABLE IF NOT EXISTS records ("
                "collection TEXT NOT NULL,"
                "doc TEXT NOT NULL,"
                "ts INTEGER NOT NULL,"
                "data TEXT NOT NULL,"
                "PRIMARY KEY(collection, doc, ts)"
                ");") &&
           exec("CREATE TABLE IF NOT EXISTS key_values ("
                "collection TEXT NOT NULL,"
                "key TEXT NOT NULL,"
                "value TEXT NOT NULL,"
                "PRIMARY KEY(collection, key)"
                ");") &&
           exec("CREATE TABLE IF NOT EXISTS api_keys ("
                "api_key TEXT PRIMARY KEY,"
                "scope TEXT NOT NULL,"
                "deletable INTEGER NOT NULL"
                ");") &&
           exec("CREATE INDEX IF NOT EXISTS idx_records_collection_doc_ts ON records(collection, doc, ts);") &&
           exec("CREATE INDEX IF NOT EXISTS idx_records_collection_ts ON records(collection, ts);") &&
           exec("CREATE INDEX IF NOT EXISTS idx_records_doc_ts ON records(doc, ts);");
}

bool SqliteStorage::checkpointWal(bool truncate)
{
    return enqueueWrite([this, truncate]() {
        return checkpointWalNow(truncate);
    }, true);
}

bool SqliteStorage::checkpointWalNow(bool truncate)
{
    if (m_db == nullptr)
    {
        return false;
    }

    const std::string sql = truncate ? "PRAGMA wal_checkpoint(TRUNCATE);" : "PRAGMA wal_checkpoint(PASSIVE);";
    Statement stmt(m_db, sql);
    if (!stmt)
    {
        logError("Failed to prepare SQLite WAL checkpoint");
        return false;
    }
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
    {
        logError("Failed to checkpoint SQLite WAL");
        return false;
    }
    const int busy = sqlite3_column_int(stmt.get(), 0);
    if (busy != 0)
    {
        std::cerr << "SQLite WAL checkpoint could not complete because the database is busy\n";
        return false;
    }
    return true;
}

bool SqliteStorage::exec(std::string_view sql) const
{
    return execNow(sql);
}

bool SqliteStorage::execNow(std::string_view sql) const
{
    if (m_db == nullptr)
    {
        return false;
    }
    char* error = nullptr;
    const int rc = sqlite3_exec(m_db, std::string(sql).c_str(), nullptr, nullptr, &error);
    if (rc != SQLITE_OK)
    {
        std::cerr << "SQLite error: " << (error != nullptr ? error : sqlite3_errmsg(m_db)) << '\n';
        sqlite3_free(error);
        return false;
    }
    return true;
}

void SqliteStorage::logError(std::string_view context) const
{
    std::cerr << context << ": " << (m_db != nullptr ? sqlite3_errmsg(m_db) : "database is closed") << '\n';
}

bool SqliteStorage::bindText(sqlite3_stmt* stmt, int index, std::string_view value)
{
    return sqlite3_bind_text(stmt, index, value.data(), static_cast<int>(value.size()), SQLITE_TRANSIENT) == SQLITE_OK;
}

std::string SqliteStorage::columnText(sqlite3_stmt* stmt, int index)
{
    return std::string(columnView(stmt, index));
}

std::string_view SqliteStorage::columnView(sqlite3_stmt* stmt, int index)
{
    const unsigned char* text = sqlite3_column_text(stmt, index);
    const int bytes = sqlite3_column_bytes(stmt, index);
    if (text == nullptr || bytes <= 0)
    {
        return {};
    }
    return {reinterpret_cast<const char*>(text), static_cast<std::size_t>(bytes)};
}
