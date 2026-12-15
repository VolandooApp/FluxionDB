#ifndef SQLITESTORAGE_H
#define SQLITESTORAGE_H

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <span>
#include <sqlite3.h>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

class SqliteStorage
{
public:
    struct StoredRecord
    {
        std::string document;
        std::int64_t timestamp = 0;
        std::string data;
    };

    struct WriteResult {
        int code = SQLITE_ERROR;
        // The processed prefix contains committed rows and isolated rejections.
        // On a transaction failure the remaining suffix must stay pending.
        std::size_t processed = 0;
        std::vector<std::size_t> rejected;

        bool ok() const { return code == SQLITE_OK; }
        std::size_t written() const { return processed - rejected.size(); }
    };

    using RecordBatch = std::vector<StoredRecord>;
    using RecordVisitor = std::function<void(std::string_view, std::int64_t, std::string_view)>;
    using KeyValueVisitor = std::function<void(std::string_view, std::string_view)>;

    struct ApiKeyRow
    {
        std::string key;
        std::string scope;
        bool deletable = false;
    };

    explicit SqliteStorage(std::size_t maxJobs = 4096, std::size_t maxBytes = 16 * 1024 * 1024);
    ~SqliteStorage();

    bool initialize(std::string_view dataFolder);
    void shutdown();
    bool isOpen() const;

    std::vector<std::string> collections() const;
    // Views refer to SQLite's current row and expire when the visitor returns.
    bool forEachRecord(std::string_view collection, const RecordVisitor& visit) const;
    bool forEachKeyValue(std::string_view collection, const KeyValueVisitor& visit) const;

    std::future<WriteResult> upsertRecords(std::string_view collection, std::shared_ptr<const RecordBatch> rows);
    bool deleteRecord(std::string_view collection, std::string_view document, std::int64_t timestamp);
    bool deleteRecordsInRange(std::string_view collection, std::string_view document, std::int64_t fromTs, std::int64_t toTs);
    bool deleteDocument(std::string_view collection, std::string_view document);
    bool deleteCollection(std::string_view collection);
    bool upsertKeyValue(std::string_view collection, std::string_view key, std::string_view value);
    bool removeKeyValue(std::string_view collection, std::string_view key);

    bool upsertApiKey(std::string_view key, std::string_view scope, bool deletable);
    bool deleteApiKey(std::string_view key);
    std::vector<ApiKeyRow> fetchApiKeys() const;
    bool checkpointWal(bool truncate);

    struct QueueStats {
        std::size_t jobs;
        std::size_t bytes;
        std::size_t waits;
    };
    QueueStats queueStats();

private:
    friend struct StorageTestAccess;

    struct WriteJob {
        std::function<WriteResult()> operation;
        std::unique_ptr<std::promise<WriteResult>> completion;
        std::size_t bytes;
    };

    bool ensureSchema();
    bool exec(std::string_view sql) const;
    bool enqueueWrite(std::function<bool()> operation, bool waitForCompletion, std::size_t bytes = 0);
    bool submitWrite(std::function<WriteResult()> operation, std::size_t bytes,
                     std::unique_ptr<std::promise<WriteResult>> completion);
    void startWriteThread();
    void stopWriteThread();
    void writeLoop();
    void runDeletes(const std::vector<WriteJob>& jobs);
    void logError(std::string_view context) const;

    enum class WritePhase { Setup, Row, Reset, Commit };
    struct RangeResult {
        int code;
        WritePhase phase;
    };
    WriteResult upsertRecordsNow(std::string_view collection, const RecordBatch& rows);
    RangeResult writeRecordRange(std::string_view collection, std::span<const StoredRecord> rows);
    bool deleteRecordNow(std::string_view collection, std::string_view document, std::int64_t timestamp);
    bool deleteRecordsInRangeNow(std::string_view collection, std::string_view document, std::int64_t fromTs, std::int64_t toTs);
    bool deleteDocumentNow(std::string_view collection, std::string_view document);
    bool deleteCollectionNow(std::string_view collection);
    bool upsertKeyValueNow(std::string_view collection, std::string_view key, std::string_view value);
    bool removeKeyValueNow(std::string_view collection, std::string_view key);
    bool upsertApiKeyNow(std::string_view key, std::string_view scope, bool deletable);
    bool deleteApiKeyNow(std::string_view key);
    bool execNow(std::string_view sql) const;
    bool checkpointWalNow(bool truncate);

    static bool bindText(sqlite3_stmt* stmt, int index, std::string_view value);
    static std::string_view columnView(sqlite3_stmt* stmt, int index);
    static std::string columnText(sqlite3_stmt* stmt, int index);

    sqlite3* m_db = nullptr;
    std::string m_dbFilePath;
    std::thread m_writeThread;
    const std::size_t m_maxJobs;
    const std::size_t m_maxBytes;
    std::size_t m_queuedBytes = 0;
    std::size_t m_queueWaits = 0;
    std::deque<WriteJob> m_writeQueue;
    std::mutex m_writeMutex;
    std::condition_variable m_writeCv;
    std::condition_variable m_spaceCv;
    bool m_writeStopping = false;
    bool m_acceptingWrites = false;
};

#endif // SQLITESTORAGE_H
