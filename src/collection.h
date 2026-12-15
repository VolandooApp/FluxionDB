#ifndef COLLECTION_H
#define COLLECTION_H

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <regex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "recordseries.h"
#include "sqlitestorage.h"

void appendJsonEscapedUtf8(std::string& out, std::string_view data);

class Collection {
public:
    using RecordMap = std::unordered_map<std::string, DataRecord*>;
    using RecordList = std::vector<DataRecord*>;
    using SessionMap = std::unordered_map<std::string, std::vector<DataRecord*>>;

    explicit Collection(std::string name, SqliteStorage* storage);

    void insert(std::int64_t timestamp, std::string_view key, std::string_view data);

    // Pointer stability contract for the query methods below:
    // returned DataRecord* / RecordMap / RecordList / SessionMap alias into m_data
    // and are invalidated by any subsequent insert/delete/clear/loadFromDisk on this
    // collection. Callers must consume them before releasing whatever mutex
    // serialises writes (WebSocket::m_mutex today) and must not cache them.
    DataRecord* getLatestRecordForDocument(std::string_view key, std::int64_t timestamp);
    DataRecord* getEarliestRecordForDocument(std::string_view key, std::int64_t timestamp);
    RecordMap getAllRecords(std::int64_t timestamp,
                            std::string_view key,
                            std::int64_t from = 0,
                            const std::regex* keyRegex = nullptr,
                            std::string_view where = {},
                            std::string_view filter = {},
                            const std::regex* whereRegex = nullptr,
                            const std::regex* filterRegex = nullptr);
    RecordList getAllRecordsForDocument(std::string_view key,
                                        std::int64_t from,
                                        std::int64_t to,
                                        bool reverse = false,
                                        std::int64_t limit = 0,
                                        std::string_view where = {},
                                        std::string_view filter = {},
                                        const std::regex* whereRegex = nullptr,
                                        const std::regex* filterRegex = nullptr);
    SessionMap getSessionData(std::int64_t from, std::int64_t to);
    
    void setValueForKey(std::string_view key, std::string_view value);
    std::string getValueForKey(std::string_view key) const;
    const std::string* getValueRefForKey(std::string_view key) const;
    void removeValueForKey(std::string_view key);
    std::unordered_map<std::string, std::string> getAllValues(const std::regex* keyRegex = nullptr) const;
    void appendAllValuesAsJson(std::string& out, const std::regex* keyRegex = nullptr) const;
    std::vector<std::string> getAllKeys() const;
    void appendAllKeysAsJsonArray(std::string& out) const;

    void clearDocument(std::string_view key);
    void deleteRecord(std::string_view key, std::int64_t ts);
    void deleteRecordsInRange(std::string_view key, std::int64_t fromTs, std::int64_t toTs);
    // Submit under the server lock to order writes against deletes. Wait without
    // the lock, then finish under the lock. Only one flush runs at a time.
    struct FlushBatch {
        std::shared_ptr<const SqliteStorage::RecordBatch> rows;
        std::future<SqliteStorage::WriteResult> completion;
    };
    bool startFlushPass();
    FlushBatch beginFlush();
    void finishFlush(const FlushBatch& batch, const SqliteStorage::WriteResult& result);
    std::size_t unpersistedCount() const;
    void loadFromDisk();
    bool isEmpty() const {
        return m_data.empty();
    }

private:
    void insertInternal(std::int64_t timestamp, std::string_view key, std::string_view data, bool persistToStorage);
    bool eraseRecords(std::string_view key, std::int64_t from, std::int64_t to);

    // Look up an existing history without allocating a copy of the document name.
    struct DocumentHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view key) const noexcept
        {
            return std::hash<std::string_view>{}(key);
        }
    };

    std::string m_name;
    std::unordered_map<std::string, RecordSeries, DocumentHash, std::equal_to<>> m_data;
    std::unordered_map<std::string, std::string> m_key_value;
    SqliteStorage* m_storage = nullptr;
    // Series edits can relocate records. Resolve their timestamps under the
    // server lock when constructing the immutable batch sent to the writer.
    enum class PendingState { Waiting, Submitted };
    using DirtyIndex = std::unordered_map<std::string, std::map<std::int64_t, PendingState>>;
    static void forget(DirtyIndex& index, const std::string& doc, std::int64_t from, std::int64_t to);
    DirtyIndex m_dirty;
    DirtyIndex m_flushing;
};

#endif // COLLECTION_H
