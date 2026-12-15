#include "collection.h"

#include <algorithm>
#include <cstdio>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <utility>

void appendJsonEscapedUtf8(std::string& out, std::string_view data)
{
    for (unsigned char c : data)
    {
        switch (c)
        {
        case '"':  out.append("\\\""); break;
        case '\\': out.append("\\\\"); break;
        case '\b': out.append("\\b"); break;
        case '\f': out.append("\\f"); break;
        case '\n': out.append("\\n"); break;
        case '\r': out.append("\\r"); break;
        case '\t': out.append("\\t"); break;
        default:
            if (c < 0x20)
            {
                char buf[7];
                std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                out.append(buf, 6);
            }
            else
            {
                out.push_back(static_cast<char>(c));
            }
        }
    }
}

namespace {

bool regexMatches(const std::regex* regex, std::string_view text)
{
    return regex != nullptr && std::regex_search(text.begin(), text.end(), *regex);
}

bool recordPassesPredicates(const DataRecord* record,
                            std::string_view whereText,
                            std::string_view filterText,
                            const std::regex* whereRegex,
                            const std::regex* filterRegex)
{
    const bool hasWhere = whereRegex != nullptr || !whereText.empty();
    const bool hasFilter = filterRegex != nullptr || !filterText.empty();
    if (!hasWhere && !hasFilter)
    {
        return true;
    }

    if (whereRegex != nullptr && !regexMatches(whereRegex, record->data))
    {
        return false;
    }
    if (whereRegex == nullptr && hasWhere && record->data.find(whereText) == std::string::npos)
    {
        return false;
    }
    if (filterRegex != nullptr && regexMatches(filterRegex, record->data))
    {
        return false;
    }
    if (filterRegex == nullptr && hasFilter && record->data.find(filterText) != std::string::npos)
    {
        return false;
    }

    return true;
}

} // namespace

Collection::Collection(std::string name, SqliteStorage* storage)
    : m_name(std::move(name)), m_storage(storage)
{
}

void Collection::insert(std::int64_t timestamp, std::string_view key, std::string_view data)
{
    insertInternal(timestamp, key, data, m_storage != nullptr);
}

void Collection::insertInternal(std::int64_t timestamp, std::string_view key, std::string_view data, bool persistToStorage)
{
    auto record = std::make_unique<DataRecord>();
    record->timestamp = timestamp;
    record->data.assign(data);
    auto it = m_data.try_emplace(std::string(key)).first;
    auto& records = it->second;
    const DataRecord* current = record.get();
    if (records.empty() || timestamp > records.back()->timestamp)
    {
        records.push_back(std::move(record));
    }
    else
    {
        auto pos = std::lower_bound(records.begin(), records.end(), timestamp,
                                    [](const auto& a, std::int64_t b) { return a->timestamp < b; });
        if ((*pos)->timestamp == timestamp)
        {
            auto doc = m_flushing.find(it->first);
            if (doc != m_flushing.end())
            {
                auto pending = doc->second.find(timestamp);
                if (pending != doc->second.end() && !pending->second.submitted)
                {
                    // Keep the row's place in this pass even on frequent overwrites.
                    pending->second.record = current;
                    *pos = std::move(record);
                    return;
                }
                // A submitted snapshot is immutable. Its completion must not
                // acknowledge this newer version, which goes into m_dirty.
                forget(m_flushing, it->first, timestamp, timestamp);
            }
            *pos = std::move(record);
        }
        else
        {
            records.insert(pos, std::move(record));
        }
    }

    if (persistToStorage && !key.empty())
    {
        auto& pending = m_dirty[it->first];
        pending.insert_or_assign(pending.end(), timestamp, PendingRecord{current});
    }
}

DataRecord* Collection::getLatestRecordForDocument(std::string_view key, std::int64_t timestamp)
{
    auto it = m_data.find(std::string(key));
    if (it == m_data.end())
    {
        return nullptr;
    }

    const int index = getLatestRecordIndex(it->second, timestamp);
    return index == -1 ? nullptr : it->second[index].get();
}

DataRecord* Collection::getEarliestRecordForDocument(std::string_view key, std::int64_t timestamp)
{
    auto it = m_data.find(std::string(key));
    if (it == m_data.end())
    {
        return nullptr;
    }

    const int index = getEarliestRecordIndex(it->second, timestamp);
    return index == -1 ? nullptr : it->second[index].get();
}

Collection::RecordMap Collection::getAllRecords(std::int64_t timestamp,
                                                std::string_view key,
                                                std::int64_t from,
                                                const std::regex* keyRegex,
                                                std::string_view where,
                                                std::string_view filter,
                                                const std::regex* whereRegex,
                                                const std::regex* filterRegex)
{
    RecordMap result;
    if (keyRegex != nullptr || key.empty())
    {
        for (const auto& [docKey, records] : m_data)
        {
            if (keyRegex != nullptr && !regexMatches(keyRegex, docKey))
            {
                continue;
            }
            const int index = getLatestRecordIndex(records, timestamp);
            if (index != -1)
            {
                DataRecord* record = records[index].get();
                if ((from == 0 || record->timestamp >= from) &&
                    recordPassesPredicates(record, where, filter, whereRegex, filterRegex))
                {
                    result.emplace(docKey, record);
                }
            }
        }
    }
    else
    {
        auto it = m_data.find(std::string(key));
        if (it == m_data.end())
        {
            return result;
        }
        const int index = getLatestRecordIndex(it->second, timestamp);
        if (index != -1)
        {
            DataRecord* record = it->second[index].get();
            if ((from == 0 || record->timestamp >= from) &&
                recordPassesPredicates(record, where, filter, whereRegex, filterRegex))
            {
                result.emplace(std::string(key), record);
            }
        }
    }
    return result;
}

Collection::SessionMap Collection::getSessionData(std::int64_t from, std::int64_t to)
{
    SessionMap result;
    for (const auto& [key, records] : m_data)
    {
        if (from > to)
        {
            continue;
        }
        const int startIndex = getEarliestRecordIndex(records, from);
        const int endIndex = getLatestRecordIndex(records, to);
        if (startIndex == -1 || endIndex == -1)
        {
            continue;
        }
        auto& target = result[key];
        target.reserve(static_cast<std::size_t>(endIndex - startIndex + 1));
        for (int i = startIndex; i <= endIndex; ++i)
        {
            target.push_back(records[i].get());
        }
    }
    return result;
}

Collection::RecordList Collection::getAllRecordsForDocument(std::string_view key,
                                                            std::int64_t from,
                                                            std::int64_t to,
                                                            bool reverse,
                                                            std::int64_t limit,
                                                            std::string_view where,
                                                            std::string_view filter,
                                                            const std::regex* whereRegex,
                                                            const std::regex* filterRegex)
{
    RecordList result;
    auto it = m_data.find(std::string(key));
    if (it == m_data.end() || from > to)
    {
        return result;
    }

    const int startIndex = getEarliestRecordIndex(it->second, from);
    const int endIndex = getLatestRecordIndex(it->second, to);
    if (startIndex == -1 || endIndex == -1)
    {
        return result;
    }

    const auto appendIfMatches = [&](DataRecord* record) {
        if (recordPassesPredicates(record, where, filter, whereRegex, filterRegex))
        {
            result.push_back(record);
        }
    };

    if (reverse)
    {
        for (int i = endIndex; i >= startIndex; --i)
        {
            appendIfMatches(it->second[i].get());
            if (limit > 0 && static_cast<std::int64_t>(result.size()) >= limit)
            {
                break;
            }
        }
        return result;
    }

    for (int i = startIndex; i <= endIndex; ++i)
    {
        appendIfMatches(it->second[i].get());
        if (limit > 0 && static_cast<std::int64_t>(result.size()) >= limit)
        {
            break;
        }
    }

    return result;
}

void Collection::clearDocument(std::string_view key)
{
    auto it = m_data.find(std::string(key));
    if (it != m_data.end())
    {
        m_dirty.erase(it->first);
        m_flushing.erase(it->first);
        m_data.erase(it);
        std::cerr << "Document deleted from memory " << m_name << ':' << key << '\n';
    }

    if (m_storage != nullptr)
    {
        m_storage->deleteDocument(m_name, key);
    }
}

void Collection::deleteRecord(std::string_view key, std::int64_t ts)
{
    auto it = m_data.find(std::string(key));
    if (it == m_data.end())
    {
        return;
    }
    auto& records = it->second;
    auto vecIt = std::lower_bound(records.begin(), records.end(), ts,
                                  [](const std::unique_ptr<DataRecord>& a, std::int64_t b)
                                  {
                                      return a->timestamp < b;
                                  });
    if (vecIt == records.end() || (*vecIt)->timestamp != ts)
    {
        return;
    }

    forget(m_dirty, it->first, ts, ts);
    forget(m_flushing, it->first, ts, ts);
    records.erase(vecIt);
    if (records.empty())
    {
        m_data.erase(it);
    }
    else if (records.size() * 3 < records.capacity())
    {
        RecordVector compacted;
        compacted.reserve(records.size());
        std::move(records.begin(), records.end(), std::back_inserter(compacted));
        records.swap(compacted);
    }

    if (m_storage != nullptr)
    {
        m_storage->deleteRecord(m_name, key, ts);
    }
}

void Collection::deleteRecordsInRange(std::string_view key, std::int64_t fromTs, std::int64_t toTs)
{
    auto it = m_data.find(std::string(key));
    if (it == m_data.end())
    {
        return;
    }
    auto& records = it->second;
    
    auto beginIt = std::lower_bound(records.begin(), records.end(), fromTs,
                                    [](const std::unique_ptr<DataRecord>& a, std::int64_t b)
                                    {
                                        return a->timestamp < b;
                                    });
    auto endIt = std::upper_bound(records.begin(), records.end(), toTs,
                                  [](std::int64_t b, const std::unique_ptr<DataRecord>& a)
                                  {
                                      return b < a->timestamp;
                                  });

    if (beginIt == records.end() || beginIt >= endIt)
    {
        return;
    }

    forget(m_dirty, it->first, fromTs, toTs);
    forget(m_flushing, it->first, fromTs, toTs);
    records.erase(beginIt, endIt);
    if (records.empty())
    {
        m_data.erase(it);
    }
    else
    {
        records.shrink_to_fit();
    }

    if (m_storage != nullptr)
    {
        m_storage->deleteRecordsInRange(m_name, key, fromTs, toTs);
    }
}

int Collection::getLatestRecordIndex(const RecordVector& records, std::int64_t timestamp) const
{
    if (records.empty())
    {
        return -1;
    }

    auto vecIt = std::upper_bound(records.begin(), records.end(), timestamp,
                                  [](std::int64_t b, const std::unique_ptr<DataRecord>& a)
                                  {
                                      return b < a->timestamp;
                                  });

    if (vecIt == records.begin())
    {
        return records.front()->timestamp > timestamp ? -1 : 0;
    }

    --vecIt;
    return static_cast<int>(vecIt - records.begin());
}

int Collection::getEarliestRecordIndex(const RecordVector& records, std::int64_t timestamp) const
{
    if (records.empty())
    {
        return -1;
    }

    auto vecIt = std::lower_bound(records.begin(), records.end(), timestamp,
                                  [](const std::unique_ptr<DataRecord>& a, std::int64_t b)
                                  {
                                      return a->timestamp < b;
                                  });

    return vecIt == records.end() ? -1 : static_cast<int>(vecIt - records.begin());
}

void Collection::setValueForKey(std::string_view key, std::string_view value)
{
    m_key_value[std::string(key)] = std::string(value);
    if (m_storage != nullptr)
    {
        m_storage->upsertKeyValue(m_name, key, value);
    }
}

std::string Collection::getValueForKey(std::string_view key) const
{
    auto it = m_key_value.find(std::string(key));
    return it == m_key_value.end() ? std::string() : it->second;
}

const std::string* Collection::getValueRefForKey(std::string_view key) const
{
    auto it = m_key_value.find(std::string(key));
    return it == m_key_value.end() ? nullptr : &it->second;
}

void Collection::removeValueForKey(std::string_view key)
{
    m_key_value.erase(std::string(key));
    if (m_storage != nullptr)
    {
        m_storage->removeKeyValue(m_name, key);
    }
}

std::unordered_map<std::string, std::string> Collection::getAllValues(const std::regex* keyRegex) const
{
    std::unordered_map<std::string, std::string> result;
    for (const auto& [key, value] : m_key_value)
    {
        if (keyRegex != nullptr && !regexMatches(keyRegex, key))
        {
            continue;
        }
        result.emplace(key, value);
    }
    return result;
}

void Collection::appendAllValuesAsJson(std::string& out, const std::regex* keyRegex) const
{
    out.push_back('{');
    bool first = true;
    for (const auto& [key, value] : m_key_value)
    {
        if (keyRegex != nullptr && !regexMatches(keyRegex, key))
        {
            continue;
        }
        if (!first)
        {
            out.push_back(',');
        }
        first = false;
        out.push_back('"');
        appendJsonEscapedUtf8(out, key);
        out.append("\":\"");
        appendJsonEscapedUtf8(out, value);
        out.push_back('"');
    }
    out.push_back('}');
}

std::vector<std::string> Collection::getAllKeys() const
{
    std::vector<std::string> result;
    result.reserve(m_key_value.size());
    for (const auto& [key, value] : m_key_value)
    {
        (void)value;
        result.push_back(key);
    }
    return result;
}

void Collection::appendAllKeysAsJsonArray(std::string& out) const
{
    out.push_back('[');
    bool first = true;
    for (const auto& [key, value] : m_key_value)
    {
        (void)value;
        if (!first)
        {
            out.push_back(',');
        }
        first = false;
        out.push_back('"');
        appendJsonEscapedUtf8(out, key);
        out.push_back('"');
    }
    out.push_back(']');
}

void Collection::forget(DirtyIndex& index, const std::string& doc, std::int64_t from, std::int64_t to)
{
    auto it = index.find(doc);
    if (it == index.end())
    {
        return;
    }
    auto& records = it->second;
    if (from == to)
    {
        records.erase(from);
    }
    else
    {
        records.erase(records.lower_bound(from), records.upper_bound(to));
    }
    if (records.empty())
    {
        index.erase(it);
    }
}

bool Collection::startFlushPass()
{
    // A failed transaction leaves its entries here for the next pass.
    if (m_flushing.empty())
    {
        m_flushing.swap(m_dirty);
    }
    else
    {
        m_flushing.merge(m_dirty);
        for (auto& [doc, records] : m_dirty)
        {
            m_flushing.at(doc).merge(records);
        }
        m_dirty.clear();
    }
    return !m_flushing.empty();
}

Collection::FlushBatch Collection::beginFlush(bool shutdown)
{
    if (m_flushing.empty())
    {
        return {};
    }
    constexpr std::size_t batchRows = 4096;
    constexpr std::size_t batchBytes = 4 * 1024 * 1024;
    auto rows = std::make_shared<SqliteStorage::RecordBatch>();
    rows->reserve(std::min(batchRows, m_flushing.begin()->second.size()));
    std::size_t bytes = 0;
    for (auto& [doc, records] : m_flushing)
    {
        for (auto& [ts, pending] : records)
        {
            const auto& data = pending.record->data;
            const auto size = doc.size() + data.size();
            if (rows->size() == batchRows || (!rows->empty() && bytes + size > batchBytes))
            {
                return {rows, m_storage->upsertRecords(m_name, rows, shutdown)};
            }
            rows->push_back({doc, ts, data});
            pending.submitted = true;
            bytes += size;
        }
    }
    return {rows, m_storage->upsertRecords(m_name, rows, shutdown)};
}

void Collection::finishFlush(const FlushBatch& batch, const SqliteStorage::WriteResult& result)
{
    auto rejected = result.rejected.begin();
    for (std::size_t i = 0; i < batch.rows->size(); ++i)
    {
        const auto& row = (*batch.rows)[i];
        const bool retry = rejected != result.rejected.end() && *rejected == i;
        if (retry)
        {
            ++rejected;
        }
        auto doc = m_flushing.find(row.document);
        if (doc == m_flushing.end())
        {
            continue;
        }
        auto& pending = doc->second;
        auto it = pending.find(row.timestamp);
        if (it == pending.end())
        {
            continue; // deleted or overwritten after submission
        }
        if (i >= result.processed)
        {
            it->second.submitted = false;
            continue;
        }
        if (retry)
        {
            // Defer only this row. Do not select it again in the current pass.
            it->second.submitted = false;
            m_dirty[row.document].insert(pending.extract(it));
        }
        else
        {
            pending.erase(it);
        }
        if (pending.empty())
        {
            m_flushing.erase(doc);
        }
    }
}

std::size_t Collection::unpersistedCount() const
{
    std::size_t count = 0;
    for (const auto* index : {&m_dirty, &m_flushing})
    {
        for (const auto& entry : *index)
        {
            count += entry.second.size();
        }
    }
    return count;
}

void Collection::loadFromDisk()
{
    if (!m_storage)
    {
        return;
    }
    m_dirty.clear();
    m_flushing.clear();
    m_data.clear();
    m_key_value.clear();
    if (!m_storage->forEachRecord(m_name, [this](auto doc, auto ts, auto data) {
            insertInternal(ts, doc, data, false);
        }) ||
        !m_storage->forEachKeyValue(m_name, [this](auto key, auto value) {
            m_key_value.emplace(key, value);
        }))
    {
        throw std::runtime_error("Failed to load collection " + m_name);
    }
}
