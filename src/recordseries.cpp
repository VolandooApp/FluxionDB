#include "recordseries.h"

#include <algorithm>
#include <iterator>
#include <utility>

namespace {

constexpr auto beforeTimestamp = [](const DataRecord& row, std::int64_t ts) { return row.timestamp < ts; };
constexpr auto afterTimestamp = [](std::int64_t ts, const DataRecord& row) { return ts < row.timestamp; };
constexpr auto blockBefore = [](const auto& block, std::int64_t ts) { return block.back().timestamp < ts; };
constexpr auto blockAfter = [](std::int64_t ts, const auto& block) { return ts < block.front().timestamp; };

} // namespace

std::span<RecordSeries::Block> RecordSeries::blocks()
{
    if (auto* single = std::get_if<Block>(&m_storage))
    {
        return {single, 1};
    }
    return std::get<Blocks>(m_storage);
}

bool RecordSeries::empty() const
{
    const auto* single = std::get_if<Block>(&m_storage);
    return single && single->empty();
}

bool RecordSeries::overlaps(std::int64_t from, std::int64_t to) const
{
    if (const auto* single = std::get_if<Block>(&m_storage))
    {
        return !single->empty() && single->back().timestamp >= from && single->front().timestamp <= to;
    }
    const auto& pages = std::get<Blocks>(m_storage);
    return pages.back().back().timestamp >= from && pages.front().front().timestamp <= to;
}

void RecordSeries::makeRoom(Block& block)
{
    if (block.size() == block.capacity() && block.size() >= 4)
    {
        // Backfills may grow many blocks at once. Keep their slack small.
        const auto growth = std::max<std::size_t>(2, block.size() / 6);
        block.reserve(std::min(blockSize, block.size() + growth));
    }
}

RecordSeries::Blocks::iterator RecordSeries::insertBlock(std::ptrdiff_t index, Block block)
{
    if (auto* single = std::get_if<Block>(&m_storage))
    {
        Blocks pages;
        pages.reserve(2);
        pages.push_back(std::move(*single));
        m_storage = std::move(pages);
    }
    auto& pages = std::get<Blocks>(m_storage);
    return pages.insert(pages.begin() + index, std::move(block));
}

bool RecordSeries::upsert(std::int64_t timestamp, std::string_view data)
{
    auto pages = blocks();
    auto& last = pages.back();
    if (last.empty() || timestamp > last.back().timestamp)
    {
        if (last.size() < last.capacity() && last.size() < blockSize)
        {
            last.emplace_back(timestamp, data);
        }
        else if (pages.size() == 1 && last.size() < initialBlockSize)
        {
            // The input view may alias a value moved by reserve().
            DataRecord row{timestamp, data};
            makeRoom(last);
            last.push_back(std::move(row));
        }
        else
        {
            // Grow subsequent blocks gradually (3, 4, 5, ... up to 128).
            // Appends no longer reallocate earlier blocks or leave a nearly
            // empty full-sized allocation in every short history.
            Block tail;
            tail.reserve(std::min(blockSize, pages.size() + 2));
            tail.emplace_back(timestamp, data);
            insertBlock(std::ssize(pages), std::move(tail));
        }
        return false;
    }

    DataRecord row{timestamp, data};
    auto page = std::lower_bound(pages.begin(), pages.end(), timestamp, blockBefore);
    auto pos = std::lower_bound(page->begin(), page->end(), timestamp, beforeTimestamp);
    if (pos->timestamp == timestamp)
    {
        // Release the old buffer even when replacing a large value with a small one.
        pos->data.swap(row.data);
        return true;
    }

    const auto index = page - pages.begin();
    const auto offset = pos - page->begin();
    if (offset == 0 && index > 0 && std::prev(page)->size() < blockSize)
    {
        auto& previous = *std::prev(page);
        makeRoom(previous);
        previous.push_back(std::move(row));
    }
    else if (page->size() < blockSize)
    {
        makeRoom(*page);
        page->insert(page->begin() + offset, std::move(row));
    }
    else if (index == 0 && offset == 0)
    {
        Block head;
        head.push_back(std::move(row));
        insertBlock(0, std::move(head));
    }
    else
    {
        // Allocate the new block and directory slot before moving any rows.
        constexpr std::ptrdiff_t mid = blockSize / 2;
        Block extra;
        extra.reserve(mid + 1);
        auto inserted = insertBlock(index + 1, std::move(extra));
        auto& left = *std::prev(inserted);
        auto& right = *inserted;
        std::move(left.begin() + mid, left.end(), std::back_inserter(right));
        left.resize(mid);
        if (offset < mid)
        {
            left.insert(left.begin() + offset, std::move(row));
        }
        else
        {
            right.insert(right.begin() + (offset - mid), std::move(row));
        }
        left.shrink_to_fit();
    }
    return false;
}

DataRecord* RecordSeries::latest(std::int64_t timestamp)
{
    auto pages = blocks();
    if (pages.front().empty() || timestamp < pages.front().front().timestamp)
    {
        return nullptr;
    }
    if (timestamp >= pages.back().back().timestamp)
    {
        return &pages.back().back();
    }
    auto page = std::prev(std::upper_bound(pages.begin(), pages.end(), timestamp, blockAfter));
    return &*std::prev(std::upper_bound(page->begin(), page->end(), timestamp, afterTimestamp));
}

std::span<DataRecord> RecordSeries::blockFrom(std::int64_t timestamp)
{
    auto pages = blocks();
    if (pages.back().empty() || timestamp > pages.back().back().timestamp)
    {
        return {};
    }
    auto page = std::lower_bound(pages.begin(), pages.end(), timestamp, blockBefore);
    auto start = std::lower_bound(page->begin(), page->end(), timestamp, beforeTimestamp);
    return {start, page->end()};
}

std::span<RecordSeries::Block> RecordSeries::blocksInRange(std::int64_t from, std::int64_t to)
{
    if (from > to || !overlaps(from, to))
    {
        return {};
    }
    auto pages = blocks();
    auto start = from <= pages.front().front().timestamp ? pages.begin() :
        std::lower_bound(pages.begin(), pages.end(), from, blockBefore);
    auto end = to >= pages.back().back().timestamp ? pages.end() :
        std::upper_bound(start, pages.end(), to, blockAfter);
    return {start, end};
}

std::span<DataRecord> RecordSeries::rowsInRange(Block& block, std::int64_t from, std::int64_t to)
{
    auto start = from <= block.front().timestamp ? block.begin() :
        std::lower_bound(block.begin(), block.end(), from, beforeTimestamp);
    auto end = to >= block.back().timestamp ? block.end() :
        std::upper_bound(start, block.end(), to, afterTimestamp);
    return {start, end};
}

std::vector<DataRecord*> RecordSeries::select(std::int64_t from, std::int64_t to,
                                              bool reverse, std::int64_t limit)
{
    auto pages = blocksInRange(from, to);
    if (pages.empty())
    {
        return {};
    }

    // Count only as far as the limit. Don't size the allocation from an
    // unchecked client limit, or scan a long series for a short query.
    auto first = rowsInRange(pages.front(), from, to);
    auto last = pages.size() == 1 ? first : rowsInRange(pages.back(), from, to);
    const auto rowsFor = [&](Block& block) -> std::span<DataRecord> {
        if (&block == &pages.front()) return first;
        if (&block == &pages.back()) return last;
        return block;
    };
    std::size_t count = 0;
    for (auto& block : pages)
    {
        count += rowsFor(block).size();
        if (limit > 0 && static_cast<std::int64_t>(count) >= limit)
        {
            count = static_cast<std::size_t>(limit);
            break;
        }
    }

    std::vector<DataRecord*> result(count);
    std::size_t written = 0;
    for (std::size_t i = 0; written < count; ++i)
    {
        auto rows = rowsFor(pages[reverse ? pages.size() - 1 - i : i]);
        const auto take = std::min(rows.size(), count - written);
        for (std::size_t j = 0; j < take; ++j)
        {
            result[written + j] = &rows[reverse ? rows.size() - 1 - j : j];
        }
        written += take;
    }
    return result;
}

void RecordSeries::compactBlocks(std::ptrdiff_t first, std::ptrdiff_t end)
{
    auto* directory = std::get_if<Blocks>(&m_storage);
    if (!directory)
    {
        return;
    }
    auto& pages = *directory;
    pages.erase(pages.begin() + first, pages.begin() + end);
    if (pages.empty())
    {
        m_storage.emplace<Block>();
        return;
    }

    // Only the two blocks bordering the erased range can have shrunk.
    // Coalesce small neighbours to avoid keeping one allocation per survivor.
    auto i = std::max<std::ptrdiff_t>(0, first - 2);
    while (i <= first && i + 1 < std::ssize(pages))
    {
        auto left = pages.begin() + i;
        auto right = std::next(left);
        if (left->size() + right->size() > initialBlockSize)
        {
            ++i;
            continue;
        }
        left->reserve(left->size() + right->size());
        std::move(right->begin(), right->end(), std::back_inserter(*left));
        pages.erase(right);
    }
    if (pages.size() == 1)
    {
        Block single = std::move(pages.front());
        m_storage = std::move(single);
    }
    else if (pages.size() * 3 < pages.capacity())
    {
        pages.shrink_to_fit();
    }
}

bool RecordSeries::erase(std::int64_t from, std::int64_t to)
{
    auto pages = blocksInRange(from, to);
    if (pages.empty())
    {
        return false;
    }

    // Only the two boundary blocks can have survivors. Release erased strings
    // before shifting survivors so short strings cannot inherit large buffers.
    const auto trim = [&](Block& block) {
        auto removed = rowsInRange(block, from, to);
        if (removed.empty())
        {
            return false;
        }
        const auto offset = removed.data() - block.data();
        if (removed.data() + removed.size() != block.data() + block.size())
        {
            for (auto& row : removed)
            {
                std::string{}.swap(row.data);
            }
        }
        auto first = block.begin() + offset;
        block.erase(first, first + std::ssize(removed));
        if (!block.empty() && block.size() * 4 < block.capacity() * 3)
        {
            block.shrink_to_fit();
        }
        return true;
    };

    auto first = pages.data() - blocks().data();
    auto end = first + std::ssize(pages);
    if (!trim(pages.front()))
    {
        return false;
    }
    if (pages.size() > 1)
    {
        trim(pages.back());
    }
    if (!pages.front().empty()) ++first;
    if (pages.size() > 1 && !pages.back().empty()) --end;
    compactBlocks(first, end);
    return true;
}
