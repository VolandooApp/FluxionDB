#ifndef RECORDSERIES_H
#define RECORDSERIES_H

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <variant>
#include <vector>

#include "datarecord.h"

// One document's history, ordered by unique timestamp. Returned pointers and
// spans are borrowed until the next mutation, just like Collection queries.
class RecordSeries {
public:
    bool empty() const;
    // A window inside a gap still overlaps the history's time span.
    bool overlaps(std::int64_t from, std::int64_t to) const;
    // Returns true when replacing a record at the same timestamp.
    bool upsert(std::int64_t timestamp, std::string_view data);
    bool erase(std::int64_t from, std::int64_t to);

    DataRecord* latest(std::int64_t timestamp);
    // Contiguous suffix of the first matching block, for ordered lookups.
    std::span<DataRecord> blockFrom(std::int64_t timestamp);
    std::vector<DataRecord*> select(std::int64_t from, std::int64_t to,
                                    bool reverse = false, std::int64_t limit = 0);

    template <class Visitor>
    void visit(std::int64_t from, std::int64_t to, bool reverse, Visitor visitor)
    {
        auto selected = blocksInRange(from, to);
        while (!selected.empty())
        {
            auto& block = reverse ? selected.back() : selected.front();
            auto rows = rowsInRange(block, from, to);
            if (reverse)
            {
                for (auto it = rows.rbegin(); it != rows.rend(); ++it)
                {
                    if (!visitor(*it)) return;
                }
                selected = selected.first(selected.size() - 1);
            }
            else
            {
                for (auto& row : rows)
                {
                    if (!visitor(row)) return;
                }
                selected = selected.subspan(1);
            }
        }
    }

private:
    static constexpr std::size_t initialBlockSize = 8;
    static constexpr std::size_t blockSize = 128;
    using Block = std::vector<DataRecord>;
    using Blocks = std::vector<Block>;

    // Short histories need only one allocation for the records. Longer ones
    // have a directory of nonempty blocks so edits only move nearby records.
    std::variant<Block, Blocks> m_storage;

    std::span<Block> blocks();
    std::span<Block> blocksInRange(std::int64_t from, std::int64_t to);
    static std::span<DataRecord> rowsInRange(Block& block, std::int64_t from, std::int64_t to);
    static void makeRoom(Block& block);
    Blocks::iterator insertBlock(std::ptrdiff_t index, Block block);
    void compactBlocks(std::ptrdiff_t first, std::ptrdiff_t end);
};

#endif // RECORDSERIES_H
