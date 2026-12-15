#ifndef DATARECORD_H
#define DATARECORD_H

#include <cstdint>
#include <string>
#include <string_view>

struct DataRecord {
    DataRecord() = default;
    DataRecord(std::int64_t ts, std::string_view value) : timestamp(ts), data(value) {}

    std::int64_t timestamp = 0;
    std::string data;
};

#endif // DATARECORD_H 
