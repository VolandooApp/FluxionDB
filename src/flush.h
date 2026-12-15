#ifndef FLUSH_H
#define FLUSH_H

#include <mutex>

#include "collection.h"

using CollectionMap = std::unordered_map<std::string, std::unique_ptr<Collection>>;

// Called by one flush thread, or by shutdown after joining that thread.
void flushCollections(SqliteStorage& storage, CollectionMap& collections, std::mutex& mutex, bool shutdown);

#endif // FLUSH_H
