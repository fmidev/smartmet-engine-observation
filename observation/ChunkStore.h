// In-memory store of time dependent rows for the observation caches.
//
// partition (station) -> fixed length time buckets -> immutable sorted chunk of rows
//
// An update builds new versions of only the chunks it changes and publishes everything with one
// atomic pointer swap: readers never wait for updates, and see either all or none of an update.
// There must be only one writer (fill, clean, complete, restore) at a time.
//
// Traits:
//   Row                      trivially copyable, no padding, members data_time and modified_last
//   Summary                  add(row) is called for all rows of a chunk
//   key(row)                 unique key as a tuple, data_time must be the first element
//   removed(row)             true if the row means that the earlier value is to be removed
//   type_id                  identifies the row type in snapshot files, change if Row changes

#pragma once

#include <macgyver/AtomicSharedPtr.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
template <typename Traits>
class ChunkStore
{
 public:
  using Row = typename Traits::Row;
  static_assert(std::is_trivially_copyable_v<Row>);

  struct Item
  {
    std::int32_t partition;
    Row row;
  };

  struct Chunk
  {
    std::uint32_t bucket = 0;  // data_time / chunk length
    std::vector<Row> rows;
    typename Traits::Summary summary;
  };
  using ChunkPtr = std::shared_ptr<const Chunk>;
  using Partition = std::vector<ChunkPtr>;  // sorted by bucket
  using PartitionPtr = std::shared_ptr<const Partition>;

  // Everything a reader or a snapshot needs, always consistent
  struct State
  {
    std::map<std::int32_t, PartitionPtr> partitions;
    std::map<std::uint32_t, std::uint64_t> versions;  // of all buckets
    std::set<std::uint32_t> missing;                  // buckets not known to be complete
    std::uint64_t version = 0;                        // latest version given
    std::uint32_t start_time = 0;                     // no complete data before this
    std::optional<std::uint32_t> mark;                // all changes up to this have been read
  };
  using StatePtr = std::shared_ptr<const State>;

  struct FillStats
  {
    std::size_t changed_rows = 0;
    std::size_t copied_rows = 0;
    std::size_t new_chunks = 0;
    std::size_t too_old = 0;
  };

  explicit ChunkStore(std::uint32_t chunk_seconds) : itsChunkSeconds(chunk_seconds)
  {
    if (chunk_seconds == 0)
      throw std::invalid_argument("The chunk length must be positive");
  }

  std::uint32_t chunkSeconds() const { return itsChunkSeconds; }

  StatePtr state() const { return itsState.load(); }

  // Only for restoring a snapshot
  void state(StatePtr new_state) { itsState.store(std::move(new_state)); }

  // Of several versions of a row the one with the latest modified_last wins, then the last one.
  //
  // Give the mark only if ALL changes up to it have been read, typically when the rows were
  // searched by modified_last. Rows searched by data_time may have later modification times than
  // unread changes elsewhere, and must not advance the mark.

  //
  // The callback is called for the old and the new version of each changed row, before the changes
  // are published. The new version may be one which only tells that the value is removed.

  using ChangeCallback = std::function<void(const Row&)>;

  FillStats fill(std::vector<Item> items,
                 std::optional<std::uint32_t> mark = {},
                 const ChangeCallback& changed = {})
  {
    FillStats stats;
    auto next = std::make_shared<State>(*state());
    if (mark)
      next->mark = std::max(*mark, next->mark.value_or(0));
    ++next->version;

    remove_too_old(items, next->start_time, stats);
    std::stable_sort(items.begin(), items.end(), item_less);

    for (auto it = items.begin(); it != items.end();)
    {
      const auto id = it->partition;
      const auto end =
          std::find_if(it, items.end(), [id](const Item& item) { return item.partition != id; });
      auto& partition = next->partitions[id];
      partition = update(partition, it, end, *next, stats, changed);
      it = end;
    }
    state(next);
    return stats;
  }

  // Forget data before the limit. The start time never moves backwards: a longer cache duration
  // does not bring back data which has already been removed.
  void clean(std::uint32_t limit)
  {
    const auto current = state();
    if (limit <= current->start_time)
      return;
    auto next = std::make_shared<State>(*current);
    next->start_time = limit;
    const auto bucket = limit / itsChunkSeconds;
    next->versions.erase(next->versions.begin(), next->versions.lower_bound(bucket));
    next->missing.erase(next->missing.begin(), next->missing.lower_bound(bucket));
    for (auto it = next->partitions.begin(); it != next->partitions.end();)
    {
      const auto& chunks = *it->second;
      const auto pos = lower_bound(chunks, bucket);
      if (pos == chunks.end())
      {
        it = next->partitions.erase(it);
        continue;
      }
      if (pos != chunks.begin())
        it->second = std::make_shared<const Partition>(pos, chunks.end());
      ++it;
    }
    state(next);
  }

  // The closed interval has been read again: the buckets fully inside it are no longer missing
  void complete(std::uint32_t starttime, std::uint32_t endtime)
  {
    auto next = std::make_shared<State>(*state());
    for (auto it = next->missing.begin(); it != next->missing.end();)
    {
      const auto range = interval(*it);
      if (starttime <= range.first && range.second <= endtime)
        it = next->missing.erase(it);
      else
        ++it;
    }
    state(next);
  }

  // The closed intervals which must be read again
  std::vector<std::pair<std::uint32_t, std::uint32_t>> missing() const
  {
    std::vector<std::pair<std::uint32_t, std::uint32_t>> ret;
    const auto current = state();  // not in the loop, which would not keep it alive
    for (const auto bucket : current->missing)
      ret.push_back(interval(bucket));
    return ret;
  }

  // Can a request for the closed interval be answered from here? The end time may be in the future.
  bool available(std::uint32_t starttime, std::uint32_t endtime) const
  {
    const auto current = state();
    if (!current->mark || starttime < current->start_time)
      return false;
    const auto it = current->missing.lower_bound(starttime / itsChunkSeconds);
    return it == current->missing.end() || *it > endtime / itsChunkSeconds;
  }

  // Call function(partition, row) for the rows of the closed interval, ordered by partition as
  // given and then by key. Chunks can be skipped based on their summary.

  template <typename Function, typename ChunkFilter>
  void read(const std::vector<std::int32_t>& partitions,
            std::uint32_t starttime,
            std::uint32_t endtime,
            const Function& function,
            const ChunkFilter& accept_chunk) const
  {
    const auto current = state();
    for (const auto id : partitions)
    {
      const auto it = current->partitions.find(id);
      if (it == current->partitions.end())
        continue;
      const auto& chunks = *it->second;
      const auto last = endtime / itsChunkSeconds;
      for (auto pos = lower_bound(chunks, starttime / itsChunkSeconds);
           pos != chunks.end() && (*pos)->bucket <= last;
           ++pos)
        if (accept_chunk((*pos)->summary))
          read_chunk((*pos)->rows, id, starttime, endtime, function);
    }
  }

  template <typename Function>
  void read(const std::vector<std::int32_t>& partitions,
            std::uint32_t starttime,
            std::uint32_t endtime,
            const Function& function) const
  {
    read(partitions,
         starttime,
         endtime,
         function,
         [](const typename Traits::Summary& /* summary */) { return true; });
  }

  std::size_t size() const
  {
    std::size_t n = 0;
    const auto current = state();
    for (const auto& partition : current->partitions)
      for (const auto& chunk : *partition.second)
        n += chunk->rows.size();
    return n;
  }

  std::size_t chunks() const
  {
    std::size_t n = 0;
    const auto current = state();
    for (const auto& partition : current->partitions)
      n += partition.second->size();
    return n;
  }

  static typename Partition::const_iterator lower_bound(const Partition& chunks,
                                                        std::uint32_t bucket)
  {
    return std::lower_bound(chunks.begin(),
                            chunks.end(),
                            bucket,
                            [](const ChunkPtr& chunk, std::uint32_t b)
                            { return chunk->bucket < b; });
  }

  static ChunkPtr make_chunk(std::uint32_t bucket, std::vector<Row> rows)
  {
    auto chunk = std::make_shared<Chunk>();
    chunk->bucket = bucket;
    chunk->rows = std::move(rows);
    for (const auto& row : chunk->rows)
      chunk->summary.add(row);
    return chunk;
  }

 private:
  using ItemIterator = typename std::vector<Item>::const_iterator;

  static bool item_less(const Item& a, const Item& b)
  {
    if (a.partition != b.partition)
      return a.partition < b.partition;
    const auto ka = Traits::key(a.row);
    const auto kb = Traits::key(b.row);
    if (ka != kb)
      return ka < kb;
    return a.row.modified_last < b.row.modified_last;
  }

  std::pair<std::uint32_t, std::uint32_t> interval(std::uint32_t bucket) const
  {
    const auto start = bucket * itsChunkSeconds;
    return {start, start + (itsChunkSeconds - 1)};
  }

  // Rows of removed buckets would create buckets with only some of the data
  void remove_too_old(std::vector<Item>& items, std::uint32_t start_time, FillStats& stats) const
  {
    const auto first = start_time / itsChunkSeconds;
    const auto end = std::remove_if(items.begin(),
                                    items.end(),
                                    [&](const Item& item)
                                    { return item.row.data_time / itsChunkSeconds < first; });
    stats.too_old = items.end() - end;
    items.erase(end, items.end());
  }

  // Returns the original partition if nothing changes
  PartitionPtr update(const PartitionPtr& original,
                      ItemIterator begin,
                      ItemIterator end,
                      State& next,
                      FillStats& stats,
                      const ChangeCallback& callback) const
  {
    std::shared_ptr<Partition> changed;
    for (auto it = begin; it != end;)
    {
      const auto bucket = it->row.data_time / itsChunkSeconds;
      const auto last = std::find_if(it,
                                     end,
                                     [&](const Item& item)
                                     { return item.row.data_time / itsChunkSeconds != bucket; });

      static const Partition empty;
      const Partition& chunks = (changed ? *changed : (original ? *original : empty));
      const auto pos = lower_bound(chunks, bucket);
      const auto index = pos - chunks.begin();
      const bool found = (pos != chunks.end() && (*pos)->bucket == bucket);

      auto chunk = merge(found ? pos->get() : nullptr, bucket, it, last, stats, callback);
      if (chunk)
      {
        if (!changed)
          changed = std::make_shared<Partition>(chunks);
        if (found)
          (*changed)[index] = chunk;
        else
          changed->insert(changed->begin() + index, chunk);
        next.versions[bucket] = next.version;
      }
      it = last;
    }
    if (changed)
      return changed;
    return original ? original : std::make_shared<const Partition>();
  }

  static typename std::vector<Row>::const_iterator find_row(
      typename std::vector<Row>::const_iterator begin,
      typename std::vector<Row>::const_iterator end,
      const Row& row)
  {
    return std::lower_bound(begin,
                            end,
                            Traits::key(row),
                            [](const Row& r, const auto& key) { return Traits::key(r) < key; });
  }

  // The final versions of the rows which really change something
  static std::vector<Row> find_changes(const std::vector<Row>& rows,
                                       ItemIterator begin,
                                       ItemIterator end)
  {
    std::vector<Row> changes;
    auto pos = rows.begin();
    for (auto it = begin; it != end; ++it)
    {
      const auto& row = it->row;
      const auto next = std::next(it);
      if (next != end && Traits::key(next->row) == Traits::key(row))
        continue;  // a later version follows
      pos = find_row(pos, rows.end(), row);
      const bool found = (pos != rows.end() && Traits::key(*pos) == Traits::key(row));
      if (!found && Traits::removed(row))
        continue;
      if (found &&
          (row.modified_last < pos->modified_last || std::memcmp(&row, &*pos, sizeof(Row)) == 0))
        continue;
      changes.push_back(row);
    }
    return changes;
  }

  // Returns null if nothing changes
  static ChunkPtr merge(const Chunk* old,
                        std::uint32_t bucket,
                        ItemIterator begin,
                        ItemIterator end,
                        FillStats& stats,
                        const ChangeCallback& callback)
  {
    static const std::vector<Row> no_rows;
    const auto& rows = (old != nullptr ? old->rows : no_rows);
    const auto changes = find_changes(rows, begin, end);
    if (changes.empty())
      return {};

    std::vector<Row> merged;
    merged.reserve(rows.size() + changes.size());
    auto pos = rows.begin();
    for (const auto& row : changes)
    {
      const auto next = find_row(pos, rows.end(), row);
      merged.insert(merged.end(), pos, next);
      pos = next;
      if (pos != rows.end() && Traits::key(*pos) == Traits::key(row))
      {
        if (callback)
          callback(*pos);
        ++pos;  // replaced or removed
      }
      if (callback)
        callback(row);
      if (!Traits::removed(row))
        merged.push_back(row);
    }
    merged.insert(merged.end(), pos, rows.end());
    merged.shrink_to_fit();

    stats.changed_rows += changes.size();
    stats.copied_rows += merged.size();
    ++stats.new_chunks;
    return make_chunk(bucket, std::move(merged));
  }

  template <typename Function>
  static void read_chunk(const std::vector<Row>& rows,
                         std::int32_t partition,
                         std::uint32_t starttime,
                         std::uint32_t endtime,
                         const Function& function)
  {
    auto row = std::lower_bound(rows.begin(),
                                rows.end(),
                                starttime,
                                [](const Row& r, std::uint32_t t) { return r.data_time < t; });
    for (; row != rows.end() && row->data_time <= endtime; ++row)
      function(partition, *row);
  }

  std::uint32_t itsChunkSeconds;
  Fmi::AtomicSharedPtr<const State> itsState{std::make_shared<const State>()};
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
