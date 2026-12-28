#include "ObservationChunkCache.h"
#include "PackedFlash.h"
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <algorithm>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
constexpr std::uint32_t chunk_length = 3 * 3600;

// The first update after an empty start may have tens of millions of rows
constexpr std::size_t max_block_size = 1000000;

PackedObservation pack(const DataItem& item)
{
  PackedObservation row{};
  row.value = item.data_value.value_or(std::numeric_limits<double>::quiet_NaN());
  row.data_time = to_store_time(item.data_time);
  row.modified_last = to_store_time(item.modified_last);
  row.measurand_id = item.measurand_id;
  row.producer_id = item.producer_id;
  row.sensor_no = to_int16(item.sensor_no);
  row.measurand_no = to_int16(item.measurand_no);
  row.data_quality = to_int16(item.data_quality);
  row.data_source = to_int16(item.data_source);
  return row;
}

void add_time(std::map<std::int32_t, std::uint32_t>& times,
              std::int32_t producer,
              std::uint32_t modified_last)
{
  auto& latest = times[producer];
  latest = std::max(latest, modified_last);
}
}  // namespace

ObservationChunkCache::ObservationChunkCache(const std::string& label)
    : itsStore(chunk_length, label)
{
}

void ObservationChunkCache::openSnapshot(const std::string& directory, bool quiet)
{
  itsStore.openSnapshot(directory, quiet);

  ModifiedTimes times;
  const auto state = itsStore.state();
  for (const auto& partition : state->partitions)
    for (const auto& chunk : *partition.second)
      for (const auto& row : chunk->rows)
        add_time(times, row.producer_id, row.modified_last);
  addModifiedTimes(times);
}

void ObservationChunkCache::addModifiedTimes(const ModifiedTimes& times)
{
  // A time in the future would hide all later changes of the producer
  const auto now = store_time_now();
  std::lock_guard<std::mutex> lock(itsModifiedMutex);
  for (const auto& item : times)
    add_time(itsModifiedTimes, item.first, std::min(item.second, now));
}

std::size_t ObservationChunkCache::fill(const DataItems& items)
{
  try
  {
    std::lock_guard<std::mutex> lock(itsWriteMutex);

    // Everything was read if some data was missing, see PersistentStore::latestModifiedTime
    const bool complete = !items.empty() && !itsStore.missing().empty();

    std::size_t count = 0;
    std::size_t ignored = 0;
    std::uint32_t mark = 0;
    std::vector<ObservationStore::Item> block;
    block.reserve(std::min(items.size(), max_block_size));

    for (std::size_t i = 0; i < items.size(); i++)
    {
      const auto& item = items[i];
      mark = std::max(mark, to_store_time(item.modified_last));
      try
      {
        block.push_back({item.fmisid, pack(item)});
      }
      catch (const std::range_error& e)
      {
        // One bad observation must not stop the updates
        if (ignored++ == 0)
          itsStore.log("observation ignored, fmisid " + Fmi::to_string(item.fmisid) +
                           " measurand_id " + Fmi::to_string(item.measurand_id) + ": " + e.what(),
                       false);
      }

      // The mark promises that all changes until it are included, so it is given last
      const bool last = (i + 1 == items.size());
      if (last || block.size() >= max_block_size)
      {
        ModifiedTimes times;
        const auto stats = itsStore.fill(std::move(block),
                                         last ? std::optional<std::uint32_t>(mark) : std::nullopt,
                                         [&times](const PackedObservation& row)
                                         { add_time(times, row.producer_id, row.modified_last); });
        addModifiedTimes(times);
        count += stats.changed_rows;
        block = {};
      }
    }
    if (ignored > 1)
      itsStore.log(Fmi::to_string(ignored) + " observations ignored", false);
    if (complete)
      itsStore.complete(0, max_store_time);
    return count;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Filling the observation cache failed!");
  }
}

void ObservationChunkCache::clean(const Fmi::DateTime& newstarttime)
{
  std::lock_guard<std::mutex> lock(itsWriteMutex);
  itsStore.clean(to_store_time(newstarttime));
}

Fmi::DateTime ObservationChunkCache::latestModifiedTime(const std::set<int>& producers) const
{
  std::lock_guard<std::mutex> lock(itsModifiedMutex);
  std::uint32_t latest = 0;
  for (const auto& item : itsModifiedTimes)
    if (producers.empty() || producers.count(item.first) > 0)
      latest = std::max(latest, item.second);
  return latest == 0 ? Fmi::DateTime(Fmi::DateTime::NOT_A_DATE_TIME) : from_store_time(latest);
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
