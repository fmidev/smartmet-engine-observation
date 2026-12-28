#pragma once

#include "DataItem.h"
#include "PackedObservation.h"
#include "PersistentStore.h"
#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// All cached observations of one table in memory, with optional snapshots on the disk. The queries
// never wait for the updates. See ObservationChunkQuery for reading the data.

class ObservationChunkCache
{
 public:
  explicit ObservationChunkCache(const std::string& label);

  const ObservationStore& store() const { return itsStore; }

  void openSnapshot(const std::string& directory, bool quiet);
  void saveSnapshot() { itsStore.saveSnapshot(); }
  void closeSnapshot() { itsStore.closeSnapshot(); }

  // The items must include all changes since latestModifiedTime(), or everything if there is no
  // such time. Returns the number of new, changed and removed observations.
  std::size_t fill(const DataItems& items);

  void clean(const Fmi::DateTime& newstarttime);

  bool available(const Fmi::DateTime& starttime,
                 const Fmi::DateTime& endtime,
                 bool fake_cache = false) const
  {
    return itsStore.isAvailable(starttime, endtime, fake_cache);
  }

  // Not a date time if everything must be read from the database
  Fmi::DateTime latestModifiedTime() const { return itsStore.latestModifiedTime(); }
  Fmi::DateTime latestTime() const { return itsStore.latestTime(); }

  // The latest modification time of the observations of the producers, or of all if none are given
  Fmi::DateTime latestModifiedTime(const std::set<int>& producers) const;

  std::size_t size() const { return itsStore.size(); }

 private:
  using ModifiedTimes = std::map<std::int32_t, std::uint32_t>;  // producer --> latest modification

  void addModifiedTimes(const ModifiedTimes& times);

  PersistentStore<ObservationTraits> itsStore;
  std::mutex itsWriteMutex;  // fill and clean

  mutable std::mutex itsModifiedMutex;
  ModifiedTimes itsModifiedTimes;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
