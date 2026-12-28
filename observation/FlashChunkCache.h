#pragma once

#include "FlashDataItem.h"
#include "PackedFlash.h"
#include "ParameterMap.h"
#include "PersistentStore.h"
#include "Utils.h"
#include <macgyver/AtomicSharedPtr.h>
#include <macgyver/DateTime.h>
#include <spine/Location.h>
#include <timeseries/TimeSeriesInclude.h>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace Fmi
{
class TimeZones;
}  // namespace Fmi

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
class Settings;

// All cached lightning strokes in memory, with optional snapshots on the disk. The queries never
// wait for the updates.

class FlashChunkCache
{
 public:
  FlashChunkCache();

  // See PersistentStore
  void openSnapshot(const std::string& directory, bool quiet);
  void saveSnapshot() { itsStore.saveSnapshot(); }
  void closeSnapshot() { itsStore.closeSnapshot(); }

  // The strokes must include all changes since latestModifiedTime(), or everything if there is no
  // such time. Returns the number of new and changed strokes.
  std::size_t fill(const FlashDataItems& strokes);

  void clean(const Fmi::DateTime& newstarttime);

  bool available(const Fmi::DateTime& starttime,
                 const Fmi::DateTime& endtime,
                 bool fake_cache = false) const
  {
    return itsStore.isAvailable(starttime, endtime, fake_cache);
  }

  TS::TimeSeriesVectorPtr getData(const Settings& settings,
                                  const ParameterMapPtr& parameterMap,
                                  const Fmi::TimeZones& timezones) const;

  FlashCounts getFlashCount(const Fmi::DateTime& starttime,
                            const Fmi::DateTime& endtime,
                            const Spine::TaggedLocationList& locations) const;

  // See Engine::getFlashGeneration
  std::optional<std::uint64_t> latestGeneration(const Fmi::DateTime& starttime,
                                                const Fmi::DateTime& endtime,
                                                double minlon,
                                                double minlat,
                                                double maxlon,
                                                double maxlat) const;

  // Not a date time if everything must be read from the database
  Fmi::DateTime latestModifiedTime() const { return itsStore.latestModifiedTime(); }
  Fmi::DateTime latestTime() const { return itsStore.latestTime(); }

  int maxFlashId() const;
  std::size_t size() const { return itsStore.size(); }

 private:
  // The changes of one update in one time bucket, or older ones combined
  struct Generation
  {
    std::uint64_t id = 0;
    std::uint32_t bucket = 0;
    std::uint32_t mintime = 0;
    std::uint32_t maxtime = 0;
    FlashTraits::Summary box;

    void add(const PackedFlash& stroke);
    void add(const Generation& other);
  };
  using Generations = std::vector<Generation>;

  void addGenerations(const Generations& changes);
  void cleanGenerations(std::uint32_t limit);

  PersistentStore<FlashTraits> itsStore;
  Fmi::AtomicSharedPtr<Generations> itsGenerations;
  std::uint64_t itsLatestGeneration;
  std::mutex itsWriteMutex;  // fill and clean
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
