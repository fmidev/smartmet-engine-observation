#pragma once

#include "DBQueryUtils.h"
#include "DummyCache.h"
#include "EngineParameters.h"
#include "FlashChunkCache.h"
#include "ObservationChunkCache.h"
#include <macgyver/CacheStats.h>
#include <macgyver/TimeZones.h>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// A cache which keeps all its data in memory, and saves it regularly to the disk so that it needs
// to read only the latest changes from the database after a restart. An alternative to
// SpatiaLiteCache, selected with the cache name prefix "memory_". Supports the observation_data,
// weather_data_qc and flash_data tables, the methods for the others are inherited from DummyCache
// and not used.
//
// The producers with moving stations (icebuoy, copernicus) are never available from here: most of
// the locations arrive days late, and only the database has the correct ones.

class MemoryCache : public DummyCache
{
 public:
  MemoryCache(const std::string& name, const EngineParametersPtr& p);
  ~MemoryCache() override;

  MemoryCache() = delete;
  MemoryCache(const MemoryCache& other) = delete;
  MemoryCache(MemoryCache&& other) = delete;
  MemoryCache& operator=(const MemoryCache& other) = delete;
  MemoryCache& operator=(MemoryCache&& other) = delete;

  void initializeConnectionPool() override;

  TS::TimeSeriesVectorPtr valuesFromCache(Settings& settings) override;
  TS::TimeSeriesVectorPtr valuesFromCache(
      Settings& settings, const TS::TimeSeriesGeneratorOptions& timeSeriesOptions) override;

  bool dataAvailableInCache(const Settings& settings) const override;
  bool flashIntervalIsCached(const Fmi::DateTime& starttime,
                             const Fmi::DateTime& endtime) const override;
  FlashCounts getFlashCount(const Fmi::DateTime& starttime,
                            const Fmi::DateTime& endtime,
                            const Spine::TaggedLocationList& locations) const override;
  std::optional<std::uint64_t> getFlashGeneration(const Fmi::DateTime& starttime,
                                                  const Fmi::DateTime& endtime,
                                                  double minlon,
                                                  double minlat,
                                                  double maxlon,
                                                  double maxlat) const override;
  Fmi::DateTime getLatestFlashModifiedTime() const override;
  Fmi::DateTime getLatestFlashTime() const override;
  std::size_t fillFlashDataCache(const FlashDataItems& flashCacheData) const override;
  void cleanFlashDataCache(const Fmi::TimeDuration& timetokeep,
                           const Fmi::TimeDuration& timetokeep_memory) const override;
  int getMaxFlashId() const override;

  Fmi::DateTime getLatestObservationModifiedTime() const override;
  Fmi::DateTime getLatestObservationTime() const override;
  std::size_t fillDataCache(const DataItems& cacheData) const override;
  void cleanDataCache(const Fmi::TimeDuration& timetokeep,
                      const Fmi::TimeDuration& timetokeep_memory) const override;

  Fmi::DateTime getLatestWeatherDataQCTime() const override;
  Fmi::DateTime getLatestWeatherDataQCModifiedTime() const override;
  std::size_t fillWeatherDataQCCache(const DataItems& cacheData) const override;
  void cleanWeatherDataQCCache(const Fmi::TimeDuration& timetokeep,
                               const Fmi::TimeDuration& timetokeep_memory) const override;

  Fmi::DateTime getLatestDataUpdateTime(const std::string& tablename,
                                        const Fmi::DateTime& starttime,
                                        const std::string& producer_ids,
                                        const std::string& measurand_ids) const override;

  Fmi::Cache::CacheStatistics getCacheStats() const override;

  void shutdown() final;

 private:
  using Clock = std::chrono::steady_clock;

  TS::TimeSeriesVectorPtr observationValues(const Settings& settings,
                                            const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
                                            AdditionalTimestepOption timestepOption) const;

  bool hasTable(const std::string& table) const;
  bool countAvailable(const std::string& table, bool available) const;
  void countInserts(const std::string& table, std::size_t count) const;

  template <typename Cache>
  void openSnapshot(Cache& cache, const std::string& table) const;
  template <typename Cache>
  void cleanAndSave(Cache& cache,
                    const std::string& table,
                    const Fmi::TimeDuration& timetokeep) const;

  EngineParametersPtr itsParameters;
  Fmi::TimeZones itsTimeZones;
  bool itsQuiet = false;
  std::string itsSnapshotDirectory;  // no snapshots if empty
  std::chrono::seconds itsSnapshotInterval{0};

  std::mutex itsInitMutex;  // several drivers may initialize the same cache
  bool itsInitialized = false;

  // The methods which update caches are const in the interface
  mutable FlashChunkCache itsFlashCache;
  mutable ObservationChunkCache itsObservationCache;
  mutable ObservationChunkCache itsWeatherDataQCCache;

  mutable std::mutex itsSaveMutex;
  mutable std::map<std::string, Clock::time_point> itsLastSaves;  // table --> time

  mutable std::mutex itsStatisticsMutex;
  mutable Fmi::Cache::CacheStatistics itsStatistics;  // for the tables
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
