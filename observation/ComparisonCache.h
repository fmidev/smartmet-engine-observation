#pragma once

#include "DummyCache.h"
#include "EngineParameters.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// Validates a new cache implementation in a running server. The reference cache answers all
// requests. Both caches are updated with the same data, the requests are repeated with the
// candidate, and the differences are logged. Works for the tables supported by MemoryCache.
//
// The candidate must not disturb the reference. If updating the candidate fails, it may lack data
// and is not used any more before the next restart.
//
// The name of this cache is the name of the reference.

class ComparisonCache : public DummyCache
{
 public:
  ComparisonCache(std::shared_ptr<ObservationCache> reference,
                  std::shared_ptr<ObservationCache> candidate,
                  const EngineParametersPtr& p);

  void initializeConnectionPool() override;
  bool isReadOnly() const override { return itsReference->isReadOnly(); }
  void initializeCaches(int finCacheDuration,
                        int finMemoryCacheDuration,
                        int extCacheDuration,
                        int extMemoryCacheDuration,
                        int flashCacheDuration,
                        int flashMemoryCacheDuration) override;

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
  int getMaxFlashId() const override { return itsReference->getMaxFlashId(); }

  Fmi::DateTime getLatestObservationModifiedTime() const override;
  Fmi::DateTime getLatestObservationTime() const override;
  std::size_t fillDataCache(const DataItems& cacheData) const override;
  std::size_t fillMovingLocationsCache(const MovingLocationItems& cacheData) const override;
  void cleanDataCache(const Fmi::TimeDuration& timetokeep,
                      const Fmi::TimeDuration& timetokeep_memory) const override;

  Fmi::DateTime getLatestWeatherDataQCTime() const override;
  Fmi::DateTime getLatestWeatherDataQCModifiedTime() const override;
  std::size_t fillWeatherDataQCCache(const DataItems& cacheData) const override;
  void cleanWeatherDataQCCache(const Fmi::TimeDuration& timetokeep,
                               const Fmi::TimeDuration& timetokeep_memory) const override;

  void getMovingStations(Spine::Stations& stations,
                         const Settings& settings,
                         const std::string& wkt) const override;
  std::set<int> stationsWithObservations(const std::vector<int>& fmisids,
                                         const std::string& measurand_ids,
                                         const Fmi::DateTime& starttime,
                                         const Fmi::DateTime& endtime,
                                         const std::string& tablename) const override;

  Fmi::DateTime getLatestDataUpdateTime(const std::string& tablename,
                                        const Fmi::DateTime& starttime,
                                        const std::string& producer_ids,
                                        const std::string& measurand_ids) const override;

  void shutdown() override;

  struct Statistics
  {
    std::size_t compared = 0;
    std::size_t different = 0;
    std::size_t unavailable = 0;  // the candidate does not have the requested interval
    std::size_t skipped = 0;      // the caches were updated during the request
    double reference_ms = 0;      // total times of the compared requests
    double candidate_ms = 0;
    bool candidate_failed = false;  // an update failed, there are no more comparisons
  };
  Statistics statistics() const;

 private:
  using Clock = std::chrono::steady_clock;
  using Query = std::function<TS::TimeSeriesVectorPtr(ObservationCache&, Settings&)>;

  // Marks an update of both caches, during which their contents may differ
  class Update
  {
   public:
    explicit Update(const ComparisonCache& cache) : itsCache(cache)
    {
      ++itsCache.itsStartedUpdates;
    }
    ~Update() { ++itsCache.itsFinishedUpdates; }
    Update(const Update&) = delete;
    Update& operator=(const Update&) = delete;

   private:
    const ComparisonCache& itsCache;
  };

  TS::TimeSeriesVectorPtr compareValues(Settings& settings, const Query& query) const;
  void compare(const std::string& request,
               const std::optional<std::uint64_t>& updates,
               double reference_ms,
               const std::function<bool()>& available,
               const std::function<std::string()>& difference) const;
  // Run the operation for the reference and then for the candidate
  using Operation = std::function<std::size_t(ObservationCache&)>;
  std::size_t updateBoth(const Operation& operation) const;
  using TimeGetter = std::function<Fmi::DateTime(const ObservationCache&)>;
  Fmi::DateTime earlierTime(const TimeGetter& getter) const;
  void candidateFailed(const std::string& reason) const;

  // The number of updates so far, or nothing during an update
  std::optional<std::uint64_t> updateCount() const;

  void logDifference(const std::string& request, const std::string& difference) const;
  void logSummary() const;

  std::shared_ptr<ObservationCache> itsReference;
  std::shared_ptr<ObservationCache> itsCandidate;

  // There are several update threads
  mutable std::atomic<std::uint64_t> itsStartedUpdates{0};
  mutable std::atomic<std::uint64_t> itsFinishedUpdates{0};

  mutable std::atomic<bool> itsCandidateFailed{false};

  mutable std::mutex itsMutex;  // for the rest
  mutable Statistics itsStatistics;
  mutable std::size_t itsUnlogged = 0;
  mutable Clock::time_point itsLogTime;
  mutable Clock::time_point itsSummaryTime = Clock::now();
};

// Describes the first difference of the results, empty if there is none. If the order of
// simultaneous rows is the only difference, there is none.
std::string result_difference(const TS::TimeSeriesVectorPtr& reference,
                              const TS::TimeSeriesVectorPtr& candidate);

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
