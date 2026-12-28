#include "MemoryCache.h"
#include "CacheInfoItem.h"
#include "DatabaseDriverInfo.h"
#include "Keywords.h"
#include "ObservationChunkQuery.h"
#include "Settings.h"
#include "StationInfo.h"
#include "Utils.h"
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <set>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
std::set<int> parse_ids(const std::string& list)
{
  std::set<int> ret;
  if (list.empty())
    return ret;
  std::vector<std::string> parts;
  boost::algorithm::split(parts, list, boost::algorithm::is_any_of(","));
  for (const auto& part : parts)
    ret.insert(Fmi::stoi(part));
  return ret;
}

// The producers whose requests are answered from weather_data_qc, as in SpatiaLiteCache
bool uses_weather_data_qc(const Settings& settings)
{
  return settings.stationtype == "road" || settings.stationtype == "foreign";
}

bool has_moving_stations(const Settings& settings)
{
  return settings.stationtype == ICEBUOY_PRODUCER || settings.stationtype == COPERNICUS_PRODUCER;
}
}  // namespace

MemoryCache::MemoryCache(const std::string& name, const EngineParametersPtr& p)
    : DummyCache(name, p),
      itsParameters(p),
      itsObservationCache(OBSERVATION_DATA_TABLE),
      itsWeatherDataQCCache(WEATHER_DATA_QC_TABLE)
{
  try
  {
    for (const auto& table : itsCacheInfo.tables)
    {
      if (table != OBSERVATION_DATA_TABLE && table != WEATHER_DATA_QC_TABLE &&
          table != FLASH_DATA_TABLE)
        throw Fmi::Exception(BCP, "Memory caches do not support this table")
            .addParameter("Table", table);
      itsStatistics[table];
    }

    itsQuiet = (Fmi::stoi(itsCacheInfo.params.at("quiet")) != 0);
    itsSnapshotDirectory = itsCacheInfo.params.at("snapshotDirectory");
    itsSnapshotInterval =
        std::chrono::seconds(Fmi::stoi(itsCacheInfo.params.at("snapshotInterval")));
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creating memory cache failed!").addParameter("Cache", name);
  }
}

MemoryCache::~MemoryCache()
{
  shutdown();
}

bool MemoryCache::hasTable(const std::string& table) const
{
  return itsCacheInfo.tables.count(table) > 0;
}

template <typename Cache>
void MemoryCache::openSnapshot(Cache& cache, const std::string& table) const
{
  // Fake caches are filled with fixed periods at every start
  if (hasTable(table) && !isFakeCache(table))
    cache.openSnapshot(itsSnapshotDirectory + "/" + table, itsQuiet);
}

void MemoryCache::initializeConnectionPool()
{
  std::lock_guard<std::mutex> lock(itsInitMutex);
  if (itsInitialized)
    return;
  itsInitialized = true;

  if (itsSnapshotDirectory.empty())
  {
    Utils::logMessage("[Observation Engine] " + name() +
                          " has no snapshotDirectory, it will be read from the database at start",
                      itsQuiet);
    return;
  }
  openSnapshot(itsObservationCache, OBSERVATION_DATA_TABLE);
  openSnapshot(itsWeatherDataQCCache, WEATHER_DATA_QC_TABLE);
  openSnapshot(itsFlashCache, FLASH_DATA_TABLE);
}

TS::TimeSeriesVectorPtr MemoryCache::observationValues(
    const Settings& settings,
    const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
    AdditionalTimestepOption timestepOption) const
{
  const bool qc = uses_weather_data_qc(settings);
  if (has_moving_stations(settings) ||
      !hasTable(qc ? WEATHER_DATA_QC_TABLE : OBSERVATION_DATA_TABLE))
    throw Fmi::Exception(BCP, "The producer is not in the memory cache");

  const auto info = itsParameters->stationInfo.load();
  const auto stations = Utils::removeDuplicateStations(info->findFmisidStations(
      settings.taggedFMISIDs, settings.stationgroups, settings.starttime, settings.endtime));
  if (stations.empty())
    return std::make_shared<TS::TimeSeriesVector>();

  const ObservationChunkQuery query(itsParameters->parameterMap, timestepOption);
  if (qc)
    return query.getWeatherDataQCData(
        itsWeatherDataQCCache.store(), stations, settings, *info, timeSeriesOptions, itsTimeZones);
  return query.getObservationData(
      itsObservationCache.store(), stations, settings, *info, timeSeriesOptions, itsTimeZones);
}

TS::TimeSeriesVectorPtr MemoryCache::valuesFromCache(Settings& settings)
{
  try
  {
    if (settings.stationtype == FLASH_PRODUCER)
      return itsFlashCache.getData(settings, itsParameters->parameterMap, itsTimeZones);

    TS::TimeSeriesGeneratorOptions options;
    options.startTime = settings.starttime;
    options.endTime = settings.endtime;
    options.timeStep = settings.timestep;
    options.startTimeUTC = false;
    options.endTimeUTC = false;
    return observationValues(settings, options, AdditionalTimestepOption::JustRequestedTimesteps);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(
        BCP, "Getting values from cache for stationtype '" + settings.stationtype + "' failed!");
  }
}

TS::TimeSeriesVectorPtr MemoryCache::valuesFromCache(
    Settings& settings, const TS::TimeSeriesGeneratorOptions& timeSeriesOptions)
{
  try
  {
    if (settings.stationtype == FLASH_PRODUCER)
      return itsFlashCache.getData(settings, itsParameters->parameterMap, itsTimeZones);
    return observationValues(
        settings, timeSeriesOptions, AdditionalTimestepOption::RequestedAndDataTimesteps);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(
        BCP, "Getting values from cache for stationtype '" + settings.stationtype + "' failed!");
  }
}

// The tables which are not in this cache are never filled, and hence not available
bool MemoryCache::dataAvailableInCache(const Settings& settings) const
{
  const auto& t1 = settings.starttime;
  const auto& t2 = settings.endtime;
  if (settings.stationtype == FLASH_PRODUCER)
    return flashIntervalIsCached(t1, t2);
  if (has_moving_stations(settings))
    return false;
  if (uses_weather_data_qc(settings))
    return countAvailable(
        WEATHER_DATA_QC_TABLE,
        itsWeatherDataQCCache.available(t1, t2, isFakeCache(WEATHER_DATA_QC_TABLE)));
  if (settings.useCommonQueryMethod)
    return countAvailable(
        OBSERVATION_DATA_TABLE,
        itsObservationCache.available(t1, t2, isFakeCache(OBSERVATION_DATA_TABLE)));
  return false;
}

bool MemoryCache::flashIntervalIsCached(const Fmi::DateTime& starttime,
                                        const Fmi::DateTime& endtime) const
{
  return countAvailable(FLASH_DATA_TABLE,
                        itsFlashCache.available(starttime, endtime, isFakeCache(FLASH_DATA_TABLE)));
}

bool MemoryCache::countAvailable(const std::string& table, bool available) const
{
  std::lock_guard<std::mutex> lock(itsStatisticsMutex);
  auto& statistics = itsStatistics[table];
  if (available)
    ++statistics.hits;
  else
    ++statistics.misses;
  return available;
}

void MemoryCache::countInserts(const std::string& table, std::size_t count) const
{
  std::lock_guard<std::mutex> lock(itsStatisticsMutex);
  itsStatistics[table].inserts += count;
}

FlashCounts MemoryCache::getFlashCount(const Fmi::DateTime& starttime,
                                       const Fmi::DateTime& endtime,
                                       const Spine::TaggedLocationList& locations) const
{
  return itsFlashCache.getFlashCount(starttime, endtime, locations);
}

std::optional<std::uint64_t> MemoryCache::getFlashGeneration(const Fmi::DateTime& starttime,
                                                             const Fmi::DateTime& endtime,
                                                             double minlon,
                                                             double minlat,
                                                             double maxlon,
                                                             double maxlat) const
{
  return itsFlashCache.latestGeneration(starttime, endtime, minlon, minlat, maxlon, maxlat);
}

Fmi::DateTime MemoryCache::getLatestFlashModifiedTime() const
{
  return itsFlashCache.latestModifiedTime();
}

Fmi::DateTime MemoryCache::getLatestFlashTime() const
{
  return itsFlashCache.latestTime();
}

std::size_t MemoryCache::fillFlashDataCache(const FlashDataItems& flashCacheData) const
{
  const auto count = itsFlashCache.fill(flashCacheData);
  countInserts(FLASH_DATA_TABLE, count);
  return count;
}

void MemoryCache::cleanFlashDataCache(const Fmi::TimeDuration& timetokeep,
                                      const Fmi::TimeDuration& /* timetokeep_memory */) const
{
  cleanAndSave(itsFlashCache, FLASH_DATA_TABLE, timetokeep);
}

Fmi::DateTime MemoryCache::getLatestObservationModifiedTime() const
{
  return itsObservationCache.latestModifiedTime();
}

Fmi::DateTime MemoryCache::getLatestObservationTime() const
{
  return itsObservationCache.latestTime();
}

std::size_t MemoryCache::fillDataCache(const DataItems& cacheData) const
{
  const auto count = itsObservationCache.fill(cacheData);
  countInserts(OBSERVATION_DATA_TABLE, count);
  return count;
}

void MemoryCache::cleanDataCache(const Fmi::TimeDuration& timetokeep,
                                 const Fmi::TimeDuration& /* timetokeep_memory */) const
{
  cleanAndSave(itsObservationCache, OBSERVATION_DATA_TABLE, timetokeep);
}

Fmi::DateTime MemoryCache::getLatestWeatherDataQCModifiedTime() const
{
  return itsWeatherDataQCCache.latestModifiedTime();
}

Fmi::DateTime MemoryCache::getLatestWeatherDataQCTime() const
{
  return itsWeatherDataQCCache.latestTime();
}

std::size_t MemoryCache::fillWeatherDataQCCache(const DataItems& cacheData) const
{
  const auto count = itsWeatherDataQCCache.fill(cacheData);
  countInserts(WEATHER_DATA_QC_TABLE, count);
  return count;
}

void MemoryCache::cleanWeatherDataQCCache(const Fmi::TimeDuration& timetokeep,
                                          const Fmi::TimeDuration& /* timetokeep_memory */) const
{
  cleanAndSave(itsWeatherDataQCCache, WEATHER_DATA_QC_TABLE, timetokeep);
}

// The caches are cleaned at the end of every update, hence the snapshots are also saved here
template <typename Cache>
void MemoryCache::cleanAndSave(Cache& cache,
                               const std::string& table,
                               const Fmi::TimeDuration& timetokeep) const
{
  if (isFakeCache(table))
    return;
  cache.clean(Fmi::SecondClock::universal_time() - timetokeep);

  // An empty cache is not saved. The first real contents are, without waiting.
  if (cache.latestModifiedTime().is_not_a_date_time())
    return;
  {
    std::lock_guard<std::mutex> lock(itsSaveMutex);
    const auto now = Clock::now();
    const auto last = itsLastSaves.find(table);
    if (last != itsLastSaves.end() && now - last->second < itsSnapshotInterval)
      return;
    itsLastSaves[table] = now;
  }
  cache.saveSnapshot();
}

int MemoryCache::getMaxFlashId() const
{
  return itsFlashCache.maxFlashId();
}

Fmi::DateTime MemoryCache::getLatestDataUpdateTime(const std::string& tablename,
                                                   const Fmi::DateTime& starttime,
                                                   const std::string& producer_ids,
                                                   const std::string& /* measurand_ids */) const
{
  Fmi::DateTime modified = Fmi::DateTime::NOT_A_DATE_TIME;
  if (tablename == OBSERVATION_DATA_TABLE)
    modified = itsObservationCache.latestModifiedTime(parse_ids(producer_ids));
  else if (tablename == WEATHER_DATA_QC_TABLE)
    modified = itsWeatherDataQCCache.latestModifiedTime({});
  else if (tablename == FLASH_DATA_TABLE)
    modified = itsFlashCache.latestModifiedTime();

  if (modified.is_not_a_date_time() || modified < starttime)
    return Fmi::DateTime::NOT_A_DATE_TIME;
  return modified;
}

Fmi::Cache::CacheStatistics MemoryCache::getCacheStats() const
{
  std::lock_guard<std::mutex> lock(itsStatisticsMutex);
  auto ret = itsStatistics;
  for (auto& item : ret)
  {
    if (item.first == OBSERVATION_DATA_TABLE)
      item.second.size = itsObservationCache.size();
    else if (item.first == WEATHER_DATA_QC_TABLE)
      item.second.size = itsWeatherDataQCCache.size();
    else
      item.second.size = itsFlashCache.size();
  }
  return ret;
}

void MemoryCache::shutdown()
{
  const auto close = [](auto& cache)
  {
    cache.saveSnapshot();
    cache.closeSnapshot();
  };
  close(itsObservationCache);
  close(itsWeatherDataQCCache);
  close(itsFlashCache);
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
