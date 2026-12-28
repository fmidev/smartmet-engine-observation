#include "ComparisonCache.h"
#include "CacheInfoItem.h"
#include "DatabaseDriverInfo.h"
#include "Keywords.h"
#include "Settings.h"
#include "Utils.h"
#include <fmt/format.h>
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <algorithm>
#include <cmath>
#include <utility>
#include <variant>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
constexpr auto log_interval = std::chrono::seconds(10);
constexpr auto summary_interval = std::chrono::hours(1);

double milliseconds(std::chrono::steady_clock::duration duration)
{
  return std::chrono::duration<double, std::milli>(duration).count();
}

std::string value_string(const TS::Value& value)
{
  if (const auto* i = std::get_if<int>(&value))
    return fmt::format("{}", *i);
  if (const auto* d = std::get_if<double>(&value))
    return fmt::format("{:.17g}", *d);
  if (const auto* s = std::get_if<std::string>(&value))
    return "'" + *s + "'";
  if (std::holds_alternative<TS::None>(value))
    return "none";
  return fmt::format("(type {})", value.index());
}

// NaN values are equal here
bool same_value(const TS::Value& a, const TS::Value& b)
{
  const auto* x = std::get_if<double>(&a);
  const auto* y = std::get_if<double>(&b);
  if (x != nullptr && y != nullptr && std::isnan(*x) && std::isnan(*y))
    return true;
  return a == b;
}

// The rows as sorted texts, if all columns with data have the same length
std::vector<std::string> sorted_rows(const TS::TimeSeriesVector& columns)
{
  std::size_t n = 0;
  for (const auto& column : columns)
    n = std::max(n, column.size());
  std::vector<std::string> rows(n);
  for (const auto& column : columns)
  {
    if (column.empty())
      continue;
    if (column.size() != n)
      return {};
    for (std::size_t i = 0; i < n; i++)
      rows[i] +=
          Fmi::to_iso_string(column[i].time.utc_time()) + "=" + value_string(column[i].value) + " ";
  }
  std::sort(rows.begin(), rows.end());
  return rows;
}

std::string find_difference(const TS::TimeSeriesVector& reference,
                            const TS::TimeSeriesVector& candidate)
{
  if (reference.size() != candidate.size())
    return fmt::format("{} columns, expected {}", candidate.size(), reference.size());
  for (std::size_t i = 0; i < reference.size(); i++)
  {
    const auto& a = reference[i];
    const auto& b = candidate[i];
    if (a.size() != b.size())
      return fmt::format("column {} has {} values, expected {}", i, b.size(), a.size());
    for (std::size_t j = 0; j < a.size(); j++)
      if (a[j].time != b[j].time || !same_value(a[j].value, b[j].value))
        return fmt::format("column {} row {} is {} {}, expected {} {}",
                           i,
                           j,
                           Fmi::to_iso_string(b[j].time.utc_time()),
                           value_string(b[j].value),
                           Fmi::to_iso_string(a[j].time.utc_time()),
                           value_string(a[j].value));
  }
  return {};
}

std::string describe(const Spine::TaggedLocationList& locations)
{
  std::string ret;
  for (const auto& tloc : locations)
  {
    if (tloc.loc->type == Spine::Location::BoundingBox)
      ret += " box " + tloc.loc->name;
    else
      ret += fmt::format(" {},{}:{}", tloc.loc->longitude, tloc.loc->latitude, tloc.loc->radius);
  }
  return ret;
}

// Enough for repeating the request
std::string describe(const Settings& settings)
{
  auto ret = fmt::format("{} {}-{} timestep {}",
                         settings.stationtype,
                         Fmi::to_iso_string(settings.starttime),
                         Fmi::to_iso_string(settings.endtime),
                         settings.timestep);
  for (const auto& item : settings.boundingBox)
    ret += fmt::format(" {}={}", item.first, item.second);
  ret += describe(settings.taggedLocations);

  const std::size_t max_stations = 10;
  if (!settings.taggedFMISIDs.empty())
    ret += fmt::format(" {} stations:", settings.taggedFMISIDs.size());
  std::size_t n = 0;
  for (const auto& station : settings.taggedFMISIDs)
    if (n++ < max_stations)
      ret += fmt::format(" {}", station.fmisid);

  ret += " parameters:";
  for (const auto& parameter : settings.parameters)
    ret += " " + parameter.name();
  return ret;
}

// The update must read everything if either of the caches needs it
Fmi::DateTime earlier(const Fmi::DateTime& a, const Fmi::DateTime& b)
{
  if (a.is_not_a_date_time() || b.is_not_a_date_time())
    return Fmi::DateTime::NOT_A_DATE_TIME;
  return std::min(a, b);
}
}  // namespace

std::string result_difference(const TS::TimeSeriesVectorPtr& reference,
                              const TS::TimeSeriesVectorPtr& candidate)
{
  static const TS::TimeSeriesVector no_columns;
  const auto& a = (reference ? *reference : no_columns);
  const auto& b = (candidate ? *candidate : no_columns);
  const auto difference = find_difference(a, b);
  if (difference.empty() || a.size() != b.size())
    return difference;
  const auto rows = sorted_rows(a);
  if (!rows.empty() && rows == sorted_rows(b))
    return {};
  return difference;
}

ComparisonCache::ComparisonCache(std::shared_ptr<ObservationCache> reference,
                                 std::shared_ptr<ObservationCache> candidate,
                                 const EngineParametersPtr& p)
    : DummyCache(reference->name(), p),
      itsReference(std::move(reference)),
      itsCandidate(std::move(candidate))
{
}

void ComparisonCache::initializeConnectionPool()
{
  itsReference->initializeConnectionPool();
  itsCandidate->initializeConnectionPool();
}

void ComparisonCache::initializeCaches(int finCacheDuration,
                                       int finMemoryCacheDuration,
                                       int extCacheDuration,
                                       int extMemoryCacheDuration,
                                       int flashCacheDuration,
                                       int flashMemoryCacheDuration)
{
  for (const auto& cache : {itsReference, itsCandidate})
    cache->initializeCaches(finCacheDuration,
                            finMemoryCacheDuration,
                            extCacheDuration,
                            extMemoryCacheDuration,
                            flashCacheDuration,
                            flashMemoryCacheDuration);
}

TS::TimeSeriesVectorPtr ComparisonCache::valuesFromCache(Settings& settings)
{
  return compareValues(
      settings, [](ObservationCache& cache, Settings& s) { return cache.valuesFromCache(s); });
}

TS::TimeSeriesVectorPtr ComparisonCache::valuesFromCache(
    Settings& settings, const TS::TimeSeriesGeneratorOptions& timeSeriesOptions)
{
  return compareValues(settings,
                       [&](ObservationCache& cache, Settings& s)
                       { return cache.valuesFromCache(s, timeSeriesOptions); });
}

TS::TimeSeriesVectorPtr ComparisonCache::compareValues(Settings& settings, const Query& query) const
{
  // MemoryCache never has the producers with moving stations
  if (itsCandidateFailed || settings.stationtype == ICEBUOY_PRODUCER ||
      settings.stationtype == COPERNICUS_PRODUCER)
    return query(*itsReference, settings);

  Settings copy = settings;  // the query may modify the settings
  const auto updates = updateCount();
  const auto start = Clock::now();
  auto result = query(*itsReference, settings);
  const auto time = milliseconds(Clock::now() - start);
  const auto request = describe(copy);
  compare(
      request,
      updates,
      time,
      [&]() { return itsCandidate->dataAvailableInCache(copy); },
      [&]()
      {
        const auto candidate = query(*itsCandidate, copy);
        return result_difference(result, candidate);
      });
  return result;
}

std::optional<std::uint64_t> ComparisonCache::updateCount() const
{
  const auto finished = itsFinishedUpdates.load();
  if (itsStartedUpdates.load() != finished)
    return {};
  return finished;
}

// Never throws: problems of the candidate must not disturb the requests
void ComparisonCache::compare(const std::string& request,
                              const std::optional<std::uint64_t>& updates,
                              double reference_ms,
                              const std::function<bool()>& available,
                              const std::function<std::string()>& difference) const
{
  std::string problem;
  bool has_data = true;
  const auto start = Clock::now();
  try
  {
    has_data = available();
    problem = (has_data ? difference() : "the interval is not available");
  }
  catch (const std::exception& e)
  {
    problem = std::string("exception ") + e.what();
  }
  catch (...)
  {
    problem = "unknown exception";
  }
  const auto candidate_ms = milliseconds(Clock::now() - start);

  // The results are comparable only if neither cache was changed meanwhile
  const bool updated =
      (!updates || itsStartedUpdates.load() != *updates || itsCandidateFailed.load());
  {
    std::lock_guard<std::mutex> lock(itsMutex);
    if (updated)
    {
      ++itsStatistics.skipped;
      return;
    }
    if (!has_data)
      ++itsStatistics.unavailable;
    else
    {
      ++itsStatistics.compared;
      itsStatistics.reference_ms += reference_ms;
      itsStatistics.candidate_ms += candidate_ms;
      if (!problem.empty())
        ++itsStatistics.different;
    }
  }
  if (!problem.empty())
    logDifference(request, problem);
}

void ComparisonCache::logDifference(const std::string& request, const std::string& difference) const
{
  std::size_t unlogged = 0;
  {
    std::lock_guard<std::mutex> lock(itsMutex);
    const auto now = Clock::now();
    if (itsLogTime != Clock::time_point() && now - itsLogTime < log_interval)
    {
      ++itsUnlogged;
      return;
    }
    itsLogTime = now;
    std::swap(unlogged, itsUnlogged);
  }
  auto message = fmt::format("[Observation Engine] {} differs from {}: {}, request: {}",
                             itsCandidate->name(),
                             itsReference->name(),
                             difference,
                             request);
  if (unlogged > 0)
    message += fmt::format(" ({} other differences not logged)", unlogged);
  Utils::logMessage(message, false);
}

void ComparisonCache::logSummary() const
{
  {
    std::lock_guard<std::mutex> lock(itsMutex);
    const auto now = Clock::now();
    if (now - itsSummaryTime < summary_interval)
      return;
    itsSummaryTime = now;
  }
  const auto s = statistics();
  if (s.candidate_failed)
    Utils::logMessage(fmt::format("[Observation Engine] {} is not compared with {} before the next "
                                  "restart, since updating it failed",
                                  itsCandidate->name(),
                                  itsReference->name()),
                      false);
  const auto n = std::max<std::size_t>(s.compared, 1);
  Utils::logMessage(
      fmt::format(
          "[Observation Engine] Comparison of {} with {}: {} requests, {} different, {} not "
          "available, {} skipped because of updates, average times {:.3f} and {:.3f} ms",
          itsCandidate->name(),
          itsReference->name(),
          s.compared,
          s.different,
          s.unavailable,
          s.skipped,
          s.candidate_ms / n,
          s.reference_ms / n),
      false);
}

ComparisonCache::Statistics ComparisonCache::statistics() const
{
  std::lock_guard<std::mutex> lock(itsMutex);
  auto ret = itsStatistics;
  ret.candidate_failed = itsCandidateFailed;
  return ret;
}

void ComparisonCache::candidateFailed(const std::string& reason) const
{
  if (itsCandidateFailed.exchange(true))
    return;
  Utils::logMessage(fmt::format("[Observation Engine] Updating {} failed, it is not compared with "
                                "{} before the next restart: {}",
                                itsCandidate->name(),
                                itsReference->name(),
                                reason),
                    false);
}

// Errors of the reference are thrown as without the comparison. The candidate then misses the
// update too, and the next one is read starting from the earlier modification time.
std::size_t ComparisonCache::updateBoth(const Operation& operation) const
{
  const Update update(*this);
  const auto count = operation(*itsReference);
  if (itsCandidateFailed)
    return count;
  try
  {
    operation(*itsCandidate);
  }
  catch (const std::exception& e)
  {
    candidateFailed(e.what());
  }
  catch (...)
  {
    candidateFailed("unknown exception");
  }
  return count;
}

Fmi::DateTime ComparisonCache::earlierTime(const TimeGetter& getter) const
{
  const auto reference = getter(*itsReference);
  if (itsCandidateFailed)
    return reference;
  try
  {
    return earlier(reference, getter(*itsCandidate));
  }
  catch (const std::exception& e)
  {
    candidateFailed(e.what());
  }
  catch (...)
  {
    candidateFailed("unknown exception");
  }
  return reference;
}

bool ComparisonCache::dataAvailableInCache(const Settings& settings) const
{
  return itsReference->dataAvailableInCache(settings);
}

bool ComparisonCache::flashIntervalIsCached(const Fmi::DateTime& starttime,
                                            const Fmi::DateTime& endtime) const
{
  return itsReference->flashIntervalIsCached(starttime, endtime);
}

FlashCounts ComparisonCache::getFlashCount(const Fmi::DateTime& starttime,
                                           const Fmi::DateTime& endtime,
                                           const Spine::TaggedLocationList& locations) const
{
  const auto updates = updateCount();
  const auto start = Clock::now();
  const auto a = itsReference->getFlashCount(starttime, endtime, locations);
  const auto time = milliseconds(Clock::now() - start);
  if (itsCandidateFailed)
    return a;
  compare(
      fmt::format("flash count {}-{}{}",
                  Fmi::to_iso_string(starttime),
                  Fmi::to_iso_string(endtime),
                  describe(locations)),
      updates,
      time,
      [&]() { return itsCandidate->flashIntervalIsCached(starttime, endtime); },
      [&]() -> std::string
      {
        const auto b = itsCandidate->getFlashCount(starttime, endtime, locations);
        if (a.flashcount == b.flashcount && a.strokecount == b.strokecount &&
            a.iccount == b.iccount)
          return {};
        return fmt::format("counts {} {} {}, expected {} {} {}",
                           b.flashcount,
                           b.strokecount,
                           b.iccount,
                           a.flashcount,
                           a.strokecount,
                           a.iccount);
      });
  return a;
}

// The answers come from the reference, and hence also their fingerprints
std::optional<std::uint64_t> ComparisonCache::getFlashGeneration(const Fmi::DateTime& starttime,
                                                                 const Fmi::DateTime& endtime,
                                                                 double minlon,
                                                                 double minlat,
                                                                 double maxlon,
                                                                 double maxlat) const
{
  return itsReference->getFlashGeneration(starttime, endtime, minlon, minlat, maxlon, maxlat);
}

Fmi::DateTime ComparisonCache::getLatestFlashModifiedTime() const
{
  return earlierTime([](const ObservationCache& cache)
                     { return cache.getLatestFlashModifiedTime(); });
}

Fmi::DateTime ComparisonCache::getLatestFlashTime() const
{
  return earlierTime([](const ObservationCache& cache) { return cache.getLatestFlashTime(); });
}

std::size_t ComparisonCache::fillFlashDataCache(const FlashDataItems& flashCacheData) const
{
  return updateBoth([&](ObservationCache& cache)
                    { return cache.fillFlashDataCache(flashCacheData); });
}

void ComparisonCache::cleanFlashDataCache(const Fmi::TimeDuration& timetokeep,
                                          const Fmi::TimeDuration& timetokeep_memory) const
{
  updateBoth(
      [&](ObservationCache& cache)
      {
        cache.cleanFlashDataCache(timetokeep, timetokeep_memory);
        return std::size_t(0);
      });
  logSummary();
}

Fmi::DateTime ComparisonCache::getLatestObservationModifiedTime() const
{
  return earlierTime([](const ObservationCache& cache)
                     { return cache.getLatestObservationModifiedTime(); });
}

Fmi::DateTime ComparisonCache::getLatestObservationTime() const
{
  return earlierTime([](const ObservationCache& cache)
                     { return cache.getLatestObservationTime(); });
}

std::size_t ComparisonCache::fillDataCache(const DataItems& cacheData) const
{
  return updateBoth([&](ObservationCache& cache) { return cache.fillDataCache(cacheData); });
}

std::size_t ComparisonCache::fillMovingLocationsCache(const MovingLocationItems& cacheData) const
{
  return updateBoth([&](ObservationCache& cache)
                    { return cache.fillMovingLocationsCache(cacheData); });
}

void ComparisonCache::cleanDataCache(const Fmi::TimeDuration& timetokeep,
                                     const Fmi::TimeDuration& timetokeep_memory) const
{
  updateBoth(
      [&](ObservationCache& cache)
      {
        cache.cleanDataCache(timetokeep, timetokeep_memory);
        return std::size_t(0);
      });
  logSummary();
}

Fmi::DateTime ComparisonCache::getLatestWeatherDataQCTime() const
{
  return earlierTime([](const ObservationCache& cache)
                     { return cache.getLatestWeatherDataQCTime(); });
}

Fmi::DateTime ComparisonCache::getLatestWeatherDataQCModifiedTime() const
{
  return earlierTime([](const ObservationCache& cache)
                     { return cache.getLatestWeatherDataQCModifiedTime(); });
}

std::size_t ComparisonCache::fillWeatherDataQCCache(const DataItems& cacheData) const
{
  return updateBoth([&](ObservationCache& cache)
                    { return cache.fillWeatherDataQCCache(cacheData); });
}

void ComparisonCache::cleanWeatherDataQCCache(const Fmi::TimeDuration& timetokeep,
                                              const Fmi::TimeDuration& timetokeep_memory) const
{
  updateBoth(
      [&](ObservationCache& cache)
      {
        cache.cleanWeatherDataQCCache(timetokeep, timetokeep_memory);
        return std::size_t(0);
      });
  logSummary();
}

void ComparisonCache::getMovingStations(Spine::Stations& stations,
                                        const Settings& settings,
                                        const std::string& wkt) const
{
  itsReference->getMovingStations(stations, settings, wkt);
}

std::set<int> ComparisonCache::stationsWithObservations(const std::vector<int>& fmisids,
                                                        const std::string& measurand_ids,
                                                        const Fmi::DateTime& starttime,
                                                        const Fmi::DateTime& endtime,
                                                        const std::string& tablename) const
{
  return itsReference->stationsWithObservations(
      fmisids, measurand_ids, starttime, endtime, tablename);
}

Fmi::DateTime ComparisonCache::getLatestDataUpdateTime(const std::string& tablename,
                                                       const Fmi::DateTime& starttime,
                                                       const std::string& producer_ids,
                                                       const std::string& measurand_ids) const
{
  return itsReference->getLatestDataUpdateTime(tablename, starttime, producer_ids, measurand_ids);
}

void ComparisonCache::shutdown()
{
  itsReference->shutdown();
  itsCandidate->shutdown();
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
