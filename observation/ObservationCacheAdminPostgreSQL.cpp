#include "ObservationCacheAdminPostgreSQL.h"
#include "DatabaseDriverParameters.h"
#include "EngineParameters.h"
#include "ExternalAndMobileProducerId.h"
#include "FmiIoTStation.h"
#include "MobileExternalDataItem.h"
#include "ObservationCache.h"
#include "PostgreSQLDriverParameters.h"
#include "PostgreSQLObsDB.h"
#include "PostgreSQLObsDBConnectionPool.h"
#include "StationInfo.h"
#include "Utils.h"
#include <engines/geonames/Engine.h>
#include <macgyver/AtomicSharedPtr.h>
#include <macgyver/Exception.h>
#include <spine/Location.h>
#include <spine/Reactor.h>
#include <spine/Station.h>
#include <iostream>
#include <map>
#include <optional>
#include <utility>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
using namespace Utils;

ObservationCacheAdminPostgreSQL::ObservationCacheAdminPostgreSQL(
    const PostgreSQLDriverParameters& p,
    const std::unique_ptr<PostgreSQLObsDBConnectionPool>& pcp,
    Geonames::Engine* geonames,
    std::atomic<bool>& conn_ok,
    bool timer)
    : ObservationCacheAdminBase(p, geonames, conn_ok, timer), itsPostgreSQLConnectionPool(pcp)
{
}

void ObservationCacheAdminPostgreSQL::readObservationCacheData(
    DataItems& cacheData,
    const Fmi::TimePeriod& dataPeriod,
    const std::string& fmisid,
    const std::string& measurandId,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readCacheDataFromPostgreSQL(cacheData, dataPeriod, fmisid, measurandId, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readFlashCacheData(
    std::vector<FlashDataItem>& cacheData,
    const Fmi::TimePeriod& dataPeriod,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readFlashCacheDataFromPostgreSQL(cacheData, dataPeriod, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readWeatherDataQCCacheData(
    DataItems& cacheData,
    const Fmi::TimePeriod& dataPeriod,
    const std::string& fmisid,
    const std::string& measurandId,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readWeatherDataQCCacheDataFromPostgreSQL(
      cacheData, dataPeriod, fmisid, measurandId, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readMovingStationsCacheData(
    std::vector<MovingLocationItem>& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readMovingStationsCacheDataFromPostgreSQL(
      cacheData, startTime, lastModifiedTime, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readObservationCacheData(
    DataItems& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readCacheDataFromPostgreSQL(cacheData, startTime, lastModifiedTime, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readMagnetometerCacheData(
    std::vector<MagnetometerDataItem>& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readMagnetometerCacheDataFromPostgreSQL(cacheData, startTime, lastModifiedTime, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readFlashCacheData(
    std::vector<FlashDataItem>& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& lastStrokeTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readFlashCacheDataFromPostgreSQL(
      cacheData, startTime, lastStrokeTime, lastModifiedTime, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readWeatherDataQCCacheData(
    DataItems& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readWeatherDataQCCacheDataFromPostgreSQL(
      cacheData, startTime, lastModifiedTime, itsTimeZones);
}

void ObservationCacheAdminPostgreSQL::readMobileCacheData(
    const std::string& producer,
    std::vector<MobileExternalDataItem>& cacheData,
    const Fmi::DateTime& lastTime,
    const Fmi::DateTime& lastCreatedTime,
    const Fmi::TimeZones& timeZones) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->readMobileCacheDataFromPostgreSQL(producer, cacheData, lastTime, lastCreatedTime, timeZones);
  if ((producer == FMI_IOT_PRODUCER) || (producer == TAPSI_QC_PRODUCER))
  {
    const auto& p = static_cast<const PostgreSQLDriverParameters&>(itsParameters);

    // Add station location info
    for (auto& item : cacheData)
    {
      if (!item.station_code)
        continue;

      if (p.fmiIoTStations->isActive(*item.station_code, item.data_time))
      {
        const FmiIoTStation& s = p.fmiIoTStations->getStation(*item.station_code, item.data_time);
        item.longitude = s.longitude;
        item.latitude = s.latitude;
        if (s.elevation >= 0.0)
          item.altitude = s.elevation;
      }
    }
  }
}

void ObservationCacheAdminPostgreSQL::loadStations(const std::string& serializedStationsFile)
{
  try
  {
    // We have no PostgreSQL connections, we cannot update
    // The caller retries a failed load
    if (!itsConnectionsOK)
      throw Fmi::Exception(BCP, "Cannot load stations, no connection to PostgreSQL");

    if (Spine::Reactor::isShuttingDown())
      return;

    std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
    const std::string place = "Helsinki";
    const std::string lang = "fi";
    Spine::LocationPtr loc = itsGeonames->nameSearch(place, lang);

    // Perhaps the point of above is to make sure the engine is available?
    // Moved the log message downwards accordingly.

    logMessage(
        "[PostgreSQLDatabaseDriver] Loading stations from " + itsParameters.driverName + "...",
        itsParameters.quiet);

    auto newStationInfo = std::make_shared<StationInfo>();
    newStationInfo->setCandidateCacheSize(itsParameters.params->nearestStationsCacheSize);

    // Get all the stations
    db->getStations(newStationInfo->stations, itsParameters.params->disableNonfreeStations);

    for (Spine::Station& station : newStationInfo->stations)
    {
      if (Spine::Reactor::isShuttingDown())
        return;

      if (station.type == "AWS" || station.type == "SYNOP" || station.type == "CLIM" ||
          station.type == "AVI")
      {
        station.isFmi = true;
      }
      else if (station.type == "MAREO")
      {
        station.isMareograph = true;
      }
      else if (station.type == "BUOY")
      {
        station.isBuoy = true;
      }
      else if (station.type == "RWS" || station.type == "EXTRWS" || station.type == "EXTRWYWS")
      {
        station.isRoad = true;
      }
      else if (station.type == "EXTWATER")
      {
        station.isSyke = true;
      }
      else if (station.type == "EXTSYNOP")
      {
        station.isForeign = true;
      }

      if (Spine::Reactor::isShuttingDown())
        throw Fmi::Exception(
            BCP, "PostgreSQLDatabaseDriver: Aborting station preload due to shutdown request");
    }

    addInfoToStations(newStationInfo->stations, "");

    // Serialize stations to disk and swap the contents into itsParameters.params->stationInfo

    logMessage("[PostgreSQLDatabaseDriver] Serializing stations...", itsParameters.quiet);
    newStationInfo->serialize(serializedStationsFile);

    itsParameters.params->stationInfo.store(newStationInfo);

    logMessage("[PostgreSQLDatabaseDriver] Loading stations done.", itsParameters.quiet);
  }
  catch (...)
  {
    // The caller logs the error and retries
    throw Fmi::Exception::Trace(BCP, "Loading stations failed!");
  }
}

namespace
{
// Clamp the cache end times into the cache window [now - duration, now]. If the cache is
// empty, or stale because the server was down longer than the cache duration and the cache
// could not be cleaned, the update must start from the beginning of the window instead of
// the stale cache end. Otherwise we would read a possibly huge amount of data from the
// database only to delete it again from the cache immediately. The Oracle driver does the same.
std::pair<Fmi::DateTime, Fmi::DateTime> clampToCacheWindow(Fmi::DateTime last_time,
                                                           Fmi::DateTime last_modified_time,
                                                           int cacheDurationHours)
{
  const auto now = Fmi::SecondClock::universal_time();
  const auto min_last_time = now - Fmi::Hours(cacheDurationHours);

  if (last_time.is_not_a_date_time() || last_time < min_last_time)
    last_time = min_last_time;
  else if (last_time > now)
    last_time = now;

  if (last_modified_time.is_not_a_date_time())
    last_modified_time = last_time;
  else if (last_modified_time < min_last_time)
    last_modified_time = min_last_time;
  else if (last_modified_time > now)
    last_modified_time = now;

  return {last_time, last_modified_time};
}
}  // namespace

std::pair<Fmi::DateTime, Fmi::DateTime> ObservationCacheAdminPostgreSQL::getLatestWeatherDataQCTime(
    const std::shared_ptr<ObservationCache>& cache) const
{
  return clampToCacheWindow(cache->getLatestWeatherDataQCTime(),
                            cache->getLatestWeatherDataQCModifiedTime(),
                            itsParameters.extCacheDuration);
}

std::pair<Fmi::DateTime, Fmi::DateTime> ObservationCacheAdminPostgreSQL::getLatestObservationTime(
    const std::shared_ptr<ObservationCache>& cache) const
{
  return clampToCacheWindow(cache->getLatestObservationTime(),
                            cache->getLatestObservationModifiedTime(),
                            itsParameters.finCacheDuration);
}

std::map<std::string, Fmi::DateTime> ObservationCacheAdminPostgreSQL::getLatestFlashTime(
    const std::shared_ptr<ObservationCache>& cache) const
{
  std::map<std::string, Fmi::DateTime> ret;

  auto min_last_time =
      (Fmi::SecondClock::universal_time() - Fmi::Hours(itsParameters.flashCacheDuration));

  auto [last_time, last_modified_time] = clampToCacheWindow(cache->getLatestFlashTime(),
                                                            cache->getLatestFlashModifiedTime(),
                                                            itsParameters.flashCacheDuration);

  ret["start_time"] = min_last_time;
  ret["last_stroke_time"] = last_time;
  ret["last_modified_time"] = last_modified_time;

  return ret;
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
