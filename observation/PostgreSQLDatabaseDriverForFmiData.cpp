#include "PostgreSQLDatabaseDriverForFmiData.h"
#include "DBQueryUtils.h"
#include "DatabaseDriverBase.h"
#include "DatabaseDriverInfo.h"
#include "DatabaseStations.h"
#include "Keywords.h"
#include "ObservationCache.h"
#include "ObservationMemoryCache.h"
#include "PostgreSQLDriverParameters.h"
#include "PostgreSQLObsDB.h"
#include "PostgreSQLObsDBConnectionPool.h"
#include "QueryBase.h"
#include "QueryObservablePropertyPostgreSQL.h"
#include "QueryResult.h"
#include "QueryResultBase.h"
#include "Settings.h"
#include "StationtypeConfig.h"
#include "Utils.h"
#include <macgyver/AtomicSharedPtr.h>
#include <macgyver/Cache.h>
#include <macgyver/DateTime.h>
#include <macgyver/Exception.h>
#include <spine/Reactor.h>
#include <timeseries/DataFilter.h>
#include <timeseries/TimeSeriesGeneratorOptions.h>
#include <atomic>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <typeinfo>
#include <utility>
#include <vector>

namespace SmartMet::Spine
{
class ConfigBase;
}  // namespace SmartMet::Spine

// #define MYDEBUG 1

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
void setSettings(const Settings& settings, PostgreSQLObsDB& db)
{
  try
  {
    db.timeZone = settings.timezone;
    db.stationType = settings.stationtype;
    db.maxDistance = settings.maxdistance;
    db.allPlaces = settings.allplaces;
    db.wantedTime = settings.wantedtime;

    Fmi::DateTime startTime = Fmi::SecondClock::universal_time() - Fmi::Hours(24);
    Fmi::DateTime endTime = Fmi::SecondClock::universal_time();
    int timeStep = 1;
    if (!settings.starttime.is_not_a_date_time())
      startTime = settings.starttime;

    if (!settings.endtime.is_not_a_date_time())
      endTime = settings.endtime;

    if (settings.timestep >= 0)
      timeStep = settings.timestep;

    // PostgreSQL SQL is wrong to use timeStep>60 around DST changes
    if (timeStep > 60)
    {
      if (timeStep % 60 == 0)  // try to use 1h steps
        timeStep = 60;
      else
        timeStep = 1;  // strange timestep, use 1 minute to be sure
    }

    db.setTimeInterval(startTime, endTime, timeStep);

    if (!settings.timeformat.empty())
      db.resetTimeFormatter(settings.timeformat);
    else
      db.resetTimeFormatter(db.timeFormat);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}
}  // namespace

PostgreSQLDatabaseDriverForFmiData::PostgreSQLDatabaseDriverForFmiData(const std::string &name,
                                                                       const EngineParametersPtr &p,
                                                                       Spine::ConfigBase &cfg)
    : PostgreSQLDatabaseDriver(name, p, cfg)
{
  Utils::requireDecimalPoint();

  readConfig(cfg);
}

void PostgreSQLDatabaseDriverForFmiData::init(Engine *obsengine)
{
  try
  {
    PostgreSQLDatabaseDriver::init(obsengine);
    /*
itsDatabaseStations.reset(
    new DatabaseStations(itsParameters.params, itsObsEngine->getGeonames()));
    */
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLDatabaseDriverForFmiData::makeQuery(QueryBase *qb)
{
  try
  {
    if (Spine::Reactor::isShuttingDown())
      return;

    if (qb == nullptr)
    {
      std::ostringstream msg;
      msg << "PostgreSQLDatabaseDriverForFmiData::makeQuery : Implementation of '"
          << typeid(qb).name() << "' class is missing.\n";

      Fmi::Exception exception(BCP, "Invalid parameter value!");

      exception.addDetail(msg.str());
      throw exception;
    }

    const std::string sqlStatement = qb->getSQLStatement("postgresql");

    if (sqlStatement.empty())
    {
      std::ostringstream msg;
      msg << "PostgreSQLDatabaseDriverForFmiData::makeQuery : SQL statement of '"
          << typeid(*qb).name() << "' class is empty.\n";

      Fmi::Exception exception(BCP, "Invalid parameter value!");
      exception.addDetail(msg.str());
      throw exception;
    }

    std::shared_ptr<QueryResultBase> result = qb->getQueryResultContainer();

    // Try cache first
    std::optional<std::shared_ptr<QueryResultBase>> cacheResult =
        itsParameters.params->queryResultBaseCache.find(sqlStatement);
    if (cacheResult)
    {
      if (result->set(*cacheResult))
        return;
    }

    if (result == nullptr)
    {
      std::ostringstream msg;
      msg << "PostgreSQLDatabaseDriverForFmiData::makeQuery : Result container of '"
          << typeid(*qb).name() << "' class not found.\n";

      Fmi::Exception exception(BCP, "Invalid parameter value!");
      exception.addDetail(msg.str());
      throw exception;
    }

    try
    {
      std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
      db->get(sqlStatement, result, itsTimeZones);

      if (not cacheResult)
      {
        itsParameters.params->queryResultBaseCache.insert(sqlStatement, result);
      }
    }
    catch (...)
    {
      Fmi::Exception exception(BCP, "Database query failed!");
      throw exception;
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

TS::TimeSeriesVectorPtr PostgreSQLDatabaseDriverForFmiData::values(Settings &settings)
{
  if (Spine::Reactor::isShuttingDown())
    return nullptr;

  parameterSanityCheck(
      settings.stationtype, settings.parameters, *itsParameters.params->parameterMap);
  updateProducers(itsParameters.params, settings);
  settings.useCommonQueryMethod =
      itsParameters.params->stationtypeConfig.getUseCommonQueryMethod(settings.stationtype);

  if (!settings.dataFilter.exist("data_quality"))
  {
    auto& dataQualityFilters = itsParameters.params->dataQualityFilters;
    auto it = dataQualityFilters.find(settings.stationtype);
    if (it != dataQualityFilters.end())
      settings.dataFilter.setDataFilter("data_quality", it->second);
  }

  // Try first from cache and on failure (Fmi::Exception::) get from
  // database.
  try
  {
    // Get all data from Cache database if all requirements below apply:
    // 1) stationtype is cached
    // 2) we have the requested time interval in cache
    // 3) stations are available in Cache
    // However, if PostgreSQL connection pool is full, use Cache even if we have
    // no recent data in there
    if (settings.useDataCache)
    {
      auto cache = resolveCache(settings.stationtype, itsParameters.params);

      if (cache && cache->dataAvailableInCache(settings))
      {
        return cache->valuesFromCache(settings);
      }
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading data from cache failed!");
  }

  /*  FROM THIS POINT ONWARDS DATA IS REQUESTED FROM ORIGINAL DATABASE */

  try
  {
    TS::TimeSeriesVectorPtr ret = std::make_shared<TS::TimeSeriesVector>();

    // Database query prevented
    if (settings.preventDatabaseQuery)
      return ret;

    if (!itsConnectionsOK)
    {
      std::cerr << "[PostgreSQLDatabaseDriverForFmiData] values(): No connections to PostgreSQL "
                   "database!"
                << '\n';
      return ret;
    }

    TS::TimeSeriesGeneratorOptions timeSeriesOptions;
    timeSeriesOptions.startTime = settings.starttime;
    timeSeriesOptions.endTime = settings.endtime;
    timeSeriesOptions.timeStep = settings.timestep;
    timeSeriesOptions.startTimeUTC = false;
    timeSeriesOptions.endTimeUTC = false;

    //    std::shared_ptr<PostgreSQLObsDB> db =
    std::shared_ptr<PostgreSQLObsDB> db =
        itsPostgreSQLConnectionPool->getConnection(settings.debug_options);
    setSettings(settings, *db);
    db->setAdditionalTimestepOption(AdditionalTimestepOption::JustRequestedTimesteps);

    std::string tablename = DatabaseDriverBase::resolveDatabaseTableName(
        settings.stationtype, itsParameters.params->stationtypeConfig);

    auto info = itsParameters.params->stationInfo.load();

    Spine::Stations stations;
    // Return empty data if no stations found, except for flash
    if (tablename != FLASH_DATA_TABLE &&
        (settings.stationtype != ICEBUOY_PRODUCER && settings.stationtype != COPERNICUS_PRODUCER))
    {
      getStations(stations, settings);
      if (stations.empty())
        return ret;
    }
    std::unique_ptr<ObservationMemoryCache> dummy;

    if (tablename == OBSERVATION_DATA_TABLE)
    {
      // If producer == icebuoy or extship ->
      if (settings.stationtype == ICEBUOY_PRODUCER || settings.stationtype == COPERNICUS_PRODUCER)
        return db->getObservationDataForMovingStations(settings, timeSeriesOptions, itsTimeZones);

      return db->getObservationData(
          stations, settings, *info, timeSeriesOptions, itsTimeZones, dummy);
    }
    if (tablename == WEATHER_DATA_QC_TABLE)
      return db->getWeatherDataQCData(
          stations, settings, *info, timeSeriesOptions, itsTimeZones, dummy);
    if (tablename == FLASH_DATA_TABLE)
      return db->getFlashData(settings, itsTimeZones);
    if (tablename == MAGNETOMETER_DATA_TABLE)
      return db->getMagnetometerData(stations, settings, *info, timeSeriesOptions, itsTimeZones);

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading data from database failed!!");
  }
}

/*
 * \brief Read values for given times only.
 */

TS::TimeSeriesVectorPtr PostgreSQLDatabaseDriverForFmiData::values(
    Settings &settings, const TS::TimeSeriesGeneratorOptions &timeSeriesOptions)
{
  if (Spine::Reactor::isShuttingDown())
    return nullptr;

  parameterSanityCheck(
      settings.stationtype, settings.parameters, *itsParameters.params->parameterMap);
  updateProducers(itsParameters.params, settings);
  settings.useCommonQueryMethod =
      itsParameters.params->stationtypeConfig.getUseCommonQueryMethod(settings.stationtype);

  if (!settings.dataFilter.exist("data_quality"))
  {
    auto& dataQualityFilters = itsParameters.params->dataQualityFilters;
    auto it = dataQualityFilters.find(settings.stationtype);
    if (it != dataQualityFilters.end())
      settings.dataFilter.setDataFilter("data_quality", it->second);
  }

  // Try first from cache and on failure (Fmi::Exception::) get from
  // database.
  try
  {
    // Get all data from Cache database if all requirements below apply:
    // 1) stationtype is cached
    // 2) we have the requested time interval in cache
    // 3) stations are available in Cache
    // However, if PostgreSQL connection pool is full, use Cache even if we have
    // no recent data in there
    if (settings.useDataCache)
    {
      auto cache = resolveCache(settings.stationtype, itsParameters.params);

      if (cache && cache->dataAvailableInCache(settings))
      {
        return cache->valuesFromCache(settings, timeSeriesOptions);
      }
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading data from cache failed!");
  }

  /*  FROM THIS POINT ONWARDS DATA IS REQUESTED FROM ORIGINAL DATABASE */

  try
  {
    TS::TimeSeriesVectorPtr ret = std::make_shared<TS::TimeSeriesVector>();

    // Database query prevented
    if (settings.preventDatabaseQuery)
    {
      std::cerr << "[PostgreSQLDatabaseDriverForFmiData] values(): Database queries prevented!"
                << '\n';
      return ret;
    }

    if (!itsConnectionsOK)
    {
      std::cerr << "[PostgreSQLDatabaseDriverForFmiData] values(): No connections to PostgreSQL "
                   "database!"
                << '\n';
      return ret;
    }

    std::shared_ptr<PostgreSQLObsDB> db =
        itsPostgreSQLConnectionPool->getConnection(settings.debug_options);
    setSettings(settings, *db);
    db->setAdditionalTimestepOption(AdditionalTimestepOption::RequestedAndDataTimesteps);

    std::string tablename = DatabaseDriverBase::resolveDatabaseTableName(
        settings.stationtype, itsParameters.params->stationtypeConfig);

    auto info = itsParameters.params->stationInfo.load();

    Spine::Stations stations;
    getStations(stations, settings);
    // Return empty data if no stations found, except for flash
    if (tablename != FLASH_DATA_TABLE &&
        (settings.stationtype != ICEBUOY_PRODUCER && settings.stationtype != COPERNICUS_PRODUCER))
    {
      if (stations.empty())
        return ret;
    }

    std::unique_ptr<ObservationMemoryCache> dummy;

    if (tablename == OBSERVATION_DATA_TABLE)
    {
      // If producer == icebuoy or extship ->
      if (settings.stationtype == ICEBUOY_PRODUCER || settings.stationtype == COPERNICUS_PRODUCER)
        return db->getObservationDataForMovingStations(settings, timeSeriesOptions, itsTimeZones);

      return db->getObservationData(
          stations, settings, *info, timeSeriesOptions, itsTimeZones, dummy);
    }
    if (tablename == WEATHER_DATA_QC_TABLE)
      return db->getWeatherDataQCData(
          stations, settings, *info, timeSeriesOptions, itsTimeZones, dummy);
    if (tablename == FLASH_DATA_TABLE)
      return db->getFlashData(settings, itsTimeZones);
    if (tablename == MAGNETOMETER_DATA_TABLE)
      return db->getMagnetometerData(stations, settings, *info, timeSeriesOptions, itsTimeZones);

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading data from database failed!");
  }
}

void PostgreSQLDatabaseDriverForFmiData::getStations(Spine::Stations &stations,
                                                     const Settings &settings) const
{
  itsDatabaseStations->getStations(stations, settings);
}
void PostgreSQLDatabaseDriverForFmiData::getStationsByArea(Spine::Stations &stations,
                                                           const Settings &settings,
                                                           const std::string &wkt) const
{
  itsDatabaseStations->getStationsByArea(stations, settings, wkt);
}

void PostgreSQLDatabaseDriverForFmiData::getMovingStationsByArea(Spine::Stations &stations,
                                                                 const Settings &settings,
                                                                 const std::string &wkt) const
{
  try
  {
    std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
    db->getMovingStations(stations, settings, wkt);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading data from database failed!");
  }
}

void PostgreSQLDatabaseDriverForFmiData::getStationsByBoundingBox(Spine::Stations &stations,
                                                                  const Settings &settings) const
{
  itsDatabaseStations->getStationsByBoundingBox(stations, settings, settings.boundingBox);
}

FlashCounts PostgreSQLDatabaseDriverForFmiData::getFlashCount(
    const Fmi::DateTime &starttime,
    const Fmi::DateTime &endtime,
    const Spine::TaggedLocationList &locations) const
{
  try
  {
    Settings settings;
    settings.stationtype = FLASH_PRODUCER;

    auto cache = resolveCache(settings.stationtype, itsParameters.params);
    if (cache && cache->flashIntervalIsCached(starttime, endtime))
    {
      return cache->getFlashCount(starttime, endtime, locations);
    }

    std::shared_ptr<PostgreSQLObsDB> db =
        itsPostgreSQLConnectionPool->getConnection(settings.debug_options);
    return db->getFlashCount(starttime, endtime, locations);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting flash count failed!");
  }
}

std::shared_ptr<std::vector<ObservableProperty>>
PostgreSQLDatabaseDriverForFmiData::observablePropertyQuery(std::vector<std::string> &parameters,
                                                            const std::string &language)
{
  try
  {
    QueryObservablePropertyPostgreSQL qop;

    std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);

    return qop.executeQuery(
        *db, "metadata", parameters, itsParameters.params->parameterMap, language);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLDatabaseDriverForFmiData::readConfig(Spine::ConfigBase &cfg)
{
  try
  {
    // Read config in base class
    PostgreSQLDatabaseDriver::readConfig(cfg);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading PostgreSQL configuration failed!");
  }
}

void PostgreSQLDatabaseDriverForFmiData::getStationGroups(StationGroups &sg) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->getStationGroups(sg);
}

void PostgreSQLDatabaseDriverForFmiData::getProducerGroups(ProducerGroups &pg) const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  db->getProducerGroups(pg);
}

SensorResult PostgreSQLDatabaseDriverForFmiData::getSensors(const SensorOptions &options,
                                                           const std::set<int> &measurands,
                                                           const std::set<int> &producers) const
{
  try
  {
    SensorResult result;
    const auto table = DatabaseDriverBase::resolveDatabaseTableName(
        options.producer, itsParameters.params->stationtypeConfig);
    if (table != OBSERVATION_DATA_TABLE)
    {
      // Road and foreign stations (weather_data_qc) have no configurations, their sensors are
      // only in the data
      result.note = "The sensors of producer " + options.producer + " are not listed yet";
      return result;
    }
    std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
    result.available = true;
    result.note = "From the configurations of the observations";
    result.sensors = db->getSensorConfigurations(options, measurands, producers);
    return result;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

MeasurandInfo PostgreSQLDatabaseDriverForFmiData::getMeasurandInfo() const
{
  std::shared_ptr<PostgreSQLObsDB> db = itsPostgreSQLConnectionPool->getConnection(false);
  return db->getMeasurandInfo(itsParameters.params);
}

Fmi::DateTime PostgreSQLDatabaseDriverForFmiData::getLatestDataUpdateTime(
    const std::string &producer, const Fmi::DateTime &from, const MeasurandInfo &minfo) const
{
  try
  {
    Fmi::DateTime ret = Fmi::DateTime::NOT_A_DATE_TIME;

    std::string producer_ids;
    std::string measurand_ids;

    getMeasurandAndProducerIds(producer, minfo, itsParameters.params, producer_ids, measurand_ids);

    // The time must come from where the data of the window is read from. Callers use it as
    // a fingerprint of the data: if rows have reached the database but not yet the cache, a
    // time from the database would let them cache old data under a fingerprint which does
    // not change when the cache catches up.
    auto cache = resolveCache(producer, itsParameters.params);

    bool from_cache = false;
    if (cache)
    {
      Settings settings;
      settings.stationtype = producer;
      settings.starttime = from;
      settings.endtime = Fmi::SecondClock::universal_time();
      settings.useCommonQueryMethod =
          itsParameters.params->stationtypeConfig.getUseCommonQueryMethod(producer);
      from_cache = cache->dataAvailableInCache(settings);
    }

    if (from_cache)
    {
      auto cache_table = DatabaseDriverBase::resolveCacheTableName(
          producer, itsParameters.params->stationtypeConfig);
      ret = cache->getLatestDataUpdateTime(cache_table, from, producer_ids, measurand_ids);
    }
    else
    {
      auto database_table = DatabaseDriverBase::resolveDatabaseTableName(
          producer, itsParameters.params->stationtypeConfig);
      auto db = itsPostgreSQLConnectionPool->getConnection(false);
      ret = db->getLatestDataUpdateTime(database_table, from, producer_ids, measurand_ids);
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

std::string PostgreSQLDatabaseDriverForFmiData::id() const
{
  return "postgresql_fmi";
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
