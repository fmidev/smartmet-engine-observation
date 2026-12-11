#include "PostgreSQLObsDB.h"
#include "AsDouble.h"
#include "DatabaseDriverInfo.h"
#include "ExternalAndMobileDBInfo.h"
#include "ExternalAndMobileProducerId.h"
#include "FlashDataItem.h"
#include "MagnetometerDataItem.h"
#include "MobileExternalDataItem.h"
#include "MovingLocationItem.h"
#include "PostgreSQLCacheDB.h"
#include "ProducerGroups.h"
#include "RoadAndForeignIds.h"
#include "Settings.h"
#include "StationGroups.h"
#include "StationInfo.h"
#include "Utils.h"
#include <boost/algorithm/string/case_conv.hpp>
#include <fmt/format.h>
#include <macgyver/AsyncTask.h>
#include <macgyver/Exception.h>
#include <macgyver/Join.h>
#include <macgyver/LocalDateTime.h>
#include <macgyver/StringConversion.h>
#include <macgyver/TimeParser.h>
#include <spine/Convenience.h>
#include <timeseries/DataFilter.h>
#include <timeseries/RequestLimits.h>
#include <timeseries/TimeSeriesTypes.h>
#include <atomic>
#include <cmath>
#include <ctime>
#include <iostream>
#include <map>
#include <pqxx/pqxx>
#include <utility>
#include <variant>

namespace Fmi
{
class TimeZones;
}  // namespace Fmi
namespace SmartMet::Engine::Observation
{
class QueryResultBase;
class StationtypeConfig;
}  // namespace SmartMet::Engine::Observation

// #define MYDEBUG 1

using namespace std;

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
const std::string globe = "POLYGON ((-180 -90,-180 90,180 90,180 -90,-180 -90))";

bool between(const Fmi::DateTime& t, const Fmi::DateTime& t1, const Fmi::DateTime& t2)
{
  return (t >= t1 && t <= t2);
}

// Read measurands
void readMeasurands(const pqxx::result& result_set, MeasurandInfo& ret)
{
  for (const auto& row : result_set)
  {
    measurand_info mi;
    mi.measurand_id = Fmi::to_string(row[0].as<int>());
    mi.measurand_code = row[1].as<std::string>();
    mi.aggregate_period = row[2].as<std::string>();
    mi.aggregate_function = row[3].as<std::string>();
    mi.combined_code = row[4].as<std::string>();
    auto instant_value = row[5].as<std::string>();
    mi.instant_value = (instant_value == "Y");
    measurand_text mt;
    mt.measurand_name = row[6].as<std::string>();
    mt.measurand_desc = row[7].as<std::string>();
    mi.translations["fi"] = mt;
    mi.base_phenomenon = row[8].as<std::string>();
    mi.measurand_period = row[9].as<std::string>();
    mi.measurand_layer = row[10].as<std::string>();
    if (!row[11].is_null())
      mi.standard_level = row[11].as<double>();
    if (!row[12].is_null())
      mi.measurand_unit = row[12].as<std::string>();
    ret[mi.measurand_id] = mi;
  }
}

// Read the producers of the measurands
void readMeasurandProducers(const pqxx::result& result_set, MeasurandInfo& ret)
{
  for (const auto& row : result_set)
  {
    int mid = row[0].as<int>();
    int producer_id = row[1].as<int>();
    auto measurand_id = Fmi::to_string(mid);
    if (ret.find(measurand_id) != ret.end())
    {
      auto& minfo = ret.at(measurand_id);
      minfo.producers.insert(producer_id);
    }
  }
}

// Read measurand translations
void readMeasurandTranslations(const pqxx::result& result_set, MeasurandInfo& ret)
{
  for (const auto& row : result_set)
  {
    auto measurand_id = Fmi::to_string(row[0].as<int>());
    if (ret.find(measurand_id) != ret.end())
    {
      measurand_text mt;
      auto language_code = row[1].as<std::string>();
      if (!row[2].is_null())
        mt.measurand_label = row[2].as<std::string>();
      if (!row[3].is_null())
        mt.measurand_name = row[3].as<std::string>();
      if (!row[4].is_null())
        mt.measurand_desc = row[4].as<std::string>();

      auto& m_info = ret.at(measurand_id);
      m_info.translations[language_code] = mt;
    }
  }
}

// Read WEATHER_DATA_QC table parameters from MEASURAND_t1
void readQCMeasurands(const pqxx::result& result_set, MeasurandInfo& ret)
{
  for (const auto& row : result_set)
  {
    auto measurand_id = row[0].as<std::string>();
    boost::algorithm::to_lower(measurand_id);
    measurand_text mt;
    if (!row[1].is_null())
    {
      mt.measurand_name = row[1].as<std::string>();
      mt.measurand_desc = row[1].as<std::string>();
    }
    if (!row[3].is_null())
      mt.measurand_label = row[3].as<std::string>();
    std::string measurand_unit;
    if (!row[2].is_null())
      measurand_unit = row[2].as<std::string>();

    std::string language_code = "fi";
    if (!row[4].is_null())
      language_code = row[4].as<std::string>();

    if (ret.find(measurand_id) == ret.end())
    {
      measurand_info mi;
      mi.measurand_id = measurand_id;
      mi.measurand_code = measurand_id;
      mi.measurand_unit = measurand_unit;
      mi.translations[language_code] = mt;
      ret[mi.measurand_id] = mi;
    }
    else
    {
      auto& mi = ret.at(measurand_id);
      if (mi.translations.find(language_code) == mi.translations.end())
      {
        mi.translations[language_code] = mt;
      }
    }
  }
}

// Assign a result set row value to the target unless the value is missing
template <typename T, typename Target>
void assignIfSet(ResultSetRow& row, const char* name, Target& target)
{
  if (row[name] != TS::Value(TS::None()))
    target = std::get<T>(row[name]);
}

// Parse a mobile or external data item from a result set row
MobileExternalDataItem parseMobileExternalDataItem(ResultSetRow& rsr, const std::string& producer)
{
  MobileExternalDataItem dataItem;
  dataItem.prod_id = std::get<int>(rsr["prod_id"]);
  assignIfSet<int>(rsr, "station_id", dataItem.station_id);
  assignIfSet<std::string>(rsr, "dataset_id", dataItem.dataset_id);
  assignIfSet<int>(rsr, "data_level", dataItem.data_level);
  dataItem.mid = std::get<int>(rsr["mid"]);
  assignIfSet<int>(rsr, "sensor_no", dataItem.sensor_no);
  dataItem.data_time = (std::get<Fmi::LocalDateTime>(rsr["data_time"]).utc_time());
  dataItem.data_value = std::get<double>(rsr["data_value"]);
  assignIfSet<std::string>(rsr, "data_value_txt", dataItem.data_value_txt);
  assignIfSet<int>(rsr, "data_quality", dataItem.data_quality);
  assignIfSet<int>(rsr, "ctrl_status", dataItem.ctrl_status);
  dataItem.created = (std::get<Fmi::LocalDateTime>(rsr["created"]).utc_time());
  if ((producer == FMI_IOT_PRODUCER) || (producer == TAPSI_QC_PRODUCER))
  {
    assignIfSet<std::string>(rsr, "station_code", dataItem.station_code);
  }
  else
  {
    assignIfSet<double>(rsr, "longitude", dataItem.longitude);
    assignIfSet<double>(rsr, "latitude", dataItem.latitude);
    assignIfSet<double>(rsr, "altitude", dataItem.altitude);
  }

  return dataItem;
}

// Parse a station from a row of the station query. Returns false if the station is to be
// skipped.
bool parseStationRow(const pqxx::const_result_iterator::reference& row, Spine::Station& s)
{
  s.type = row[0].as<std::string>();
  s.fmisid = as_int(row[1]);
  auto access_policy_id = as_int(row[2]);

  // Skip private stations unless EXTRWYWS (runway stations)
  if (access_policy_id != 0 && s.type != "EXTRWYWS")
  {
    // std::cerr << "PROTECTED station " << station_id << " " << formal_name_fi << " of
    // type " << type << '\n';
    return false;
  }

  s.lpnn = -1;
  s.wmo = -1;
  s.rwsid = -1;
  s.geoid = -1;
  s.distance = "-1";
  s.stationDirection = -1;

  // s.station_status_id = as_int(row[3]);
  s.language_code = row[4].as<std::string>();
  s.formal_name_fi = row[5].as<std::string>();
  if (!row[6].is_null())
    s.formal_name_sv = row[6].as<std::string>();
  if (!row[7].is_null())
    s.formal_name_en = row[7].as<std::string>();
  // s.target_category = as_int(row[8]);
  s.isStationary = ("Y" == row[9].as<std::string>());

  if (!row[10].is_null())
    s.lpnn = as_int(row[10]);
  if (!row[11].is_null())
    s.wmo = as_int(row[11]);

  if (!row[12].is_null())
    s.rwsid = as_int(row[12]);
  if (!row[13].is_null())
    s.wsi = row[13].as<std::string>();

  auto valid_from = Fmi::TimeParser::parse(row[14].as<std::string>());
  auto valid_to = Fmi::TimeParser::parse(row[15].as<std::string>());
  auto location_start = Fmi::TimeParser::parse(row[16].as<std::string>());
  auto location_end = Fmi::TimeParser::parse(row[17].as<std::string>());

  // Make sure the location_start - location_end is sane for this station type

  s.station_start = location_start;
  s.station_end = location_end;

  if (between(valid_from, location_start, location_end))
    s.station_start = valid_from;
  if (between(valid_to, location_start, location_end))
    s.station_end = valid_to;
  if (s.station_start > valid_to || s.station_end < valid_from)
    return false;

  if (!row[18].is_null())
    s.longitude = as_double(row[18]);
  if (!row[19].is_null())
    s.latitude = as_double(row[19]);
  s.modified_last = Fmi::TimeParser::parse(row[20].as<std::string>());
  s.modified_by = as_int(row[21]);
  return true;
}
}  // namespace

// This is global so that different threads will not repeat the same task.
// No locking is used, we assume different threads are so out of sync so
// that an atomic will do here.

namespace
{
std::atomic<bool> bigFlashRequestReported{false};
}  // namespace

using namespace Utils;

PostgreSQLObsDB::~PostgreSQLObsDB() = default;

PostgreSQLObsDB::PostgreSQLObsDB(
    const Fmi::Database::PostgreSQLConnectionOptions& connectionOptions,
    const StationtypeConfig& stc,
    const ParameterMapPtr& pm)
    : CommonPostgreSQLFunctions(connectionOptions, stc, pm)
{
}

void PostgreSQLObsDB::get(const std::string& /* sqlStatement */,
                          const std::shared_ptr<QueryResultBase>& /* qrb */,
                          const Fmi::TimeZones& /* timezones */)
{
  try
  {
    /*
      // makeQuery -> get(): Not implemented in PostgreSQLObsDB
    */
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readMobileCacheDataFromPostgreSQL(const std::string& producer,
                                                        vector<MobileExternalDataItem>& cacheData,
                                                        const Fmi::DateTime& lastTime,
                                                        const Fmi::DateTime& lastCreatedTime,
                                                        const Fmi::TimeZones& /* timezones */)
{
  try
  {
    std::string sqlStmt =
        ExternalAndMobileDBInfo::sqlSelectForCache(producer, lastTime, lastCreatedTime);

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    // Execute SQL statement
    Fmi::Database::PostgreSQLConnection& conn = getConnection();
    pqxx::result result_set = conn.executeNonTransaction(sqlStmt);

    ResultSetRows rsrs =
        PostgreSQLCacheDB::getResultSetForMobileExternalData(result_set, conn.dataTypes());

    for (auto rsr : rsrs)
    {
      Fmi::AsyncTask::interruption_point();

      cacheData.push_back(parseMobileExternalDataItem(rsr, producer));
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading cache data from PostgreSQL database failed!");
  }
}

void PostgreSQLObsDB::readMovingStationsCacheDataFromPostgreSQL(
    std::vector<MovingLocationItem>& cacheData,
    const Fmi::DateTime& startTime,
    const Fmi::DateTime& /* lastModifiedTime */,
    const Fmi::TimeZones& /* timezones */)
{
  try
  {
    // Same rows as "FROM moving_locations_v1 WHERE edate >= start", but the view computes edate
    // with a window over the whole table (~2.9M rows, 2.5 s) before the filter. A location
    // older than the latest one at or before start ends before start, so per station the
    // window only needs the rows from that one on: 25 ms for one hour. The latest locations
    // are found with a skip scan over the (target_id, sdate) primary key.
    const std::string start = Fmi::to_iso_extended_string(startTime);
    // clang-format off
    std::string sqlStmt = fmt::format(R"SQL(WITH RECURSIVE ids AS (
  SELECT min(target_id) AS id FROM moving_location_v1
  UNION ALL
  SELECT (SELECT min(target_id) FROM moving_location_v1 WHERE target_id > ids.id)
  FROM ids WHERE ids.id IS NOT NULL),
first_rows AS (
  SELECT id, (SELECT max(sdate) FROM moving_location_v1
              WHERE target_id = ids.id AND sdate <= '{0}') AS sdate
  FROM ids WHERE id IS NOT NULL)
SELECT station_id, EXTRACT(EPOCH FROM date_trunc('seconds', sdate)),
       EXTRACT(EPOCH FROM date_trunc('seconds', edate)), lon, lat, elev
FROM (
  SELECT m.target_id AS station_id, m.sdate,
         COALESCE(lead(m.sdate) OVER (PARTITION BY m.target_id ORDER BY m.sdate)
                  - interval '1 second', '9999-12-31'::timestamp) AS edate,
         m.lon, m.lat, m.elev
  FROM moving_location_v1 m
  JOIN first_rows f ON m.target_id = f.id AND m.sdate >= COALESCE(f.sdate, '-infinity'::timestamp)
) data
WHERE edate >= '{0}')SQL",
                                      start);
    // clang-format on

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      Fmi::AsyncTask::interruption_point();

      MovingLocationItem item;
      item.station_id = as_int(row[0]);
      item.sdate = Fmi::date_time::from_time_t(as_time_t(row[1]));
      item.edate = Fmi::date_time::from_time_t(as_time_t(row[2]));
      item.lon = as_double(row[3]);
      item.lat = as_double(row[4]);
      item.elev = as_double(row[5]);
      cacheData.emplace_back(item);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readCacheDataFromPostgreSQL(DataItems& cacheData,
                                                  const std::string& sqlStmt,
                                                  const Fmi::TimeZones& /* timezones */)
{
  try
  {
    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      Fmi::AsyncTask::interruption_point();

      DataItem item;
      item.fmisid = as_int(row[0]);
      item.sensor_no = as_int(row[1]);
      item.measurand_id = as_int(row[2]);
      item.producer_id = as_int(row[3]);
      item.measurand_no = as_int(row[4]);
      item.data_time = Fmi::date_time::from_time_t(as_time_t(row[5]));
      if (!row[6].is_null())
        item.data_value = as_double(row[6]);
      if (!row[7].is_null())
        item.data_quality = as_int(row[7]);
      if (!row[8].is_null())
        item.data_source = as_int(row[8]);
      item.modified_last = Fmi::date_time::from_time_t(as_time_t(row[9]));

      cacheData.emplace_back(item);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readCacheDataFromPostgreSQL(DataItems& cacheData,
                                                  const Fmi::TimePeriod& dataPeriod,
                                                  const std::string& fmisid,
                                                  const std::string& measurandId,
                                                  const Fmi::TimeZones& timezones)
{
  try
  {
    std::string sqlStmt =
        "SELECT station_id, sensor_no, measurand_id, producer_id, measurand_no, EXTRACT(EPOCH FROM "
        "date_trunc('seconds', data_time)) as data_time, "
        "data_value, data_quality, data_source, EXTRACT(EPOCH FROM date_trunc('seconds', "
        "modified_last)) as modified_last "
        "FROM observation_data_r1 data WHERE data_time >= '" +
        Fmi::to_iso_extended_string(dataPeriod.begin()) + "' AND data_time <= '" +
        Fmi::to_iso_extended_string(dataPeriod.end()) + "'";
    if (!measurandId.empty())
      sqlStmt += (" AND measurand_id IN (" + measurandId + ")");
    if (!fmisid.empty())
      sqlStmt += (" AND station_id IN (" + fmisid + ")");

    return readCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readCacheDataFromPostgreSQL(DataItems& cacheData,
                                                  const Fmi::DateTime& /* startTime */,
                                                  const Fmi::DateTime& lastModifiedTime,
                                                  const Fmi::TimeZones& timezones)
{
  try
  {
    const Fmi::DateTime now = Fmi::SecondClock::universal_time();
    const auto diff = now - lastModifiedTime;
    const bool big_request = (diff >= Fmi::Hours(24));

    std::string sqlStmt =
        "SELECT station_id, sensor_no, measurand_id, producer_id, measurand_no, EXTRACT(EPOCH FROM "
        "date_trunc('seconds', data_time)) as data_time, "
        "data_value, data_quality, data_source, EXTRACT(EPOCH FROM date_trunc('seconds', "
        "modified_last)) as modified_last "
        "FROM observation_data_r1 data WHERE "
        "data.modified_last >= '" +
        Fmi::to_iso_extended_string(lastModifiedTime) + "'";

    if (big_request)
    {
      std::cout << (Spine::log_time_str() +
                    " [PostgreSQLObsDB] Performing a large OBS cache update starting from " +
                    Fmi::to_simple_string(lastModifiedTime))
                << '\n';
    }

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    readCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
    return;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readFlashCacheDataFromPostgreSQL(std::vector<FlashDataItem>& cacheData,
                                                       const std::string& sqlStmt,
                                                       const Fmi::TimeZones& /* timezones */)
{
  try
  {
    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      Fmi::AsyncTask::interruption_point();

      FlashDataItem item;

      item.stroke_time = Fmi::date_time::from_time_t(as_time_t(row[0]));
      item.stroke_time_fraction = as_int(row[1]);
      item.flash_id = as_int(row[2]);
      item.multiplicity = as_int(row[3]);
      item.peak_current = as_int(row[4]);
      item.sensors = as_int(row[5]);
      item.freedom_degree = as_int(row[6]);
      item.ellipse_angle = as_double(row[7]);
      item.ellipse_major = as_double(row[8]);
      item.ellipse_minor = as_double(row[9]);
      item.chi_square = as_double(row[10]);
      item.rise_time = as_double(row[11]);
      item.ptz_time = as_double(row[12]);
      item.cloud_indicator = as_int(row[13]);
      item.angle_indicator = as_int(row[14]);
      item.signal_indicator = as_int(row[15]);
      item.timing_indicator = as_int(row[16]);
      item.stroke_status = as_int(row[17]);
      if (!row[18].is_null())
        item.data_source = as_int(row[18]);
      item.created = Fmi::date_time::from_time_t(as_time_t(row[19]));
      item.modified_last = Fmi::date_time::from_time_t(as_time_t(row[20]));
      if (!row[21].is_null())
        item.modified_by = as_int(row[21]);
      item.longitude = as_double(row[22]);
      item.latitude = as_double(row[23]);
      cacheData.push_back(item);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readFlashCacheDataFromPostgreSQL(std::vector<FlashDataItem>& cacheData,
                                                       const Fmi::TimePeriod& dataPeriod,
                                                       const Fmi::TimeZones& timezones)
{
  try
  {
    // clang-format off
    std::string sqlStmt = fmt::format(R"SQL(
SELECT Extract(epoch FROM Date_trunc('seconds', stroke_time))   AS stroke_time,
       nseconds                                                 AS nanoseconds,
       flash_id,
       multiplicity,
       peak_current,
       sensors,
       freedom_degree,
       ellipse_angle,
       ellipse_major,
       ellipse_minor,
       chi_square,
       rise_time,
       ptz_time,
       cloud_indicator,
       angle_indicator,
       signal_indicator,
       timing_indicator,
       stroke_status,
       data_source,
       Extract(epoch FROM Date_trunc('seconds', created))       AS created,
       Extract(epoch FROM Date_trunc('seconds', modified_last)) AS modified_last,
       modified_by,
       St_x(stroke_location)                                    longitude,
       St_y(stroke_location)                                    AS latitude
FROM   flashdata flash
WHERE  stroke_time BETWEEN '{}' AND '{}'
ORDER  BY stroke_time,
          flash_id;)SQL",
    Fmi::to_iso_extended_string(dataPeriod.begin()),
    Fmi::to_iso_extended_string(dataPeriod.end()));
    // clang-format on

    readFlashCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
    return;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readFlashCacheDataFromPostgreSQL(std::vector<FlashDataItem>& cacheData,
                                                       const Fmi::DateTime& /* startTime */,
                                                       const Fmi::DateTime& /* lastStrokeTime */,
                                                       const Fmi::DateTime& lastModifiedTime,
                                                       const Fmi::TimeZones& timezones)
{
  try
  {
    const Fmi::DateTime now = Fmi::SecondClock::universal_time();
    const auto diff = now - lastModifiedTime;
    const bool big_request = (diff >= Fmi::Hours(24));

    if (big_request)
    {
      if (!bigFlashRequestReported)
      {
        bigFlashRequestReported = true;
        std::cout << (Spine::log_time_str() +
                      " [PostgreSQLObsDB] Performing a large FLASH cache update starting from " +
                      Fmi::to_simple_string(lastModifiedTime))
                  << '\n';
      }
    }

    std::string sqlStmt =
        "SELECT EXTRACT(EPOCH FROM date_trunc('seconds', stroke_time)) as stroke_time, nseconds as "
        "nanoseconds, flash_id, "
        "multiplicity, peak_current, "
        "sensors, freedom_degree, ellipse_angle, ellipse_major, "
        "ellipse_minor, chi_square, rise_time, ptz_time, cloud_indicator, "
        "angle_indicator, signal_indicator, timing_indicator, stroke_status, "
        "data_source,  EXTRACT(EPOCH FROM date_trunc('seconds', created)) as created, "
        "EXTRACT(EPOCH "
        "FROM date_trunc('seconds', modified_last)) as modified_last, modified_by, "
        "ST_X(stroke_location) longitude, "
        "ST_Y(stroke_location) AS latitude "
        "FROM flashdata flash "
        "WHERE modified_last >= '" +
        Fmi::to_iso_extended_string(lastModifiedTime) + "' ORDER BY stroke_time, flash_id";

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    readFlashCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readWeatherDataQCCacheDataFromPostgreSQL(
    DataItems& cacheData, const std::string& sqlStmt, const Fmi::TimeZones& /* timezones */)
{
  try
  {
    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    unsigned int count = 0;
    for (auto row : result_set)
    {
      if (count++ % 64 == 0)
      {
        Fmi::AsyncTask::interruption_point();
      }
      DataItem item;

      item.fmisid = as_int(row[0]);
      item.data_time = Fmi::date_time::from_time_t(as_time_t(row[1]));
      auto param = row[2].as<std::string>();
      item.measurand_id = itsParameterMap->getRoadAndForeignIds().stringToInteger(param);
      item.sensor_no = as_int(row[3]);
      if (!row[4].is_null())
        item.data_value = as_double(row[4]);
      item.data_quality = as_int(row[5]);
      item.modified_last = Fmi::date_time::from_time_t(as_time_t(row[6]));

      cacheData.emplace_back(item);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readWeatherDataQCCacheDataFromPostgreSQL(DataItems& cacheData,
                                                               const Fmi::TimePeriod& dataPeriod,
                                                               const std::string& fmisid,
                                                               const std::string& measurandId,
                                                               const Fmi::TimeZones& timezones)
{
  try
  {
    std::string sqlStmt =
        ("select fmisid, EXTRACT(EPOCH FROM "
         "date_trunc('seconds', obstime)) as obstime, parameter, sensor_no, value, flag, "
         "EXTRACT(EPOCH FROM date_trunc('seconds', "
         "modified_last)) as modified_last from "
         "weather_data_qc where obstime >= '" +
         Fmi::to_iso_extended_string(dataPeriod.begin()) + "' AND obstime <= '" +
         Fmi::to_iso_extended_string(dataPeriod.end()) + "'  AND value IS NOT NULL");
    if (!measurandId.empty())
      sqlStmt += (" AND parameter IN (" + measurandId + ")");
    if (!fmisid.empty())
      sqlStmt += (" AND fmisid IN (" + fmisid + ")");

    readWeatherDataQCCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
    return;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readWeatherDataQCCacheDataFromPostgreSQL(
    DataItems& cacheData,
    const Fmi::DateTime& lastTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& timezones)
{
  try
  {
    auto starttime = lastModifiedTime;

    const Fmi::DateTime now = Fmi::SecondClock::universal_time();
    auto diff = now - starttime;

    // Sometimes lastModifiedTime is 1.1.1970 due to problems, disable huge updates
    if (diff > Fmi::Hours(366 * 24))
    {
      starttime = lastTime;
      diff = now - starttime;
    }

    const bool big_request = (diff >= Fmi::Hours(24));

    if (big_request)
    {
      std::cout << (Spine::log_time_str() +
                    " [PostgreSQLObsDB] Performing a large EXT cache update starting from " +
                    Fmi::to_simple_string(starttime))
                << '\n';
    }

    std::string sqlStmt =
        ("select fmisid, EXTRACT(EPOCH FROM "
         "date_trunc('seconds', obstime)) as obstime, parameter, sensor_no, value, flag, "
         "EXTRACT(EPOCH FROM date_trunc('seconds', "
         "modified_last)) as modified_last from "
         "weather_data_qc where modified_last >= '" +
         Fmi::to_iso_extended_string(starttime) + "'");

    readWeatherDataQCCacheDataFromPostgreSQL(cacheData, sqlStmt, timezones);
    return;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::readMagnetometerCacheDataFromPostgreSQL(
    std::vector<MagnetometerDataItem>& cacheData,
    const Fmi::DateTime& lastTime,
    const Fmi::DateTime& lastModifiedTime,
    const Fmi::TimeZones& /* timezones */)
{
  try
  {
    auto starttime = lastModifiedTime;

    const Fmi::DateTime now = Fmi::SecondClock::universal_time();
    auto diff = now - starttime;

    // Sometimes lastModifiedTime is 1.1.1970 due to problems, disable huge updates (?? perhaps not
    // possible for magnetometer data)
    if (diff > Fmi::Hours(366 * 24))
    {
      starttime = lastTime;
      diff = now - starttime;
    }

    const bool big_request = (diff >= Fmi::Hours(24));

    if (big_request)
    {
      std::cout
          << (Spine::log_time_str() +
              " [PostgreSQLObsDB] Performing a large Magnetometer cache update starting from " +
              Fmi::to_simple_string(starttime))
          << '\n';
    }

    std::string sqlStmt =
        "SELECT station_id, magnetometer, level, EXTRACT(EPOCH FROM date_trunc('seconds', "
        "data_time)) AS obstime, "
        "x as magneto_x, y as magneto_y, z as magneto_z, t as magneto_t, f as magneto_f, "
        "data_quality,  EXTRACT(EPOCH FROM date_trunc('seconds', modified_last)) AS modtime from "
        "magnetometer_data";
    sqlStmt += (" where modified_last >= '" + Fmi::to_iso_extended_string(starttime) + "'");
    sqlStmt += (" AND magnetometer NOT IN ('NUR2','GAS1')");

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    unsigned int count = 0;
    for (auto row : result_set)
    {
      if (count++ % 64 == 0)
      {
        Fmi::AsyncTask::interruption_point();
      }
      MagnetometerDataItem item;

      item.fmisid = as_int(row[0]);
      item.magnetometer = row[1].as<std::string>();
      item.level = as_int(row[2]);
      item.data_time = Fmi::date_time::from_time_t(as_time_t(row[3]));
      if (!row[4].is_null())
        item.x = as_double(row[4]);
      if (!row[5].is_null())
        item.y = as_double(row[5]);
      if (!row[6].is_null())
        item.z = as_double(row[6]);
      if (!row[7].is_null())
        item.t = as_double(row[7]);
      if (!row[8].is_null())
        item.f = as_double(row[8]);
      item.data_quality = as_int(row[9]);
      item.modified_last = Fmi::date_time::from_time_t(as_time_t(row[10]));
      cacheData.emplace_back(item);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

/*
 * Set time interval for database query.
 */

void PostgreSQLObsDB::setTimeInterval(const Fmi::DateTime& theStartTime,
                                      const Fmi::DateTime& theEndTime,
                                      int theTimeStep)
{
  try
  {
    //    exactStartTime = theStartTime;
    timeStep = (wantedTime ? 1 : theTimeStep);
    startTime = theStartTime;
    endTime = theEndTime;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::fetchWeatherDataQCData(const std::string& sqlStmt,
                                             const StationInfo& stationInfo,
                                             const std::set<std::string>& stationgroup_codes,
                                             const TS::RequestLimits& requestLimits,
                                             LocationDataItems& cacheData)
{
  try
  {
    std::set<int> fmisids;
    std::set<Fmi::DateTime> obstimes;

    // Streamed so that the request limits and cancellation are checked while the rows are read,
    // instead of only after the whole result set has been loaded into memory.
    itsDB.stream(
        sqlStmt,
        [&](int fmisid,
            double epoch,
            const std::string& parameter,
            std::optional<double> data_value,
            std::optional<int> sensor_no,
            std::optional<int> data_quality)
        {
          const Fmi::DateTime obstime =
              Fmi::date_time::from_time_t(static_cast<std::time_t>(std::floor(epoch)));
          int int_parameter = itsParameterMap->getRoadAndForeignIds().stringToInteger(parameter);

          // Get latitude, longitude, elevation from station info
          const Spine::Station& s = stationInfo.getStation(fmisid, stationgroup_codes, obstime);

          DataItem item{obstime,
                        obstime,
                        data_value,
                        fmisid,
                        sensor_no.value_or(0),
                        int_parameter,
                        0,
                        0,
                        data_quality.value_or(0),
                        -1};
          cacheData.push_back(LocationDataItem{item, s.longitude, s.latitude, s.elevation, s.type});

          fmisids.insert(fmisid);
          obstimes.insert(obstime);

          check_request_limit(requestLimits, obstimes.size(), TS::RequestLimitMember::TIMESTEPS);
          check_request_limit(requestLimits, fmisids.size(), TS::RequestLimitMember::LOCATIONS);
          check_request_limit(requestLimits, cacheData.size(), TS::RequestLimitMember::ELEMENTS);
        });
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Fetching data from PostgreSQL LocationDataItems cache failed!");
  }
}

std::string PostgreSQLObsDB::sqlSelectFromWeatherDataQCData(const Settings& settings,
                                                            const std::string& params,
                                                            const std::string& station_ids) const
{
  try
  {
    std::string sqlStmt;

    if (settings.wantedtime)
    {
      sqlStmt =
          "SELECT data.fmisid AS fmisid, EXTRACT(EPOCH FROM MAX(data.obstime)) AS obstime, "
          "data.parameter, data.value, data.sensor_no, data.flag as data_quality "
          "FROM weather_data_qc data "
          "WHERE data.fmisid IN (" +
          station_ids +
          ") "
          "AND data.obstime BETWEEN '" +
          Fmi::to_iso_extended_string(settings.starttime) + "' AND '" +
          Fmi::to_iso_extended_string(settings.endtime) + "' AND data.parameter IN (" + params +
          ") AND " + settings.dataFilter.getSqlClause("data_quality", "data.flag") +
          " GROUP BY data.fmisid, data.obstime, data.parameter, data.value, data.sensor_no, "
          "data.flag "
          "ORDER BY fmisid ASC, obstime ASC";
    }
    else
    {
      sqlStmt =
          "SELECT data.fmisid AS fmisid, EXTRACT(EPOCH FROM data.obstime) AS obstime, "
          "data.parameter, data.value, data.sensor_no, data.flag as data_quality "
          "FROM weather_data_qc data "
          "WHERE data.fmisid IN (" +
          station_ids +
          ") "
          "AND data.obstime BETWEEN '" +
          Fmi::to_iso_extended_string(settings.starttime) + "' AND '" +
          Fmi::to_iso_extended_string(settings.endtime) + "' AND data.parameter IN (" + params +
          ") AND " + settings.dataFilter.getSqlClause("data_quality", "data.flag") +
          " GROUP BY  data.fmisid, data.obstime, data.parameter, data.value, data.sensor_no, "
          "data.flag "
          "ORDER BY fmisid ASC, obstime ASC";
    }

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    return sqlStmt;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Constructing SQL statement for PostgreSQL cache query failed!");
  }
}

void PostgreSQLObsDB::getStations(Spine::Stations& stations, bool disableNonfreeStations) const
{
  try
  {
    // Optionally accept only stations which are fully open data, discarding also the
    // stations which are free for use only inside FMI
    std::string open_data_filter;
    if (disableNonfreeStations)
      open_data_filter = R"SQL(
    AND EXISTS (
        SELECT 1
        FROM station_metadata_access_policy AS smap
        WHERE smap.target_id = t.target_id
            AND smap.open_data = 'Y'
    ))SQL";

    // clang-format off
    string sqlStmt = R"SQL(SELECT DISTINCT
    tg.group_name AS group_code,
    t.target_id AS fmisid,
    t.access_policy AS access_policy_id,
    t.target_status AS station_status_id,
    t.language_code AS language_code,
    t.target_formal_name AS formal_name,
    svname.target_formal_name AS sv_formal_name,
    enname.target_formal_name AS en_formal_name,
    t.target_category,
    t.stationary,
    FIRST_VALUE(lpnn.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY lpnn.membership_start DESC
    ) AS lpnn,
    FIRST_VALUE(wmon.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY wmon.membership_start DESC
    ) AS wmon,
    FIRST_VALUE(rws.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY rws.membership_start DESC
    ) AS rwsid,
    FIRST_VALUE(wigos.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY wigos.membership_start DESC
    ) AS wsi,
    MIN(tgm.valid_from) OVER (
        PARTITION BY t.target_id, tg.group_name
    ) AS valid_from,
    MAX(tgm.valid_to) OVER (
        PARTITION BY t.target_id, tg.group_name
    ) AS valid_to,
    l.location_start,
    l.location_end,
    ROUND(ST_X(geom)::NUMERIC, 5) AS longitude,
    ROUND(ST_Y(geom)::NUMERIC, 5) AS latitude,
    t.modified_last,
    t.modified_by
FROM target_group_t1 AS tg
JOIN target_group_member_t1 AS tgm
    ON tgm.target_group_id = tg.target_group_id
JOIN target_t1 AS t
    ON t.target_id = tgm.target_id
JOIN location_t1 AS l
    ON l.target_id = t.target_id
LEFT JOIN network_member_t1 AS lpnn
    ON lpnn.target_id = t.target_id
    AND lpnn.network_id = 10
LEFT JOIN network_member_t1 AS wmon
    ON wmon.target_id = t.target_id
    AND wmon.network_id = 20
LEFT JOIN network_member_t1 AS rws
    ON rws.target_id = t.target_id
    AND rws.network_id = 30
LEFT JOIN network_member_t1 AS wigos
    ON wigos.target_id = t.target_id
    AND wigos.network_id = 77
LEFT JOIN target_tl1 AS svname
    ON svname.language_code = 'sv'
    AND svname.target_id = t.target_id
LEFT JOIN target_tl1 AS enname
    ON enname.language_code = 'en'
    AND enname.target_id = t.target_id
WHERE tg.group_class_id IN (1, 81)
    AND tg.group_name IN (
        'STUKRAD', 'STUKAIR', 'RWSFIN', 'AIRQCOMM',
        'AIRQUAL', 'ASC', 'AVI', 'AWS',
        'BUOY', 'WAVEBUOY', 'SSTBUOY', 'CLIM', 'COMM', 'EXTAIRQUAL',
        'EXTASC', 'EXTAVI', 'EXTAWS', 'EXTBUOY',
        'EXTFLASH', 'EXTFROST', 'EXTICE', 'EXTMAGNET',
        'EXTMAREO', 'EXTMAST', 'EXTRADACT', 'EXTRWS',
        'EXTRWYWS', 'EXTSNOW', 'EXTSOUNDING', 'EXTSYNOP',
        'EXTWATER', 'EXTWIND', 'FLASH', 'HTB',
        'ICE', 'MAGNET', 'MAREO', 'MAST',
        'PREC', 'RADACT', 'RADAR', 'RESEARCH',
        'RWS', 'SEA', 'SHIP', 'SOLAR',
        'SOUNDING', 'SYNOP', 'HELCOM'
    )
)SQL" + open_data_filter + R"SQL(
UNION ALL
SELECT DISTINCT
    tg.group_code,
    t.target_id AS fmisid,
    t.access_policy AS access_policy_id,
    t.target_status AS station_status_id,
    t.language_code AS language_code,
    t.target_formal_name AS formal_name,
    svname.target_formal_name AS sv_formal_name,
    enname.target_formal_name AS en_formal_name,
    t.target_category,
    t.stationary,
    FIRST_VALUE(lpnn.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY lpnn.membership_start DESC
    ) AS lpnn,
    FIRST_VALUE(wmon.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY wmon.membership_start DESC
    ) AS wmon,
    FIRST_VALUE(rws.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY rws.membership_start DESC
    ) AS rwsid,
    FIRST_VALUE(wigos.member_code) OVER (
        PARTITION BY t.target_id
        ORDER BY wigos.membership_start DESC
    ) AS wsi,
    MIN(tgm.membership_start) OVER (
        PARTITION BY t.target_id, tg.group_code
    ) AS valid_from,
    MAX(tgm.membership_end) OVER (
        PARTITION BY t.target_id, tg.group_code
    ) AS valid_to,
    l.location_start,
    l.location_end,
    ROUND(ST_X(geom)::NUMERIC, 5) AS longitude,
    ROUND(ST_Y(geom)::NUMERIC, 5) AS latitude,
    t.modified_last,
    t.modified_by
FROM network_t1 AS tg
JOIN network_member_t1 AS tgm
    ON tgm.network_id = tg.network_id
JOIN target_t1 AS t
    ON t.target_id = tgm.target_id
JOIN location_t1 AS l
    ON l.target_id = t.target_id
LEFT JOIN network_member_t1 AS lpnn
    ON lpnn.target_id = t.target_id
    AND lpnn.network_id = 10
LEFT JOIN network_member_t1 AS wmon
    ON wmon.target_id = t.target_id
    AND wmon.network_id = 20
LEFT JOIN network_member_t1 AS rws
    ON rws.target_id = t.target_id
    AND rws.network_id = 30
LEFT JOIN network_member_t1 AS wigos
    ON wigos.target_id = t.target_id
    AND wigos.network_id = 77
LEFT JOIN target_tl1 AS svname
    ON svname.language_code = 'sv'
    AND svname.target_id = t.target_id
LEFT JOIN target_tl1 AS enname
    ON enname.language_code = 'en'
    AND enname.target_id = t.target_id
WHERE tg.group_class_id IN (1, 81)
    AND tg.group_code IN (
        'STUKRAD', 'STUKAIR', 'RWSFIN', 'AIRQCOMM',
        'AIRQUAL', 'ASC', 'AVI', 'AWS',
        'BUOY', 'WAVEBUOY', 'SSTBUOY', 'CLIM', 'COMM', 'EXTAIRQUAL',
        'EXTASC', 'EXTAVI', 'EXTAWS', 'EXTBUOY',
        'EXTFLASH', 'EXTFROST', 'EXTICE', 'EXTMAGNET',
        'EXTMAREO', 'EXTMAST', 'EXTRADACT', 'EXTRWS',
        'EXTRWYWS', 'EXTSNOW', 'EXTSOUNDING', 'EXTSYNOP',
        'EXTWATER', 'EXTWIND', 'FLASH', 'HTB',
        'ICE', 'MAGNET', 'MAREO', 'MAST',
        'PREC', 'RADACT', 'RADAR', 'RESEARCH',
        'RWS', 'SEA', 'SHIP', 'SOLAR',
        'SOUNDING', 'SYNOP', 'HELCOM'
    )
)SQL" + open_data_filter + ";";
    // clang-format on

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      Spine::Station s;
      if (parseStationRow(row, s))
        stations.push_back(s);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading stations from PostgreSQL database failed!");
  }
}

void PostgreSQLObsDB::getStationGroups(StationGroups& sg) const
{
  try
  {
    // First get groups
    std::string sqlStmt =
        "select group_id, group_name from station_groups_v1 where class_id in (1,81)";

    if (itsDebug)
      std::cout << "PostgreSQL (station groups): " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    std::map<int, std::string> groups;  // group_id -> group_name
    for (auto row : result_set)
    {
      int group_id = as_int(row[0]);
      auto group_name = row[1].as<std::string>();
      groups[group_id] = group_name;
    }

    // Then get group members
    sqlStmt = "select group_id, station_id, valid_from, valid_to from group_members_v1";

    if (itsDebug)
      std::cout << "PostgreSQL (station group members): " << sqlStmt << '\n';

    result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      int group_id = as_int(row[0]);
      if (groups.find(group_id) == groups.end())
        continue;

      int station_id = as_int(row[1]);
      Fmi::DateTime starttime = Fmi::TimeParser::parse(row[2].as<std::string>());
      Fmi::DateTime endtime = Fmi::TimeParser::parse(row[3].as<std::string>());
      if (groups.find(group_id) != groups.end())
      {
        const std::string& group_name = groups.at(group_id);
        sg.addGroupPeriod(station_id, group_name, starttime, endtime);
      }
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::getProducerGroups(ProducerGroups& pg) const
{
  try
  {
    std::string sqlStmt =
        "select group_name,producer_id,membership_valid_from,membership_valid_to FROM "
        "producer_group_members_v1 where group_in_use=1 and namespace='cldb'";

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      auto group_name = row[0].as<std::string>();
      int producer_id = as_int(row[1]);
      Fmi::DateTime starttime = Fmi::TimeParser::parse(row[2].as<std::string>());
      Fmi::DateTime endtime = Fmi::TimeParser::parse(row[3].as<std::string>());
      pg.addGroupPeriod(group_name, producer_id, starttime, endtime);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDB::getMovingStations(Spine::Stations& stations,
                                        const Settings& settings,
                                        const std::string& wkt) const
{
  try
  {
    auto sdate = Fmi::to_iso_extended_string(settings.starttime);
    auto edate = Fmi::to_iso_extended_string(settings.endtime);

    // 1 = station groups, 81 = station type

    // moving_locations_v1 computes edate with a window function over all moving stations. A
    // join with the group tables is not pushed below the window function, but = ANY(ARRAY(...))
    // is evaluated first as an init plan and its station list is. Without it the window function
    // processes the whole table (millions of rows, tens of seconds).

    // clang-format off
    std::string sqlStmt = fmt::format(R"SQL(SELECT DISTINCT m.station_id
FROM moving_locations_v1 m
WHERE m.station_id = ANY(ARRAY(
    SELECT tgm.target_id
    FROM target_group_member_t1 tgm
    JOIN target_group_t1 tg ON (tg.target_group_id = tgm.target_group_id)
    WHERE tg.group_class_id IN (1, 81)
    AND tg.group_name IN ('{}')))
AND m.sdate <= '{}' AND m.edate >= '{}'
)SQL",
    Fmi::ascii_toupper_copy(settings.stationtype),
    edate,
    sdate);
    // clang-format on

    if (wkt != globe)
      sqlStmt +=
          fmt::format(" AND ST_Contains(ST_GeomFromText('{}'), ST_MakePoint(lon, lat))", wkt);

    // std::cout << "PostgreSQL: " << sqlStmt << '\n';

    auto result_set = itsDB.executeNonTransaction(sqlStmt);

    for (const auto& row : result_set)
    {
      Spine::Station station;
      station.fmisid = row[0].as<int>();
      stations.push_back(station);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

std::vector<SensorInfo> PostgreSQLObsDB::getSensorConfigurations(
    const SensorOptions& options,
    const std::set<int>& measurands,
    const std::set<int>& producers) const
{
  try
  {
    // The configurations of the observations, as the view observation_data_r1 joins them with
    // the data: the storages 462, 482 and 483, and the submeasurands of the first two. Only
    // integers and times of the validated options are written into the statement.
    const auto when = [](const Fmi::DateTime& t)
    { return "'" + Fmi::to_iso_extended_string(t).replace(10, 1, " ") + "'"; };
    const std::string start = when(options.starttime);
    const std::string end = when(options.endtime);
    std::string stations;
    if (!options.fmisids.empty())
      stations = " AND o.target_id IN (" + Fmi::join(options.fmisids) + ")";
    std::string producerIds;
    if (!producers.empty())
      producerIds = " AND c.producer_id IN (" + Fmi::join(producers) + ")";
    const auto columns =
        [](const std::string& measurand, const std::string& first, const std::string& last)
    {
      return "SELECT o.target_id, " + measurand +
             ", COALESCE(m.measurand_code, ''), c.sensor_no, " +
             "c.measurand_no, EXTRACT(EPOCH FROM " + first + ")::bigint, EXTRACT(EPOCH FROM " +
             last +
             ")::bigint, EXTRACT(EPOCH FROM o.earliest_data)::bigint, EXTRACT(EPOCH FROM "
             "o.latest_data)::bigint, COALESCE(o.data_values, 0) ";
    };

    std::string sqlStmt =
        columns("c.measurand_id", "c.configuration_start", "c.configuration_end") +
        "FROM observation_v1 o JOIN observation_configuration_v1 c ON c.observation_id = "
        "o.observation_id LEFT JOIN measurands_v1 m ON m.measurand_id = c.measurand_id "
        "WHERE o.storage_id IN (462, 482, 483) AND c.access_policy = 0 AND c.configuration_start "
        "<= " +
        end + " AND c.configuration_end >= " + start + stations + producerIds;
    if (!measurands.empty())
      sqlStmt += " AND c.measurand_id IN (" + Fmi::join(measurands) + ")";

    const std::string first = "GREATEST(c.configuration_start, st.valid_from)";
    const std::string last = "LEAST(c.configuration_end, st.valid_to)";
    sqlStmt +=
        " UNION ALL " + columns("st.submeasurand_id", first, last) +
        "FROM observation_v1 o JOIN observation_configuration_v1 c ON c.observation_id = "
        "o.observation_id JOIN value_submeasurands_v1 st ON st.measurand_id = c.measurand_id "
        "AND st.producer_id = c.producer_id AND st.valid_from <= c.configuration_end AND "
        "st.valid_to >= c.configuration_start LEFT JOIN measurands_v1 m ON m.measurand_id = "
        "st.submeasurand_id WHERE o.storage_id IN (462, 482) AND c.access_policy = 0 AND " +
        first + " <= " + end + " AND " + last + " >= " + start + stations + producerIds;
    if (!measurands.empty())
      sqlStmt += " AND st.submeasurand_id IN (" + Fmi::join(measurands) + ")";
    sqlStmt += " ORDER BY 1, 2, 4, 6";

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    // The configurations still valid end in the year 9999
    const auto time = [](const auto& f)
    {
      if (f.is_null())
        return Fmi::DateTime(Fmi::DateTime::NOT_A_DATE_TIME);
      const auto epoch = f.template as<long long>();
      if (epoch >= 253370764800LL)  // 9999-01-01
        return Fmi::DateTime(Fmi::DateTime::NOT_A_DATE_TIME);
      return Fmi::date_time::from_time_t(epoch);
    };

    std::vector<SensorInfo> out;
    auto result_set = itsDB.executeNonTransaction(sqlStmt);
    for (const auto& row : result_set)
    {
      SensorInfo s;
      s.fmisid = row[0].as<int>();
      s.measurand_id = row[1].as<int>();
      s.measurand_code = row[2].as<std::string>();
      s.sensor_no = row[3].as<int>();
      s.is_default = (!row[4].is_null() && row[4].as<int>() == 1);
      s.configuration_start = time(row[5]);
      s.configuration_end = time(row[6]);
      s.first_data = time(row[7]);
      s.last_data = time(row[8]);
      s.values = static_cast<std::size_t>(row[9].as<long long>());
      out.push_back(s);
    }
    return out;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Sensor configuration query failed!");
  }
}

MeasurandInfo PostgreSQLObsDB::getMeasurandInfo(
    const EngineParametersPtr& /* engineParameters */) const
{
  try
  {
    MeasurandInfo ret;

    std::string sqlStmt =
        "select "
        "measurand_id,measurand_code,aggregate_period,aggregate_function,combined_code,instant_"
        "value,measurand_name,measurand_desc,base_phenomenon,measurand_period,measurand_layer,"
        "standard_level,measurand_unit from measurands_v1";

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    auto result_set = itsDB.executeNonTransaction(sqlStmt);
    //    auto producers = engineParameters->producerGroups.getProducerGroups();
    readMeasurands(result_set, ret);

    // Producers
    sqlStmt =
        "select distinct measurand_id,producer_id from configurations_v2 order by measurand_id asc";

    if (itsDebug)
      std::cout << "PostgreSQL: " << sqlStmt << '\n';

    result_set = itsDB.executeNonTransaction(sqlStmt);
    readMeasurandProducers(result_set, ret);

    // Translations
    sqlStmt =
        "select measurand_id,language_code, measurand_label,measurand_name,measurand_long_name "
        "from measurand_v1l";
    result_set = itsDB.executeNonTransaction(sqlStmt);
    readMeasurandTranslations(result_set, ret);

    // WEATHER_DATA_QC table parameters from MEASURAND_t1
    sqlStmt =
        "select measurand_code,measurand_name,unit_symbol,measurand_label,language_code from "
        "MEASURAND_T1";
    result_set = itsDB.executeNonTransaction(sqlStmt);
    readQCMeasurands(result_set, ret);

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Fmi::DateTime PostgreSQLObsDB::getLatestDataUpdateTime(const std::string& tablename,
                                                       const Fmi::DateTime& from,
                                                       const std::string& producer_ids,
                                                       const std::string& /*measurand_ids */) const
{
  try
  {
    Fmi::DateTime ret = Fmi::DateTime::NOT_A_DATE_TIME;

    const auto& starttime = from;
    auto endtime = Utils::utc_second_clock();
    std::string sqlStmt;
    if (tablename == OBSERVATION_DATA_TABLE)
    {
      // Same value as MAX(modified_last) over observation_data_r1, but MAX() over the view joins
      // every row modified in the window before aggregating (3-4 s for one day). The view is a
      // UNION ALL of three branches. The second one reads the same observation_data_v2 rows as
      // the first with extra conditions, so the maximum is the greater of the newest visible
      // rows in the first (observation_data_v2, storage 462) and third (minute_data_v2, storage
      // 483) branches, found newest first through the modified_last indexes (a few ms).
      // NOTE: this repeats the view definition. If the view changes, this must change too.
      const std::string producer_condition =
          (producer_ids.empty() ? "" : " AND c.producer_id IN (" + producer_ids + ")");
      const auto branch = [&](const char* table, int storage_id)
      {
        return fmt::format(
            "(SELECT d.modified_last FROM {0} d "
            "JOIN observation_v1 o ON o.observation_id = d.observation_id AND o.storage_id = {1} "
            "JOIN observation_configuration_v1 c ON c.observation_id = d.observation_id "
            "AND c.access_policy = 0 AND d.data_time >= c.configuration_start "
            "AND d.data_time <= c.configuration_end{2} "
            "WHERE d.modified_last IS NOT NULL AND d.modified_last >= '{3}' "
            "AND d.modified_last <= '{4}' ORDER BY d.modified_last DESC LIMIT 1)",
            table,
            storage_id,
            producer_condition,
            Fmi::to_iso_extended_string(starttime),
            Fmi::to_iso_extended_string(endtime));
      };
      sqlStmt = "select EXTRACT(EPOCH FROM date_trunc('seconds', GREATEST(" +
                branch("observation_data_v2", 462) + ", " + branch("minute_data_v2", 483) +
                ")))";
    }
    else if (tablename == WEATHER_DATA_QC_TABLE)
    {
      // MAX() over the view joins every row modified in the window (3.9 s for one day), the
      // newest row first through the modified_last indexes stops at the first match (8 ms).
      // IS NOT NULL is needed since NULLs sort first in descending order.
      sqlStmt =
          "select EXTRACT(EPOCH FROM date_trunc('seconds', modified_last)) from "
          "weather_data_qc where modified_last IS NOT NULL AND modified_last >='" +
          Fmi::to_iso_extended_string(starttime) + "' AND modified_last <='" +
          Fmi::to_iso_extended_string(endtime) + "' ORDER BY modified_last DESC LIMIT 1";
    }
    else if (tablename == FLASH_DATA_TABLE)
      sqlStmt =
          "select EXTRACT(EPOCH FROM MAX(date_trunc('seconds', modified_last))) from flashdata "
          "where modified_last IS NOT NULL AND modified_last >='" +
          Fmi::to_iso_extended_string(starttime) + "' AND modified_last <='" +
          Fmi::to_iso_extended_string(endtime) + "'";

    // std::cout << "PostgreSQL::getLatestDataUpdateTime: " << sqlStmt << '\n';

    pqxx::result result_set = itsDB.executeNonTransaction(sqlStmt);

    for (auto row : result_set)
    {
      if (!row[0].is_null())
      {
        int epoch = as_int(row[0]);
        ret = epoch2ptime(epoch);
      }
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
