#include "SpatiaLite.h"
#include "DBQueryUtils.h"
#include "DatabaseDriverInfo.h"
#include "ExternalAndMobileDBInfo.h"
#include "InsertStatus.h"
#include "Keywords.h"
#include "MeasurandPeriods.h"
#include "ObservationMemoryCache.h"
#include "ParameterMap.h"
#include "QueryMapping.h"
#include "RoadAndForeignIds.h"
#include "Settings.h"
#include "SpatiaLiteCacheParameters.h"
#include "SpatiaLiteOptions.h"
#include "StationInfo.h"
#include "Utils.h"
#include <boost/chrono.hpp>
#include <boost/date_time/posix_time/posix_time.hpp>
#include <boost/thread.hpp>
#include <fmt/format.h>
#include <macgyver/Cancellation.h>
#include <macgyver/Exception.h>
#include <macgyver/Join.h>
#include <macgyver/LocalDateTime.h>
#include <macgyver/StringConversion.h>
#include <macgyver/TimeZones.h>
#include <spine/Convenience.h>
#include <spine/Parameter.h>
#include <spine/Reactor.h>
#include <spine/Thread.h>
#include <spine/Value.h>
#include <timeseries/DataFilter.h>
#include <timeseries/RequestLimits.h>
#include <timeseries/TimeSeriesGenerator.h>
#include <timeseries/TimeSeriesGeneratorOptions.h>
#include <timeseries/TimeSeriesInclude.h>
#include <timeseries/TimeSeriesTypes.h>
#include <algorithm>
#include <ctime>
#include <exception>
#include <iostream>
#include <iterator>
#include <limits>
#include <list>
#include <locale>
#include <map>
#include <numeric>
#include <optional>
#include <unistd.h>  // for access()
#include <utility>

#ifdef __llvm__
#pragma clang diagnostic push
// Exceptions have unused parameters here
#pragma clang diagnostic ignored "-Wunused-exception-parameter"
// long long should be allowed
#pragma clang diagnostic ignored "-Wc++98-compat-pedantic"
#endif

using namespace std;

using Fmi::DateTime;
using Fmi::LocalDateTime;
using Fmi::date_time::from_time_t;

namespace
{
const Fmi::DateTime ptime_epoch_start = from_time_t(0);

// SQLite calls the progress handler every this many virtual machine instructions, some tens
// of microseconds
const int progress_interval = 1000;

// Progress handler: breaks off the statement of a cancelled request (Fmi::CancellationToken),
// which then fails with SQLITE_INTERRUPT. The check marks the request interrupted, so the
// server answers it with a 503. Background tasks filling the cache have no token and are
// not interrupted. No exception may pass through SQLite.
int interrupt_if_cancelled(void* /* unused */)
{
  try
  {
    Fmi::check_cancelled();
    return 0;
  }
  catch (...)
  {
    return 1;
  }
}

// Busy handler: waits for a lock held by another connection as sqlite3_busy_timeout() would,
// but stops waiting once the request has been cancelled
int wait_unless_cancelled(void* theTimeout, int theCount)
{
  static const int delays[] = {1, 2, 5, 10, 15, 20, 25, 25, 25, 50, 50, 100};
  static const int totals[] = {0, 1, 3, 8, 18, 33, 53, 78, 103, 128, 178, 228};
  const int ndelays = static_cast<int>(sizeof(delays) / sizeof(delays[0]));
  const int timeout = *static_cast<const int*>(theTimeout);

  int delay = delays[ndelays - 1];
  int prior = totals[ndelays - 1] + delay * (theCount - (ndelays - 1));
  if (theCount < ndelays)
  {
    delay = delays[theCount];
    prior = totals[theCount];
  }
  if (prior + delay > timeout)
  {
    delay = timeout - prior;
    if (delay <= 0)
      return 0;
  }

  try
  {
    Fmi::check_cancelled();
    boost::this_thread::sleep_for(boost::chrono::milliseconds(delay));
    Fmi::check_cancelled();
    return 1;
  }
  catch (...)
  {
    // Cancelled or interrupted
    return 0;
  }
}

// Throw if a sqlite3 result code indicates a failure. sqlite3pp::command::execute() and
// sqlite3pp::transaction::commit() do not throw, they only return the result code.
void check_sqlite_result(int rc, const char* errmsg)
{
  if (rc == SQLITE_OK || rc == SQLITE_ROW)
    return;

  Fmi::Exception ex(BCP, "SQLite command failed");
  ex.addParameter("sqlite result code", Fmi::to_string(rc));
  ex.addParameter("sqlite error", errmsg != nullptr ? errmsg : sqlite3_errstr(rc));
  throw ex;
}

// should use std::time_t or long here, but sqlitepp does not support it. Luckily intel 64-bit int
// is 8 bytes
int to_epoch(const Fmi::DateTime &pt)
{
  if (pt.is_not_a_date_time())
    return 0;

  auto ret = (pt - ptime_epoch_start).total_seconds();
  if (ret > std::numeric_limits<int>::max())
    ret = std::numeric_limits<int>::max();
  return ret;
}

// A location is valid until the next one of the station. If the next one arrives late, the
// earlier location is not read again with its new end time, since it ends before the period which
// is read. Without this it would remain valid.
void endMovingLocations(sqlite3pp::database &db)
{
  const std::string next_sdate =
      "(SELECT MIN(m.sdate) FROM moving_locations m WHERE "
      "m.station_id = moving_locations.station_id AND m.sdate > moving_locations.sdate)";
  sqlite3pp::command cmd(db,
                         ("UPDATE moving_locations SET edate = " + next_sdate +
                          " - 1 WHERE edate >= " + next_sdate)
                             .c_str());
  check_sqlite_result(cmd.execute(), db.error_msg());
}

}  // namespace

namespace SmartMet
{
// Mutex for write operations - otherwise you get table locked errors
// in MULTITHREAD-mode.

namespace
{
Spine::MutexType write_mutex;
}

namespace Engine
{
namespace Observation
{
using namespace Utils;

namespace
{
// Bind and execute a single data item in fillDataCache (factored out to reduce nesting depth).
void bindDataItem(sqlite3pp::command &cmd,
                  const DataItem &data,
                  int data_time,
                  int modified_last)
{
  cmd.bind(":fmisid", data.fmisid);
  cmd.bind(":sensor_no", data.sensor_no);
  cmd.bind(":data_time", data_time);
  cmd.bind(":measurand_id", data.measurand_id);
  cmd.bind(":producer_id", data.producer_id);
  cmd.bind(":measurand_no", data.measurand_no);
  if (data.data_value)
    cmd.bind(":data_value", *data.data_value);
  else
    cmd.bind(":data_value");  // NULL
  cmd.bind(":data_quality", data.data_quality);
  if (data.data_source >= 0)
    cmd.bind(":data_source", data.data_source);
  else
    cmd.bind(":data_source");  // NULL
  cmd.bind(":modified_last", modified_last);
}

// Build the per-item INSERT SQL and bind+execute it for fillMobileExternalDataCache.
// Geometry is embedded inline because SQLite geometry parameters require WKT string injection.
void bindAndExecuteMobileExternalItem(sqlite3pp::database &db,
                                      const MobileExternalDataItem &item,
                                      const std::string &tableName,
                                      const std::string &srid)
{
  const std::string lon = Fmi::to_string("%.10g", item.longitude);
  const std::string lat = Fmi::to_string("%.10g", item.latitude);
  const std::string obs_location = "GeomFromText('POINT(" + lon + " " + lat + ")', " + srid + ")";

  // The table has no primary key, hence an earlier version of the observation is removed
  // explicitly. Otherwise an observation read again would be cached next to the original one.
  const std::string deleteStmt = "DELETE FROM " + tableName +
                                 " WHERE prod_id = :prod_id AND mid = :mid AND"
                                 " data_time = :data_time AND X(geom) = " +
                                 lon + " AND Y(geom) = " + lat;
  sqlite3pp::command delete_cmd(db, deleteStmt.c_str());
  delete_cmd.bind(":prod_id", item.prod_id);
  delete_cmd.bind(":mid", item.mid);
  delete_cmd.bind(":data_time", to_epoch(item.data_time));
  auto delete_rc = delete_cmd.execute();
  check_sqlite_result(delete_rc, db.error_msg());

  const std::string sqlStmt =
      "INSERT OR IGNORE INTO " + tableName +
      " (prod_id, station_id, dataset_id, data_level, mid, sensor_no,"
      " data_time, data_value, data_value_txt, data_quality, ctrl_status,"
      " created, altitude, geom)"
      " VALUES (:prod_id, :station_id, :dataset_id, :data_level, :mid, :sensor_no,"
      " :data_time, :data_value, :data_value_txt, :data_quality, :ctrl_status,"
      " :created, :altitude, " +
      obs_location + ")";

  sqlite3pp::command cmd(db, sqlStmt.c_str());
  cmd.bind(":prod_id", item.prod_id);
  if (item.station_id)
    cmd.bind(":station_id", *item.station_id);
  else
    cmd.bind(":station_id");
  if (item.dataset_id)
    cmd.bind(":dataset_id", *item.dataset_id, sqlite3pp::nocopy);
  else
    cmd.bind(":dataset_id");
  if (item.data_level)
    cmd.bind(":data_level", *item.data_level);
  else
    cmd.bind(":data_level");
  cmd.bind(":mid", item.mid);
  if (item.sensor_no)
    cmd.bind(":sensor_no", *item.sensor_no);
  else
    cmd.bind(":sensor_no");
  cmd.bind(":data_time", to_epoch(item.data_time));
  cmd.bind(":data_value", item.data_value);
  if (item.data_value_txt)
    cmd.bind(":data_value_txt", *item.data_value_txt, sqlite3pp::nocopy);
  else
    cmd.bind(":data_value_txt");
  if (item.data_quality)
    cmd.bind(":data_quality", *item.data_quality);
  else
    cmd.bind(":data_quality");
  if (item.ctrl_status)
    cmd.bind(":ctrl_status", *item.ctrl_status);
  else
    cmd.bind(":ctrl_status");
  cmd.bind(":created", to_epoch(item.created));
  if (item.altitude)
    cmd.bind(":altitude", *item.altitude);
  else
    cmd.bind(":altitude");
  auto rc = cmd.execute();
  check_sqlite_result(rc, db.error_msg());
  cmd.reset();
}

// Select the database columns of the requested flash parameters, and collect the result
// positions of the data and special parameters. Returns the comma separated column list.
std::string flashQueryParameters(const Settings &settings,
                                 const ParameterMap &parameterMap,
                                 const std::string &stationtype,
                                 map<string, int> &timeseriesPositions,
                                 map<string, int> &specialPositions,
                                 map<string, int> &databaseColumns)
{
  string param;
  unsigned int param_pos = 0;
  int column_pos = 5;  // stroke_time, stroke_time_fraction, flash_id, longitude, latitude first
  for (const Spine::Parameter &p : settings.parameters)
  {
    std::string name = p.name();
    boost::to_lower(name, std::locale::classic());
    if (not_special(p))
    {
      if (!parameterMap.getParameter(name, stationtype).empty())
      {
        std::string pname = parameterMap.getParameter(name, stationtype);
        boost::to_lower(pname, std::locale::classic());
        timeseriesPositions[pname] = param_pos;
        databaseColumns[pname] = column_pos++;
        param += pname + ",";
      }
    }
    else
    {
      specialPositions[name] = param_pos;
    }
    param_pos++;
  }
  return param;
}

// Location conditions of the flash data query
std::string flashLocationConditions(const Settings &settings)
{
  std::string conditions;

  if (!settings.taggedLocations.empty())
  {
    for (const auto &tloc : settings.taggedLocations)
    {
      if (tloc.loc->type == Spine::Location::CoordinatePoint)
      {
        std::string lon = Fmi::to_string(tloc.loc->longitude);
        std::string lat = Fmi::to_string(tloc.loc->latitude);
        // tloc.loc->radius in kilometers and PtDistWithin uses meters
        std::string radius = Fmi::to_string(tloc.loc->radius * 1000);
        conditions += " AND PtDistWithin((SELECT GeomFromText('POINT(" + lon + " " + lat +
                      ")', 4326)), flash.stroke_location, " + radius + ") = 1 ";
      }
      if (tloc.loc->type == Spine::Location::BoundingBox && settings.boundingBox.empty())
      {
        std::string bboxString = tloc.loc->name;
        Spine::BoundingBox bbox(bboxString);

        conditions += "AND MbrWithin(flash.stroke_location, BuildMbr(" +
                      Fmi::to_string(bbox.xMin) + ", " + Fmi::to_string(bbox.yMin) + ", " +
                      Fmi::to_string(bbox.xMax) + ", " + Fmi::to_string(bbox.yMax) + ")) ";
      }
    }
  }
  if (!settings.boundingBox.empty())
  {
    conditions += "AND MbrWithin(flash.stroke_location, BuildMbr(" +
                  Fmi::to_string(settings.boundingBox.at("minx")) + ", " +
                  Fmi::to_string(settings.boundingBox.at("miny")) + ", " +
                  Fmi::to_string(settings.boundingBox.at("maxx")) + ", " +
                  Fmi::to_string(settings.boundingBox.at("maxy")) + ")) ";
  }

  return conditions;
}

// Value of a column of a SQLite query
TS::Value sqliteColumnValue(sqlite3pp::query::rows &row, int i)
{
  int data_type = row.column_type(i);
  TS::Value temp;
  if (data_type == SQLITE_TEXT)
    temp = row.get<std::string>(i);
  else if (data_type == SQLITE_FLOAT)
    temp = row.get<double>(i);
  else if (data_type == SQLITE_INTEGER)
    temp = row.get<int>(i);
  return temp;
}

// Value of a column of the mobile and external data cache query
TS::Value mobileColumnValue(sqlite3pp::query::rows &row,
                            int i,
                            const std::string &column_name,
                            const Fmi::TimeZonePtr &zone,
                            Fmi::LocalDateTime &timestep)
{
  int data_type = row.column_type(i);
  TS::Value value = TS::None();
  if (data_type == SQLITE_TEXT)
  {
    auto data_value = row.get<std::string>(i);
    value = data_value;
  }
  else if (data_type == SQLITE_FLOAT)
  {
    value = row.get<double>(i);
  }
  else if (data_type == SQLITE_INTEGER)
  {
    if (column_name == "data_time" || column_name == "created")
    {
      time_t data_time = row.get<int>(i);
      Fmi::DateTime pt = Fmi::date_time::from_time_t(data_time);
      Fmi::LocalDateTime ldt(pt, zone);
      value = ldt;
      if (column_name == "data_time")
        timestep = ldt;
    }
    else if (column_name != "prod_id" && column_name != "station_id" &&
             column_name != "data_level" && column_name != "mid" && column_name != "sensor_no" &&
             column_name != "data_quality" && column_name != "ctrl_status")
      value = row.get<double>(i);
    else
      value = row.get<int>(i);
  }
  return value;
}

// Magnetometer parameter positions and measurands of a request
struct MagnetometerParameters
{
  std::set<std::string> measurand_ids;
  std::map<std::string, int> timeseriesPositions;
  std::set<int> data_independent_positions;
};

// Collect the measurands and the result positions of the requested magnetometer parameters
MagnetometerParameters collectMagnetometerParameters(const Settings &settings,
                                                     const ParameterMapPtr &parameterMap)
{
  MagnetometerParameters ret;
  unsigned int pos = 0;
  for (const auto &p : settings.parameters)
  {
    std::string name = p.name();
    boost::to_lower(name, std::locale::classic());

    auto sparam = parameterMap->getParameter(name, MAGNETO_PRODUCER);

    if (!sparam.empty())
      ret.measurand_ids.insert(sparam);

    ret.timeseriesPositions[name] = pos;
    if (name == "fmisid" || name == "magnetometer_id" || name == "stationlon" ||
        name == "stationlat" || name == "elevation" || name == "stationtype")
      ret.data_independent_positions.insert(pos);

    pos++;
  }
  return ret;
}

// SQL statement for fetching magnetometer data of the given stations
std::string magnetometerSql(const Settings &settings, const std::string &fmisids)
{
  // Starttime & endtime
  auto starttime = to_epoch(settings.starttime);
  auto endtime = to_epoch(settings.endtime);

  std::string sqlStmt =
      "SELECT station_id, magnetometer, level, data_time, x as magneto_x, y as magneto_y, "
      "z as magneto_z, t as magneto_t, f as magneto_f, data_quality from magnetometer_data "
      "where ";
  if (starttime == endtime)
    sqlStmt += ("data_time = " + Fmi::to_string(starttime));
  else
    sqlStmt +=
        ("data_time BETWEEN " + Fmi::to_string(starttime) + " AND " + Fmi::to_string(endtime));
  sqlStmt += (" AND station_id IN (" + fmisids + ") AND magnetometer NOT IN ('NUR2','GAS1')");
  if (settings.dataFilter.exist("data_quality"))
    sqlStmt += (" AND " + settings.dataFilter.getSqlClause("data_quality", "data_quality"));
  return sqlStmt;
}

// One row of the magnetometer_data table
struct MagnetometerRow
{
  int fmisid = 0;
  TS::Value magnetometer_id;
  int level = 0;
  Fmi::DateTime data_time;
  TS::Value magneto_x;
  TS::Value magneto_y;
  TS::Value magneto_z;
  TS::Value magneto_t;
  TS::Value magneto_f;
  TS::Value data_quality = TS::None();
};

// Parse a magnetometer_data row, null values become TS::None()
MagnetometerRow parseMagnetometerRow(sqlite3pp::query::rows &row)
{
  MagnetometerRow d;
  d.fmisid = row.get<int>(0);
  d.magnetometer_id = row.get<std::string>(1);
  d.level = row.get<int>(2);
  time_t epoch_time = row.get<int>(3);
  d.data_time = Fmi::date_time::from_time_t(epoch_time);
  if (row.column_type(4) != SQLITE_NULL)
    d.magneto_x = row.get<double>(4);
  if (row.column_type(5) != SQLITE_NULL)
    d.magneto_y = row.get<double>(5);
  if (row.column_type(6) != SQLITE_NULL)
    d.magneto_z = row.get<double>(6);
  if (row.column_type(7) != SQLITE_NULL)
    d.magneto_t = row.get<double>(7);
  if (row.column_type(8) != SQLITE_NULL)
    d.magneto_f = row.get<double>(8);
  if (row.column_type(9) != SQLITE_NULL)
    d.data_quality = row.get<int>(9);
  return d;
}

// Append the values of a magnetometer row to the requested time series of its station
void emitMagnetometerValues(TS::TimeSeriesVector &result,
                            const std::map<std::string, int> &positions,
                            const Fmi::LocalDateTime &localtime,
                            const MagnetometerRow &row,
                            const MagnetometerParamNames &names,
                            const Spine::Station &s)
{
  auto emit = [&](const std::string &name, const TS::Value &value)
  {
    auto it = positions.find(name);
    if (it != positions.end())
      result[it->second].push_back(TS::TimedValue(localtime, value));
  };
  emit(names.x, row.magneto_x);
  emit(names.y, row.magneto_y);
  emit(names.z, row.magneto_z);
  emit(names.t, row.magneto_t);
  emit(names.f, row.magneto_f);
  emit("data_quality", row.data_quality);
  emit("fmisid", TS::Value{row.fmisid});
  emit("magnetometer_id", row.magnetometer_id);
  emit("stationlon", TS::Value{s.longitude});
  emit("stationlat", TS::Value{s.latitude});
  emit("elevation", TS::Value{s.elevation});
  emit("stationtype", TS::Value{s.type});
}

// Set data of each station for each valid timestep, missing values become TS::None() unless
// the parameter does not depend on data
void fillMagnetometerTimestepData(
    const std::map<int, TS::TimeSeriesVectorPtr> &fmisid_results,
    const std::map<int, std::set<Fmi::LocalDateTime>> &valid_timesteps_per_fmisid,
    const std::set<int> &data_independent_positions,
    TS::TimeSeriesVector &ret)
{
  for (const auto &item : fmisid_results)
  {
    auto fmisid = item.first;
    const auto &valid_timesteps = valid_timesteps_per_fmisid.at(fmisid);
    const auto &ts_vector = *item.second;
    for (unsigned int i = 0; i < ts_vector.size(); i++)
    {
      const auto &ts = ts_vector.at(i);
      std::map<Fmi::LocalDateTime, TS::TimedValue> data;
      for (const auto &timed_value : ts)
        data.insert(std::make_pair(timed_value.time, timed_value));

      for (const auto &timestep : valid_timesteps)
      {
        auto it = data.find(timestep);
        if (it != data.end())
          ret.at(i).push_back(it->second);
        else if (data_independent_positions.find(i) != data_independent_positions.end())
          ret.at(i).push_back(ts.at(0));
        else
          ret.at(i).push_back(TS::TimedValue(timestep, TS::None()));
      }
    }
  }
}
}  // namespace

// Results read from the sqlite database

LocationDataItems SpatiaLite::readObservationDataFromDB(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const QueryMapping &qmap,
    const std::set<std::string> &stationgroup_codes)
{
  try
  {
    LocationDataItems ret;

    if (qmap.measurandIds.empty())  // Safety check, has happened
      return ret;

    auto station_ids =
        buildStationList(stations, stationgroup_codes, stationInfo, settings.requestLimits);

    if (station_ids.empty())
      return ret;

    // Reject requests which would read too many rows before running the query. The period
    // includes the aggregation intervals, and all raw values are read regardless of the
    // requested timestep.
    MeasurandPeriods::check_request_limits(settings, qmap.measurandIds, station_ids.size());

    auto measurandsql = Fmi::join(qmap.measurandIds);
    auto stationsql = Fmi::join(station_ids);
    auto producersql = Fmi::join(settings.producer_ids);

    auto starttime = to_epoch(settings.starttime);
    auto endtime = to_epoch(settings.endtime);

    std::string sqlStmt =
        "SELECT data.fmisid AS fmisid, data.sensor_no AS sensor_no, data.data_time AS obstime, "
        "measurand_id, measurand_no, data_value, data_quality, data_source FROM observation_data "
        "data "
        "WHERE data.fmisid IN (" +
        stationsql +
        ") "
        "AND data.data_time";

    if (starttime == endtime)
      sqlStmt += "=" + Fmi::to_string(starttime);
    else
      sqlStmt += " BETWEEN " + Fmi::to_string(starttime) + " AND " + Fmi::to_string(endtime);

    sqlStmt += " AND data.measurand_id IN (" + measurandsql + ") ";
    if (!producersql.empty())
      sqlStmt += ("AND data.producer_id IN (" + producersql + ") ");

    sqlStmt += getSensorQueryCondition(qmap.sensorNumberToMeasurandIds);
    sqlStmt += "AND " + settings.dataFilter.getSqlClause("data_quality", "data.data_quality") +
               "ORDER BY fmisid ASC, obstime ASC";

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqlStmt << '\n';

    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    std::set<int> fmisids;
    std::set<Fmi::DateTime> obstimes;

    for (const auto row : qry)
    {
      LocationDataItem obs;
      time_t epoch_time = row.get<int>(2);
      obs.data.data_time = Fmi::date_time::from_time_t(epoch_time);
      obs.data.fmisid = row.get<int>(0);
      obs.data.sensor_no = row.get<int>(1);
      obs.data.measurand_id = row.get<int>(3);
      obs.data.measurand_no = row.get<int>(4);
      if (row.column_type(5) != SQLITE_NULL)
        obs.data.data_value = row.get<double>(5);
      if (row.column_type(6) != SQLITE_NULL)
        obs.data.data_quality = row.get<int>(6);
      if (row.column_type(7) != SQLITE_NULL)
        obs.data.data_source = row.get<int>(7);

      try
      {
        // Get latitude, longitude, elevation from station info. The databases may contain
        // observations outside the validity interval of the station, in which case we will not get
        // location information for the observation.
        const Spine::Station &s =
            stationInfo.getStation(obs.data.fmisid, stationgroup_codes, obs.data.data_time);
        obs.latitude = s.latitude;
        obs.longitude = s.longitude;
        obs.elevation = s.elevation;
        obs.stationtype = s.type;
      }
      catch (...)
      {
      }

      ret.emplace_back(obs);

      fmisids.insert(obs.data.fmisid);
      obstimes.insert(obs.data.data_time);

      check_request_limit(
          settings.requestLimits, fmisids.size(), TS::RequestLimitMember::LOCATIONS);
      check_request_limit(
          settings.requestLimits, obstimes.size(), TS::RequestLimitMember::TIMESTEPS);
      check_request_limit(settings.requestLimits, ret.size(), TS::RequestLimitMember::ELEMENTS);
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading observations from sqlite database failed!");
  }
}

SpatiaLite::SpatiaLite(const std::string &spatialiteFile, const SpatiaLiteCacheParameters &options)
    : CommonDatabaseFunctions(options.stationtypeConfig, options.parameterMap),
      itsMaxInsertSize(options.maxInsertSize),
      itsExternalAndMobileProducerConfig(options.externalAndMobileProducerConfig)
{
  try
  {
    srid = "4326";

    // Enabling shared cache may decrease read performance:
    // https://manski.net/2012/10/sqlite-performance/
    // However, for a single shared db it may be better to share:
    // https://github.com/mapnik/mapnik/issues/797

    itsReadOnly = (access(spatialiteFile.c_str(), W_OK) != 0);

    if (itsReadOnly)
    {
      // The immutable option prevents shm/wal files from being created, but can apparently
      // only be specified using the URI format. Additionally, mode=ro must be in the flags
      // option, not as a mode=ro query. Strange, but works (requires sqlite >= 3.15)
      itsDB.connect(
          fmt::format("file:{}?immutable=1", spatialiteFile).c_str(),
          SQLITE_OPEN_READONLY | SQLITE_OPEN_URI | SQLITE_OPEN_PRIVATECACHE | SQLITE_OPEN_NOMUTEX);
    }
    else
    {
      itsDB.connect(spatialiteFile.c_str(),
                    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_PRIVATECACHE |
                        SQLITE_OPEN_NOMUTEX);
    }

    // Statements and waits for locks of the requests which are cancelled are broken off
    itsBusyTimeout = options.sqlite.timeout;
    ::sqlite3_busy_handler(itsDB.sqlite3_handle(), wait_unless_cancelled, &itsBusyTimeout);
    ::sqlite3_progress_handler(
        itsDB.sqlite3_handle(), progress_interval, interrupt_if_cancelled, nullptr);

    // Default is fully synchronous (2), with WAL normal (1) is supposedly
    // better, for best speed we
    // choose off (0), since this is only a cache.
    //    options += " synchronous=" + synchronous;
    cache = sqlite_api::spatialite_alloc_connection();
    sqlite_api::spatialite_init_ex(itsDB.sqlite3_handle(), cache, 0);

    std::string journalModePragma = "PRAGMA journal_mode=" + options.sqlite.journal_mode;
    itsDB.execute(journalModePragma.c_str());

    std::string mmapSizePragma = "PRAGMA mmap_size=" + Fmi::to_string(options.sqlite.mmap_size);
    itsDB.execute(mmapSizePragma.c_str());

    std::string synchronousPragma = "PRAGMA synchronous=" + options.sqlite.synchronous;
    itsDB.execute(synchronousPragma.c_str());

    std::string autoVacuumPragma = "PRAGMA auto_vacuum=" + options.sqlite.auto_vacuum;
    itsDB.execute(autoVacuumPragma.c_str());

    std::string threadsPragma = "PRAGMA threads=" + Fmi::to_string(options.sqlite.threads);
    itsDB.execute(threadsPragma.c_str());

    std::string walSizePragma =
        "PRAGMA wal_autocheckpoint=" + Fmi::to_string(options.sqlite.wal_autocheckpoint);
    itsDB.execute(walSizePragma.c_str());

    std::string tempStorePragma = "PRAGMA temp_store=" + options.sqlite.temp_store;
    itsDB.execute(tempStorePragma.c_str());

    std::string sharedCachePragma =
        "PRAGMA schared_cache=" + Fmi::to_string(static_cast<int>(options.sqlite.shared_cache));
    itsDB.execute(sharedCachePragma.c_str());

    std::string readUncommittedPragma =
        "PRAGMA read_uncommitted=" +
        Fmi::to_string(static_cast<int>(options.sqlite.read_uncommitted));
    itsDB.execute(readUncommittedPragma.c_str());

    if (options.sqlite.cache_size != 0)
    {
      std::string cacheSizePragma =
          "PRAGMA cache_size=" + Fmi::to_string(options.sqlite.cache_size);
      itsDB.execute(cacheSizePragma.c_str());
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Connecting database '" + spatialiteFile + "' failed!");
  }
}

void SpatiaLite::execute(sqlite3pp::command& cmd) const
{
  auto rc = cmd.execute();
  check_sqlite_result(rc, itsDB.error_msg());
}

void SpatiaLite::commit(sqlite3pp::transaction& xct) const
{
  auto rc = xct.commit();
  check_sqlite_result(rc, itsDB.error_msg());
}

SpatiaLite::~SpatiaLite()
{
  sqlite_api::spatialite_cleanup_ex(cache);
};

void SpatiaLite::createTables(const std::set<std::string> &tables)
{
  try
  {
    if (itsReadOnly)
      return;

    // No locking needed during initialization phase
    initSpatialMetaData();
    if (tables.find(OBSERVATION_DATA_TABLE) != tables.end())
    {
      createObservationDataTable();
      createMovingLocationsDataTable();
    }
    if (tables.find(WEATHER_DATA_QC_TABLE) != tables.end())
      createWeatherDataTable();
    if (tables.find(FLASH_DATA_TABLE) != tables.end())
      createFlashDataTable();
    if (tables.find(ROADCLOUD_DATA_TABLE) != tables.end())
      createRoadCloudDataTable();
    if (tables.find(NETATMO_DATA_TABLE) != tables.end())
      createNetAtmoDataTable();
    if (tables.find(FMI_IOT_DATA_TABLE) != tables.end())
      createFmiIoTDataTable();
    if (tables.find(TAPSI_QC_DATA_TABLE) != tables.end())
      createTapsiQcDataTable();
    if (tables.find(MAGNETOMETER_DATA_TABLE) != tables.end())
      createMagnetometerDataTable();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of database tables failed!");
  }
}

// ----------------------------------------------------------------------
/*!
 * \brief Shutdown connections
 */
// ----------------------------------------------------------------------

void SpatiaLite::shutdown()
{
  // We let the SpatiaLiteConnectionPool print just one message
  // std::cout << "  -- Shutdown requested (SpatiaLite)\n";
}

void SpatiaLite::createMovingLocationsDataTable()
{
  try
  {
    itsDB.execute(
        "CREATE TABLE IF NOT EXISTS moving_locations("
        "station_id INTEGER NOT NULL, "
        "sdate INTEGER NOT NULL, "
        "edate INTEGER NOT NULL, "
        "lon REAL, "
        "lat REAL, "
        "elev INTEGER,"
        "PRIMARY KEY (station_id, sdate, edate))");

    // Delete redundant old indices, primary key should be preferred
    itsDB.execute("DROP INDEX IF EXISTS moving_locations_station_id_idx");
    itsDB.execute("DROP INDEX IF EXISTS moving_locations_sdate_idx");
    itsDB.execute("DROP INDEX IF EXISTS moving_locations_edate_idx");

    // Older versions left the open ended location in the cache once the station had moved on
    itsDB.execute(
        "DELETE FROM moving_locations WHERE EXISTS (SELECT 1 FROM moving_locations m WHERE "
        "m.station_id = moving_locations.station_id AND m.sdate = moving_locations.sdate AND "
        "m.edate < moving_locations.edate)");
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of observation_data table failed!");
  }
}

void SpatiaLite::createObservationDataTable()
{
  try
  {
    itsDB.execute(
        "CREATE TABLE IF NOT EXISTS observation_data("
        "fmisid INTEGER NOT NULL, "
        "sensor_no INTEGER NOT NULL, "
        "data_time INTEGER NOT NULL, "
        "measurand_id INTEGER NOT NULL,"
        "producer_id INTEGER NOT NULL,"
        "measurand_no INTEGER NOT NULL,"
        "data_value REAL, "
        "data_quality INTEGER, "
        "data_source INTEGER, "
        "modified_last INTEGER NOT NULL DEFAULT 0, "
        "PRIMARY KEY (fmisid, data_time, measurand_id, producer_id, measurand_no, sensor_no))");

    // Delete redundant old indices, primary key should be preferred
    itsDB.execute("DROP INDEX IF EXISTS observation_data_data_time_idx");
    itsDB.execute("DROP INDEX IF EXISTS observation_data_fmisid_idx");

    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS observation_data_modified_last_idx ON "
        "observation_data(modified_last);");
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of observation_data table failed!");
  }

  bool data_source_column_exists = false;
  bool modified_last_column_exists = false;
  try
  {
    sqlite3pp::query qry(itsDB, "PRAGMA table_info(observation_data)");
    for (auto row : qry)
    {
      if (row.get<std::string>(1) == "data_source")
        data_source_column_exists = true;
      else if (row.get<std::string>(1) == "modified_last")
        modified_last_column_exists = true;
    }
  }
  catch (const std::exception &e)
  {
    throw Fmi::Exception::Trace(BCP, "PRAGMA table_info failed!");
  }

  if (!data_source_column_exists)
  {
    try
    {
      itsDB.execute("ALTER TABLE observation_data ADD COLUMN data_source INTEGER");
    }
    catch (const std::exception &e)
    {
      throw Fmi::Exception::Trace(BCP,
                                  "Failed to add data_source column to observation_data TABLE!");
    }
  }

  // if we expand an old table, we just make an educated guess for the modified_last column
  if (!modified_last_column_exists)
  {
    try
    {
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] Adding modified_last column to observation_data table" << '\n';
      itsDB.execute(
          "ALTER TABLE observation_data ADD COLUMN modified_last INTEGER NOT NULL DEFAULT 0");
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] ... Updating all modified_last columns in observation_data table"
                << '\n';
      itsDB.execute("UPDATE observation_data SET modified_last=data_time");
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] ... Creating modified_last index in observation_data table"
                << '\n';
      itsDB.execute(
          "CREATE INDEX observation_data_modified_last_idx ON observation_data(modified_last)");
      std::cout << Spine::log_time_str() << " [SpatiaLite] modified_last processing done" << '\n';
    }
    catch (const std::exception &e)
    {
      throw Fmi::Exception::Trace(BCP,
                                  "Failed to add modified_last column to observation_data TABLE!");
    }
  }
}

void SpatiaLite::createWeatherDataTable()
{
  try
  {
    // Crate similar table as for observation_data
    itsDB.execute(
        "CREATE TABLE IF NOT EXISTS weather_data("
        "fmisid INTEGER NOT NULL, "
        "sensor_no INTEGER NOT NULL, "
        "data_time INTEGER NOT NULL, "
        "measurand_id INTEGER NOT NULL,"
        "producer_id INTEGER NOT NULL,"
        "measurand_no INTEGER NOT NULL,"
        "data_value REAL, "
        "data_quality INTEGER, "
        "data_source INTEGER, "
        "modified_last INTEGER NOT NULL DEFAULT 0, "
        "PRIMARY KEY (fmisid, data_time, measurand_id, producer_id, measurand_no, sensor_no))");

    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS weather_data_modified_last_idx ON "
        "weather_data(modified_last);");

    // Delete legacy table if it exists
    itsDB.execute("DROP TABLE IF EXISTS weather_data_qc");
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of weather_data table failed!");
  }
}

void SpatiaLite::createFlashDataTable()
{
  try
  {
    itsDB.execute(
        "CREATE TABLE IF NOT EXISTS flash_data("
        "stroke_time INTEGER NOT NULL, "
        "stroke_time_fraction INTEGER NOT NULL, "
        "flash_id INTEGER NOT NULL, "
        "multiplicity INTEGER NOT NULL, "
        "peak_current INTEGER NOT NULL, "
        "sensors INTEGER NOT NULL, "
        "freedom_degree INTEGER NOT NULL, "
        "ellipse_angle REAL NOT NULL, "
        "ellipse_major REAL NOT NULL, "
        "ellipse_minor REAL NOT NULL, "
        "chi_square REAL NOT NULL, "
        "rise_time REAL NOT NULL, "
        "ptz_time REAL NOT NULL, "
        "cloud_indicator INTEGER NOT NULL, "
        "angle_indicator INTEGER NOT NULL, "
        "signal_indicator INTEGER NOT NULL, "
        "timing_indicator INTEGER NOT NULL, "
        "stroke_status INTEGER NOT NULL, "
        "data_source INTEGER, "
        "created  INTEGER, "
        "modified_last INTEGER, "
        "modified_by INTEGER, "
        "PRIMARY KEY (stroke_time, stroke_time_fraction, flash_id))");

    // Delete redundant old index
    itsDB.execute("DROP INDEX IF EXISTS flash_data_stroke_time_idx");
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS flash_data_modified_last_idx ON flash_data(modified_last);");

    try
    {
      sqlite3pp::query qry(itsDB, "SELECT X(stroke_location) AS latitude FROM flash_data LIMIT 1");
      qry.begin();
    }
    catch (const std::exception &e)
    {
      sqlite3pp::query qry(itsDB,
                           "SELECT AddGeometryColumn('flash_data', 'stroke_location', "
                           "4326, 'POINT', 'XY')");
      qry.begin();
    }

    // Check whether the spatial index exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT spatial_index_enabled FROM geometry_columns "
                         "WHERE f_table_name='flash_data' AND f_geometry_column = "
                         "'stroke_location'");
    int spatial_index_enabled = 0;
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      (*iter).getter() >> spatial_index_enabled;

    if (spatial_index_enabled == 0)
    {
      std::cout << Spine::log_time_str() << " [SpatiaLite] Adding spatial index to flash_data table"
                << '\n';
      itsDB.execute("SELECT CreateSpatialIndex('flash_data', 'stroke_location')");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of flash_data table failed!");
  }

  bool data_source_column_exists = false;
  try
  {
    sqlite3pp::query qry(itsDB, "PRAGMA table_info(flash_data)");
    for (auto row : qry)
    {
      if (row.get<std::string>(1) == "data_source")
      {
        data_source_column_exists = true;
        break;
      }
    }
  }
  catch (const std::exception &e)
  {
    throw Fmi::Exception::Trace(BCP, "PRAGMA table_info failed!");
  }

  if (!data_source_column_exists)
  {
    try
    {
      itsDB.execute("ALTER TABLE flash_data ADD COLUMN data_source INTEGER");
    }
    catch (const std::exception &e)
    {
      throw Fmi::Exception::Trace(BCP, "Failed to add data_source_column to flash_data TABLE!");
    }
  }
}

void SpatiaLite::createRoadCloudDataTable()
{
  try
  {
    sqlite3pp::transaction xct(itsDB);
    sqlite3pp::command cmd(itsDB,
                           "CREATE TABLE IF NOT EXISTS ext_obsdata_roadcloud("
                           "prod_id INTEGER, "
                           "station_id INTEGER, "
                           "dataset_id character VARYING(50), "
                           "data_level INTEGER, "
                           "mid INTEGER, "
                           "sensor_no INTEGER, "
                           "data_time INTEGER NOT NULL, "
                           "data_value NUMERIC, "
                           "data_value_txt character VARYING(30), "
                           "data_quality INTEGER, "
                           "ctrl_status INTEGER, "
                           "created INTEGER, "
                           "altitude REAL)");

    execute(cmd);
    commit(xct);

    // Observations read again are deleted by time before they are inserted
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS ext_obsdata_roadcloud_data_time_idx ON "
        "ext_obsdata_roadcloud(data_time);");

    try
    {
      sqlite3pp::query qry(itsDB, "SELECT X(geom) AS latitude FROM ext_obsdata_roadcloud LIMIT 1");
      qry.begin();
    }
    catch (const std::exception &e)
    {
      sqlite3pp::query qry(itsDB,
                           "SELECT AddGeometryColumn('ext_obsdata_roadcloud', 'geom', "
                           "4326, 'POINT', 'XY')");
      qry.begin();
      itsDB.execute("ALTER TABLE ext_obsdata ADD PRIMARY KEY (prod_id,mid,data_time, geom)");
    }

    // Check whether the spatial index exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT spatial_index_enabled FROM geometry_columns "
                         "WHERE f_table_name='ext_obsdata_roadcloud' AND f_geometry_column = "
                         "'geom'");
    int spatial_index_enabled = 0;

    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      (*iter).getter() >> spatial_index_enabled;

    if (spatial_index_enabled == 0)
    {
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] Adding spatial index to ext_obsdata_roadcloud table\n";
      itsDB.execute("SELECT CreateSpatialIndex('ext_obsdata_roadcloud', 'geom')");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of ext_obsdata_roadcloud table failed!");
  }
}

void SpatiaLite::createNetAtmoDataTable()
{
  try
  {
    sqlite3pp::transaction xct(itsDB);
    sqlite3pp::command cmd(itsDB,
                           "CREATE TABLE IF NOT EXISTS ext_obsdata_netatmo("
                           "prod_id INTEGER, "
                           "station_id INTEGER, "
                           "dataset_id character VARYING(50), "
                           "data_level INTEGER, "
                           "mid INTEGER, "
                           "sensor_no INTEGER, "
                           "data_time INTEGER NOT NULL, "
                           "data_value NUMERIC, "
                           "data_value_txt character VARYING(30), "
                           "data_quality INTEGER, "
                           "ctrl_status INTEGER, "
                           "created INTEGER, "
                           "altitude REAL)");

    execute(cmd);
    commit(xct);

    // Observations read again are deleted by time before they are inserted
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS ext_obsdata_netatmo_data_time_idx ON "
        "ext_obsdata_netatmo(data_time);");

    try
    {
      sqlite3pp::query qry(itsDB, "SELECT X(geom) AS latitude FROM ext_obsdata_netatmo LIMIT 1");
      qry.begin();
    }
    catch (const std::exception &e)
    {
      sqlite3pp::query qry(itsDB,
                           "SELECT AddGeometryColumn('ext_obsdata_netatmo', 'geom', "
                           "4326, 'POINT', 'XY')");
      qry.begin();
      itsDB.execute(
          "ALTER TABLE ext_obsdata_netatmo ADD PRIMARY KEY (prod_id,mid,data_time, geom)");
    }

    // Check whether the spatial index exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT spatial_index_enabled FROM geometry_columns "
                         "WHERE f_table_name='ext_obsdata_netatmo' AND f_geometry_column = "
                         "'geom'");
    int spatial_index_enabled = 0;
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      (*iter).getter() >> spatial_index_enabled;

    if (spatial_index_enabled == 0)
    {
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] Adding spatial index to ext_obsdata_netatmo table\n";
      itsDB.execute("SELECT CreateSpatialIndex('ext_obsdata_netatmo', 'geom')");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of ext_obsdata_netatmo table failed!");
  }
}

void SpatiaLite::createFmiIoTDataTable()
{
  try
  {
    sqlite3pp::transaction xct(itsDB);
    sqlite3pp::command cmd(itsDB,
                           "CREATE TABLE IF NOT EXISTS ext_obsdata_fmi_iot("
                           "prod_id INTEGER, "
                           "station_id INTEGER, "
                           "dataset_id character VARYING(50), "
                           "data_level INTEGER, "
                           "mid INTEGER, "
                           "sensor_no INTEGER, "
                           "data_time INTEGER NOT NULL, "
                           "data_value NUMERIC, "
                           "data_value_txt character VARYING(30), "
                           "data_quality INTEGER, "
                           "ctrl_status INTEGER, "
                           "created INTEGER, "
                           "altitude REAL)");

    execute(cmd);
    commit(xct);

    // Observations read again are deleted by time before they are inserted
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS ext_obsdata_fmi_iot_data_time_idx ON "
        "ext_obsdata_fmi_iot(data_time);");

    try
    {
      sqlite3pp::query qry(itsDB, "SELECT X(geom) AS latitude FROM ext_obsdata_fmi_iot LIMIT 1");
      qry.begin();
    }
    catch (const std::exception &e)
    {
      sqlite3pp::query qry(itsDB,
                           "SELECT AddGeometryColumn('ext_obsdata_fmi_iot', 'geom', "
                           "4326, 'POINT', 'XY')");
      qry.begin();
      itsDB.execute(
          "ALTER TABLE ext_obsdata_fmi_iot ADD PRIMARY KEY (prod_id,mid,data_time, geom)");
    }

    // Check whether the spatial index exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT spatial_index_enabled FROM geometry_columns "
                         "WHERE f_table_name='ext_obsdata_fmi_iot' AND f_geometry_column = "
                         "'geom'");
    int spatial_index_enabled = 0;
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      (*iter).getter() >> spatial_index_enabled;

    if (spatial_index_enabled == 0)
    {
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] Adding spatial index to ext_obsdata_fmi_iot table\n";
      itsDB.execute("SELECT CreateSpatialIndex('ext_obsdata_fmi_iot', 'geom')");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of ext_obsdata_fmi_iot table failed!");
  }
}

void SpatiaLite::createTapsiQcDataTable()
{
  try
  {
    sqlite3pp::transaction xct(itsDB);
    sqlite3pp::command cmd(itsDB,
                           "CREATE TABLE IF NOT EXISTS ext_obsdata_tapsi_qc("
                           "prod_id INTEGER, "
                           "station_id INTEGER, "
                           "dataset_id character VARYING(50), "
                           "data_level INTEGER, "
                           "mid INTEGER, "
                           "sensor_no INTEGER, "
                           "data_time INTEGER NOT NULL, "
                           "data_value NUMERIC, "
                           "data_value_txt character VARYING(30), "
                           "data_quality INTEGER, "
                           "ctrl_status INTEGER, "
                           "created INTEGER, "
                           "altitude REAL)");

    execute(cmd);
    commit(xct);

    // Observations read again are deleted by time before they are inserted
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS ext_obsdata_tapsi_qc_data_time_idx ON "
        "ext_obsdata_tapsi_qc(data_time);");

    try
    {
      sqlite3pp::query qry(itsDB, "SELECT X(geom) AS latitude FROM ext_obsdata_tapsi_qc LIMIT 1");
      qry.begin();
    }
    catch (const std::exception &e)
    {
      sqlite3pp::query qry(itsDB,
                           "SELECT AddGeometryColumn('ext_obsdata_tapsi_qc', 'geom', "
                           "4326, 'POINT', 'XY')");
      qry.begin();
      itsDB.execute(
          "ALTER TABLE ext_obsdata_tapsi_qc ADD PRIMARY KEY (prod_id,mid,data_time, geom)");
    }

    // Check whether the spatial index exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT spatial_index_enabled FROM geometry_columns "
                         "WHERE f_table_name='ext_obsdata_tapsi_qc' AND f_geometry_column = "
                         "'geom'");
    int spatial_index_enabled = 0;
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      (*iter).getter() >> spatial_index_enabled;

    if (spatial_index_enabled == 0)
    {
      std::cout << Spine::log_time_str()
                << " [SpatiaLite] Adding spatial index to ext_obsdata_tapsi_qc table\n";
      itsDB.execute("SELECT CreateSpatialIndex('ext_obsdata_tapsi_qc', 'geom')");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of ext_obsdata_tapsi_qc table failed!");
  }
}

void SpatiaLite::createMagnetometerDataTable()
{
  try
  {
    sqlite3pp::transaction xct(itsDB);
    sqlite3pp::command cmd(itsDB,
                           "CREATE TABLE IF NOT EXISTS magnetometer_data("
                           "station_id INTEGER NOT NULL,"
                           "magnetometer character VARYING(4) NOT NULL,"
                           "level INTEGER NOT NULL,"
                           "data_time INTEGER NOT NULL,"
                           "x NUMERIC,"
                           "y NUMERIC,"
                           "z NUMERIC,"
                           "t NUMERIC,"
                           "f NUMERIC,"
                           "data_quality INTEGER NOT NULL, "
                           "modified_last INTEGER NOT NULL DEFAULT 0)");

    execute(cmd);
    commit(xct);

    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS magnetometer_data_data_time_idx ON "
        "magnetometer_data(data_time);");
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS magnetometer_data_station_idx ON "
        "magnetometer_data(station_id);");
    itsDB.execute(
        "CREATE INDEX IF NOT EXISTS magnetometer_data_modified_last_idx ON "
        "magnetometer_data(modified_last);");
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Creation of magnetometer_data table failed!");
  }
}

void SpatiaLite::initSpatialMetaData()
{
  try
  {
    // This will create all meta data required to make spatial queries, see
    // http://www.gaia-gis.it/gaia-sins/spatialite-cookbook/html/metadata.html

    // Check whether the table exists already
    sqlite3pp::query qry(itsDB,
                         "SELECT name FROM sqlite_master WHERE type='table' AND name "
                         "= 'spatial_ref_sys'");

    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
    {
      itsDB.execute("SELECT InitSpatialMetaData()");
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "initSpatialMetaData failed!");
  }
}

size_t SpatiaLite::selectCount(const std::string &queryString)
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    size_t count = 0;
    sqlite3pp::query qry(itsDB, queryString.c_str());
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
      count = (*iter).get<long long int>(0);

    return count;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "SQL-query failed: " + queryString);
  }
}

std::vector<SensorInfo> SpatiaLite::getSensors(const SensorOptions &options,
                                               const std::set<int> &measurands,
                                               const std::set<int> &producers)
{
  try
  {
    // Only integers of the validated options are written into the statement, the times are
    // bound. measurand_no 1 marks the default sensor of a parameter.
    std::string sql =
        "SELECT fmisid, measurand_id, sensor_no, MAX(measurand_no = 1), MIN(data_time), "
        "MAX(data_time), COUNT(*) FROM observation_data WHERE data_time BETWEEN :start AND :end";
    if (!options.fmisids.empty())
      sql += " AND fmisid IN (" + Fmi::join(options.fmisids) + ")";
    if (!measurands.empty())
      sql += " AND measurand_id IN (" + Fmi::join(measurands) + ")";
    if (!producers.empty())
      sql += " AND producer_id IN (" + Fmi::join(producers) + ")";
    sql += " GROUP BY fmisid, measurand_id, sensor_no ORDER BY fmisid, measurand_id, sensor_no";

    sqlite3pp::query qry(itsDB, sql.c_str());
    qry.bind(":start", static_cast<long long>(to_epoch(options.starttime)));
    qry.bind(":end", static_cast<long long>(to_epoch(options.endtime)));

    std::vector<SensorInfo> out;
    for (auto iter = qry.begin(); iter != qry.end(); ++iter)
    {
      SensorInfo s;
      s.fmisid = (*iter).get<int>(0);
      s.measurand_id = (*iter).get<int>(1);
      s.sensor_no = (*iter).get<int>(2);
      s.is_default = (*iter).get<int>(3) != 0;
      s.first_data = Fmi::date_time::from_time_t((*iter).get<long long>(4));
      s.last_data = Fmi::date_time::from_time_t((*iter).get<long long>(5));
      s.values = static_cast<std::size_t>((*iter).get<long long>(6));
      out.push_back(s);
    }
    return out;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Sensor query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestObservationTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MAX(data_time) FROM observation_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest observation time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestObservationModifiedTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MAX(modified_last) FROM observation_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Modified last observation time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestObservationTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MIN(data_time) FROM observation_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest observation time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestWeatherDataQCTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MAX(data_time) FROM weather_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest WeatherDataQCTime query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestWeatherDataQCModifiedTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MAX(modified_last) FROM weather_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Modified last WeatherDataQCTime query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestWeatherDataQCTime()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MIN(data_time) FROM weather_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest WeatherDataQCTime query failed!");
  }
}

int SpatiaLite::getMaxFlashId()
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    sqlite3pp::query qry(itsDB, "SELECT MAX(flash_id) FROM flash_data");
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return 0;

    return (*iter).get<int>(0);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Maximum flash_id  query failed!");
  }
}
Fmi::DateTime SpatiaLite::getLatestFlashModifiedTime()
{
  try
  {
    string tablename = "flash_data";
    string time_field = "modified_last";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest flash time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestFlashTime()
{
  try
  {
    string tablename = "flash_data";
    string time_field = "stroke_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest flash time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestFlashTime()
{
  try
  {
    string tablename = "flash_data";
    string time_field = "stroke_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest flash time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestRoadCloudDataTime()
{
  try
  {
    string tablename = "ext_obsdata_roadcloud";
    string time_field = "data_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest RoadCloud time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestRoadCloudDataTime()
{
  try
  {
    string tablename = "ext_obsdata_roadcloud";
    string time_field = "data_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest RoadCloud data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestRoadCloudCreatedTime()
{
  try
  {
    string tablename = "ext_obsdata_roadcloud";
    string time_field = "created";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest RoadCloud creaed time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestNetAtmoDataTime()
{
  try
  {
    string tablename = "ext_obsdata_netatmo";
    string time_field = "data_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest NetAtmo data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestNetAtmoDataTime()
{
  try
  {
    string tablename = "ext_obsdata_netatmo";
    string time_field = "data_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest NetAtmo data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestNetAtmoCreatedTime()
{
  try
  {
    string tablename = "ext_obsdata_netatmo";
    string time_field = "created";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest NetAtmo created time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestFmiIoTDataTime()
{
  try
  {
    string tablename = "ext_obsdata_fmi_iot";
    string time_field = "data_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest FmiIoT data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestFmiIoTDataTime()
{
  try
  {
    string tablename = "ext_obsdata_fmi_iot";
    string time_field = "data_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest FmiIoT data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestFmiIoTCreatedTime()
{
  try
  {
    string tablename = "ext_obsdata_fmi_iot";
    string time_field = "created";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest FmiIoT created time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestTapsiQcDataTime()
{
  try
  {
    string tablename = "ext_obsdata_tapsi_qc";
    string time_field = "data_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Oldest TapsiQc data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestTapsiQcDataTime()
{
  try
  {
    string tablename = "ext_obsdata_tapsi_qc";
    string time_field = "data_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest TapsiQc data time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestTapsiQcCreatedTime()
{
  try
  {
    string tablename = "ext_obsdata_tapsi_qc";
    string time_field = "created";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest TapsiQc created time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestMagnetometerModifiedTime()
{
  try
  {
    string tablename = "magnetometer_data";
    string time_field = "modified_last";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest magnetometer modified time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestMagnetometerDataTime()
{
  try
  {
    string tablename = "magnetometer_data";
    string time_field = "data_time";
    return getLatestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest magnetometer modified time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getOldestMagnetometerDataTime()
{
  try
  {
    string tablename = "magnetometer_data";
    string time_field = "data_time";
    return getOldestTimeFromTable(tablename, time_field);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Latest magnetometer modified time query failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestTimeFromTable(const std::string &tablename,
                                                 const std::string &time_field)
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    std::string stmt = ("SELECT MAX(" + time_field + ") FROM " + tablename);
    sqlite3pp::query qry(itsDB, stmt.c_str());
    sqlite3pp::query::iterator iter = qry.begin();

    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch_time = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch_time);
  }
  catch (...)
  {
    return Fmi::DateTime::NOT_A_DATE_TIME;
  }
}

Fmi::DateTime SpatiaLite::getOldestTimeFromTable(const std::string &tablename,
                                                 const std::string &time_field)
{
  try
  {
    // Spine::ReadLock lock(write_mutex);

    std::string stmt = ("SELECT MIN(" + time_field + ") FROM " + tablename);
    sqlite3pp::query qry(itsDB, stmt.c_str());
    sqlite3pp::query::iterator iter = qry.begin();

    if (iter == qry.end() || (*iter).column_type(0) == SQLITE_NULL)
      return Fmi::DateTime::NOT_A_DATE_TIME;

    time_t epoch = (*iter).get<int>(0);
    return Fmi::date_time::from_time_t(epoch);
  }
  catch (...)
  {
    return Fmi::DateTime::NOT_A_DATE_TIME;
  }
}

void SpatiaLite::cleanDataCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestObservationTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);
    sqlite3pp::command cmd(itsDB, "DELETE FROM observation_data WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of data cache failed!");
  }
}

void SpatiaLite::cleanMovingLocationsCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestObservationTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);
    sqlite3pp::command cmd(itsDB, "DELETE FROM moving_locations WHERE edate < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of moving_locations cache failed!");
  }
}

void SpatiaLite::cleanWeatherDataQCCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestWeatherDataQCTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB, "DELETE FROM weather_data WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of WeatherDataQCCache failed!");
  }
}

void SpatiaLite::cleanFlashDataCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestFlashTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB, "DELETE FROM flash_data WHERE stroke_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of FlashDataCache failed!");
  }
}

void SpatiaLite::cleanRoadCloudCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestRoadCloudDataTime();

    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB,
                           "DELETE FROM ext_obsdata_roadcloud WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of RoadCloud cache failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getRoadCloudData(const Settings &settings,
                                                     const Fmi::TimeZones &timezones)
{
  return getMobileAndExternalData(settings, timezones);
}

void SpatiaLite::cleanNetAtmoCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestNetAtmoDataTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB, "DELETE FROM ext_obsdata_netatmo WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of NetAtmo cache failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getNetAtmoData(const Settings &settings,
                                                   const Fmi::TimeZones &timezones)
{
  return getMobileAndExternalData(settings, timezones);
}

void SpatiaLite::cleanFmiIoTCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestFmiIoTDataTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB, "DELETE FROM ext_obsdata_fmi_iot WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of FmiIoT cache failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getFmiIoTData(const Settings &settings,
                                                  const Fmi::TimeZones &timezones)
{
  return getMobileAndExternalData(settings, timezones);
}

void SpatiaLite::cleanTapsiQcCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestTapsiQcDataTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    sqlite3pp::command cmd(itsDB, "DELETE FROM ext_obsdata_tapsi_qc WHERE data_time < :timestring");

    cmd.bind(":timestring", epoch_time);
    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of TapsiQc cache failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getTapsiQcData(const Settings &settings,
                                                   const Fmi::TimeZones &timezones)
{
  return getMobileAndExternalData(settings, timezones);
}

TS::TimeSeriesVectorPtr SpatiaLite::getMobileAndExternalData(const Settings &settings,
                                                             const Fmi::TimeZones &timezones)
{
  try
  {
    TS::TimeSeriesVectorPtr ret = initializeResultVector(settings);

    const ExternalAndMobileProducerConfigItem &producerConfig =
        itsExternalAndMobileProducerConfig.at(settings.stationtype);
    std::vector<std::string> queryfields;
    std::vector<int> measurandIds;
    const Engine::Observation::Measurands &measurands = producerConfig.measurands();
    for (const Spine::Parameter &p : settings.parameters)
    {
      std::string name = Fmi::ascii_tolower_copy(p.name());
      queryfields.push_back(name);
      if (measurands.find(name) != measurands.end())
        measurandIds.push_back(measurands.at(name));
    }

    TS::TimeSeriesGeneratorOptions timeSeriesOptions;
    timeSeriesOptions.startTime = settings.starttime;
    timeSeriesOptions.endTime = settings.endtime;
    TS::TimeSeriesGenerator::LocalTimeList tlist;

    // The desired timeseries, unless all available data if timestep=0 or wanted time only
    if (!settings.wantedtime && !timeSeriesOptions.all())
    {
      tlist = TS::TimeSeriesGenerator::generate(timeSeriesOptions,
                                                timezones.time_zone_from_string(settings.timezone));
    }

    ExternalAndMobileDBInfo dbInfo(&producerConfig);

    std::string sqlStmt = dbInfo.sqlSelectFromCache(measurandIds,
                                                    settings.starttime,
                                                    settings.endtime,
                                                    settings.wktArea,
                                                    settings.dataFilter,
                                                    true);

    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    int column_count = qry.column_count();

    // Note: each begin() steps the query, a separate test for an empty result would skip a row
    for (auto row : qry)
    {
      map<std::string, TS::Value> result;
      const Fmi::TimeZonePtr &zone = Fmi::TimeZonePtr::utc;
      Fmi::LocalDateTime timestep(Fmi::DateTime::NOT_A_DATE_TIME, zone);
      for (int i = 0; i < column_count; i++)
      {
        std::string column_name = qry.column_name(i);

        TS::Value value = mobileColumnValue(row, i, column_name, zone, timestep);
        result[column_name] = value;
      }

      unsigned int index = 0;
      for (const auto &paramname : queryfields)
      {
        TS::Value val = result[paramname];
        ret->at(index).emplace_back(TS::TimedValue(timestep, val));
        index++;
      }
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting mobile and external data from cache failed!");
  }
}

// tablename = observation_data or weather_data
std::size_t SpatiaLite::fillDataCache(const std::string &tablename,
                                      const DataItems &cacheData,
                                      InsertStatus &insertStatus)
{
  try
  {
    std::size_t new_item_count = 0;

    if (cacheData.empty())
      return new_item_count;

    // Use schema column order for improved speed
    std::string sqltemplate = fmt::format(
        "INSERT OR REPLACE INTO {} VALUES (:fmisid, :sensor_no, :data_time, :measurand_id, "
        ":producer_id, :measurand_no, :data_value, :data_quality, :data_source, :modified_last)",
        tablename);

    // A value corrected to MISSING removes the earlier value, as in the memory cache
    std::string deletetemplate = fmt::format(
        "DELETE FROM {} WHERE fmisid=:fmisid AND data_time=:data_time AND "
        "measurand_id=:measurand_id AND producer_id=:producer_id AND "
        "measurand_no=:measurand_no AND sensor_no=:sensor_no",
        tablename);

    // Loop over all observations, inserting only new items in groups to the cache

    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;
    std::vector<int> data_times;
    std::vector<int> modified_last_times;

    for (std::size_t pos = 0; pos < cacheData.size(); ++pos)
    {
      // Abort if so requested
      if (Spine::Reactor::isShuttingDown())
        return 0;

      const auto &item = cacheData[pos];
      const auto hash = item.hash_value();

      if (!insertStatus.exists(hash))
      {
        new_items.push_back(pos);
        new_hashes.push_back(hash);
      }

      // Insert a block if necessary

      const bool block_full = (new_items.size() >= itsMaxInsertSize);
      const bool last_item = (pos == cacheData.size() - 1);

      if (!new_items.empty() && (block_full || last_item))
      {
        const auto insert_size = new_items.size();

        // Pre-filter: compute epoch times only for non-missing (data_value != 9999) items.
        // Preparing timestamps outside the lock minimizes lock time.
        std::vector<std::size_t> valid_items;
        std::vector<std::size_t> missing_items;
        data_times.reserve(insert_size);
        modified_last_times.reserve(insert_size);

        for (std::size_t i = 0; i < insert_size; i++)
        {
          const auto &obs = cacheData[new_items[i]];
          if (obs.data_value != 9999)  // Ignore parameters marked MISSING
          {
            valid_items.push_back(new_items[i]);
            data_times.emplace_back(to_epoch(obs.data_time));
            modified_last_times.emplace_back(to_epoch(obs.modified_last));
          }
          else
            missing_items.push_back(new_items[i]);
        }

        {
          Spine::WriteLock lock(write_mutex);
          sqlite3pp::transaction xct(itsDB);
          sqlite3pp::command cmd(itsDB, sqltemplate.c_str());

          for (std::size_t i = 0; i < valid_items.size(); i++)
          {
            bindDataItem(cmd, cacheData[valid_items[i]], data_times[i], modified_last_times[i]);
            execute(cmd);
            cmd.reset();  // Must reset; previous values cannot be replaced
          }

          if (!missing_items.empty())
          {
            sqlite3pp::command del(itsDB, deletetemplate.c_str());
            for (auto pos : missing_items)
            {
              const auto &obs = cacheData[pos];
              del.bind(":fmisid", obs.fmisid);
              del.bind(":data_time", to_epoch(obs.data_time));
              del.bind(":measurand_id", obs.measurand_id);
              del.bind(":producer_id", obs.producer_id);
              del.bind(":measurand_no", obs.measurand_no);
              del.bind(":sensor_no", obs.sensor_no);
              execute(del);
              del.reset();
            }
          }
          commit(xct);
        }

        // Update insert status, giving readers some time to obtain a read lock
        for (const auto &new_hash : new_hashes)
          insertStatus.add(new_hash);

        new_item_count += insert_size;

        new_items.clear();
        new_hashes.clear();
        data_times.clear();
        modified_last_times.clear();
      }
    }

    return new_item_count;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Filling of data cache failed!")
        .addParameter("Table", tablename);
  }
}

std::size_t SpatiaLite::fillMovingLocationsCache(const MovingLocationItems &cacheData,
                                                 InsertStatus &insertStatus)
{
  try
  {
    std::size_t new_item_count = 0;

    if (cacheData.empty())
      return new_item_count;

    const char *sqltemplate =
        "INSERT OR REPLACE INTO moving_locations "
        "(station_id, sdate, edate, lon, lat, elev) "
        "VALUES "
        "(:station_id,:sdate,:edate,:lon,:lat,:elev);";

    // Loop over all observations, inserting only new items in groups to the cache

    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;
    std::vector<int> sdates;
    std::vector<int> edates;

    for (std::size_t pos = 0; pos < cacheData.size(); ++pos)
    {
      // Abort if so requested
      if (Spine::Reactor::isShuttingDown())
        return 0;

      const auto &item = cacheData[pos];
      const auto hash = item.hash_value();

      if (!insertStatus.exists(hash))
      {
        new_items.push_back(pos);
        new_hashes.push_back(hash);
      }

      // Insert a block if necessary

      const bool block_full = (new_items.size() >= itsMaxInsertSize);
      const bool last_item = (pos == cacheData.size() - 1);

      if (!new_items.empty() && (block_full || last_item))
      {
        const auto insert_size = new_items.size();

        // Prepare strings outside the lock to minimize lock time
        sdates.reserve(insert_size);
        edates.reserve(insert_size);

        for (std::size_t i = 0; i < insert_size; i++)
        {
          const auto &obs = cacheData[new_items[i]];
          sdates.emplace_back(to_epoch(obs.sdate));
          edates.emplace_back(to_epoch(obs.edate));
        }

        {
          Spine::WriteLock lock(write_mutex);

          sqlite3pp::transaction xct(itsDB);
          sqlite3pp::command cmd(itsDB, sqltemplate);

          // The end of the latest location is not known until the station moves on, the old
          // version of the location must not remain in the cache with the open end time
          sqlite3pp::command del(
              itsDB,
              "DELETE FROM moving_locations WHERE station_id = :station_id AND sdate = :sdate");

          for (std::size_t i = 0; i < insert_size; i++)
          {
            const auto &data = cacheData[new_items[i]];
            del.bind(":station_id", data.station_id);
            del.bind(":sdate", sdates[i]);
            execute(del);
            del.reset();

            cmd.bind(":station_id", data.station_id);
            cmd.bind(":sdate", sdates[i]);
            cmd.bind(":edate", edates[i]);
            cmd.bind(":lon", data.lon);
            cmd.bind(":lat", data.lat);
            cmd.bind(":elev", data.elev);
            execute(cmd);
            cmd.reset();
          }
          endMovingLocations(itsDB);
          commit(xct);
          // lock is released
        }

        // Update insert status, giving readers some time to obtain a read lock
        for (auto new_hash : new_hashes)
          insertStatus.add(new_hash);

        new_item_count += insert_size;

        new_items.clear();
        new_hashes.clear();
        sdates.clear();
        edates.clear();
      }
    }

    return new_item_count;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Filling of data cache failed!");
  }
}

std::size_t SpatiaLite::fillFlashDataCache(const FlashDataItems &cacheData,
                                           InsertStatus &insertStatus)
{
  try
  {
    std::size_t new_item_count = 0;

    if (cacheData.empty())
      return new_item_count;

    const char *sqltemplate =
        "INSERT OR REPLACE INTO flash_data "
        "(stroke_time, stroke_time_fraction, flash_id, multiplicity, "
        "peak_current, sensors, freedom_degree, ellipse_angle, "
        "ellipse_major, "
        "ellipse_minor, "
        "chi_square, rise_time, ptz_time, cloud_indicator, "
        "angle_indicator, "
        "signal_indicator, timing_indicator, stroke_status, "
        "data_source, created, modified_last, stroke_location) "
        "VALUES ("
        ":timestring,"
        ":stroke_time_fraction, "
        ":flash_id,"
        ":multiplicity,"
        ":peak_current,"
        ":sensors,"
        ":freedom_degree,"
        ":ellipse_angle,"
        ":ellipse_major,"
        ":ellipse_minor,"
        ":chi_square,"
        ":rise_time,"
        ":ptz_time,"
        ":cloud_indicator,"
        ":angle_indicator,"
        ":signal_indicator,"
        ":timing_indicator,"
        ":stroke_status,"
        ":data_source,"
        ":created,"
        ":modified_last,"
        "GeomFromText(:stroke_point, 4326))";

    // Loop over all observations, inserting only new items in groups to the cache

    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;
    std::vector<int> stroke_times;
    std::vector<int> created_times;
    std::vector<int> modified_last_times;

    for (std::size_t pos = 0, n = cacheData.size(); pos < n; ++pos)
    {
      // Abort if so requested
      if (Spine::Reactor::isShuttingDown())
        return 0;

      const auto &item = cacheData[pos];
      const auto hash = item.hash_value();

      if (!insertStatus.exists(hash))
      {
        new_items.push_back(pos);
        new_hashes.push_back(hash);
      }

      // Insert a block if necessary

      const bool block_full = (new_items.size() >= itsMaxInsertSize);
      const bool last_item = (pos == cacheData.size() - 1);

      if (!new_items.empty() && (block_full || last_item))
      {
        const auto insert_size = new_items.size();

        // Prepare strings outside the lock to minimize lock time
        stroke_times.reserve(insert_size);
        created_times.reserve(insert_size);
        modified_last_times.reserve(insert_size);

        for (std::size_t i = 0; i < insert_size; i++)
        {
          const auto &obs = cacheData[new_items[i]];
          stroke_times.emplace_back(to_epoch(obs.stroke_time));
          created_times.emplace_back(to_epoch(obs.created));
          modified_last_times.emplace_back(to_epoch(obs.modified_last));
        }

        {
          Spine::WriteLock lock(write_mutex);

          sqlite3pp::transaction xct(itsDB);
          sqlite3pp::command cmd(itsDB, sqltemplate);

          for (std::size_t i = 0; i < insert_size; i++)
          {
            const auto &data = cacheData[new_items[i]];

            // @todo There is no simple way to optionally set possible NULL values.
            // Find out later how to do it.

            try
            {
              cmd.bind(":timestring", stroke_times[i]);
              cmd.bind(":stroke_time_fraction", data.stroke_time_fraction);
              cmd.bind(":flash_id", static_cast<int>(data.flash_id));
              cmd.bind(":multiplicity", data.multiplicity);
              cmd.bind(":peak_current", data.peak_current);
              cmd.bind(":sensors", data.sensors);
              cmd.bind(":freedom_degree", data.freedom_degree);
              cmd.bind(":ellipse_angle", data.ellipse_angle);
              cmd.bind(":ellipse_major", data.ellipse_major);
              cmd.bind(":ellipse_minor", data.ellipse_minor);
              cmd.bind(":chi_square", data.chi_square);
              cmd.bind(":rise_time", data.rise_time);
              cmd.bind(":ptz_time", data.ptz_time);
              cmd.bind(":cloud_indicator", data.cloud_indicator);
              cmd.bind(":angle_indicator", data.angle_indicator);
              cmd.bind(":signal_indicator", data.signal_indicator);
              cmd.bind(":timing_indicator", data.timing_indicator);
              cmd.bind(":stroke_status", data.stroke_status);
              cmd.bind(":data_source", data.data_source);
              cmd.bind(":created", created_times[i]);
              cmd.bind(":modified_last", modified_last_times[i]);
              std::string stroke_point = "POINT(" + Fmi::to_string("%.10g", data.longitude) + " " +
                                         Fmi::to_string("%.10g", data.latitude) + ")";
              cmd.bind(":stroke_point", stroke_point, sqlite3pp::nocopy);
              execute(cmd);
              cmd.reset();
            }
            catch (const std::exception &e)
            {
              std::cerr << "Problem updating flash data: " << e.what() << '\n';
            }
          }

          // Would it be possible to place the writelock here...????
          commit(xct);
          // lock is released
        }

        // Update insert status, giving readers some time to obtain a read lock
        for (auto new_hash : new_hashes)
          insertStatus.add(new_hash);

        new_item_count += insert_size;

        new_items.clear();
        new_hashes.clear();
        stroke_times.clear();
        created_times.clear();
        modified_last_times.clear();
      }
    }

    return new_item_count;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Flash data cache update failed!");
  }
}

std::size_t SpatiaLite::fillMobileExternalDataCache(const std::string &tableName,
                                                    const MobileExternalDataItems &cacheData,
                                                    InsertStatus &insertStatus)
{
  try
  {
    if (cacheData.empty())
      return 0;

    // Collect new items before taking a lock - we might avoid one completely
    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;

    for (std::size_t i = 0; i < cacheData.size(); i++)
    {
      const auto &item = cacheData[i];
      auto hash = item.hash_value();
      if (!insertStatus.exists(hash))
      {
        new_items.push_back(i);
        new_hashes.push_back(hash);
      }
    }

    if (Spine::Reactor::isShuttingDown())
      return 0;

    if (new_items.empty())
      return 0;

    std::size_t pos1 = 0;
    Spine::WriteLock lock(write_mutex);

    while (pos1 < new_items.size())
    {
      if (Spine::Reactor::isShuttingDown())
        return 0;

      sqlite3pp::transaction xct(itsDB);

      const std::size_t pos2 = std::min(pos1 + itsMaxInsertSize, new_items.size());
      for (std::size_t i = pos1; i < pos2; i++)
      {
        try
        {
          bindAndExecuteMobileExternalItem(itsDB, cacheData[new_items[i]], tableName, srid);
        }
        catch (const std::exception &e)
        {
          std::cerr << "Problem updating " << tableName << " cache: " << e.what() << '\n';
        }
      }
      commit(xct);
      pos1 = pos2;
    }

    for (const auto &hash : new_hashes)
      insertStatus.add(hash);

    return new_items.size();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, tableName + " cache update failed!");
  }
}

std::size_t SpatiaLite::fillRoadCloudCache(const MobileExternalDataItems &mobileExternalCacheData,
                                           InsertStatus &insertStatus)
{
  return fillMobileExternalDataCache("ext_obsdata_roadcloud", mobileExternalCacheData, insertStatus);
}

std::size_t SpatiaLite::fillNetAtmoCache(const MobileExternalDataItems &mobileExternalCacheData,
                                         InsertStatus &insertStatus)
{
  return fillMobileExternalDataCache("ext_obsdata_netatmo", mobileExternalCacheData, insertStatus);
}

std::size_t SpatiaLite::fillFmiIoTCache(const MobileExternalDataItems &mobileExternalCacheData,
                                        InsertStatus &insertStatus)
{
  return fillMobileExternalDataCache("ext_obsdata_fmi_iot", mobileExternalCacheData, insertStatus);
}

std::size_t SpatiaLite::fillTapsiQcCache(const MobileExternalDataItems &mobileExternalCacheData,
                                         InsertStatus &insertStatus)
{
  return fillMobileExternalDataCache("ext_obsdata_tapsi_qc", mobileExternalCacheData, insertStatus);
}

namespace
{
const char *magnetometer_sql =
    "INSERT OR IGNORE INTO magnetometer_data"
    " (station_id, magnetometer, level, data_time, x, y, z, t, f, data_quality, modified_last)"
    " VALUES (:station_id, :magnetometer, :level, :data_time, :x, :y, :z, :t, :f,"
    " :data_quality, :modified_last)";

// The table has no primary key, hence an earlier version of the observation is removed
// explicitly. Otherwise a corrected observation would be cached next to the original one.
const char *magnetometer_delete_sql =
    "DELETE FROM magnetometer_data WHERE station_id = :station_id AND"
    " magnetometer = :magnetometer AND level = :level AND data_time = :data_time";

void bindMagnetometerItem(sqlite3pp::command &cmd, const MagnetometerDataItem &item)
{
  cmd.bind(":station_id", item.fmisid);
  cmd.bind(":magnetometer", item.magnetometer, sqlite3pp::nocopy);
  cmd.bind(":level", item.level);
  cmd.bind(":data_time", to_epoch(item.data_time));
  if (item.x)  cmd.bind(":x", *item.x);  else  cmd.bind(":x");
  if (item.y)  cmd.bind(":y", *item.y);  else  cmd.bind(":y");
  if (item.z)  cmd.bind(":z", *item.z);  else  cmd.bind(":z");
  if (item.t)  cmd.bind(":t", *item.t);  else  cmd.bind(":t");
  if (item.f)  cmd.bind(":f", *item.f);  else  cmd.bind(":f");
  cmd.bind(":data_quality", item.data_quality);
  cmd.bind(":modified_last", to_epoch(item.modified_last));
}
}  // namespace

std::size_t SpatiaLite::fillMagnetometerDataCache(const MagnetometerDataItems &magnetometerCacheData,
                                                  InsertStatus &insertStatus)
{
  try
  {
    if (magnetometerCacheData.empty())
      return 0;

    // Collect new items before taking a lock - we might avoid one completely
    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;

    for (std::size_t i = 0; i < magnetometerCacheData.size(); i++)
    {
      const auto &item = magnetometerCacheData[i];
      const auto hash = item.hash_value();
      if (!insertStatus.exists(hash))
      {
        new_items.push_back(i);
        new_hashes.push_back(hash);
      }
    }

    if (Spine::Reactor::isShuttingDown())
      return 0;

    if (new_items.empty())
      return 0;

    std::size_t pos1 = 0;
    Spine::WriteLock lock(write_mutex);

    while (pos1 < new_items.size())
    {
      if (Spine::Reactor::isShuttingDown())
        return 0;

      sqlite3pp::transaction xct(itsDB);

      const std::size_t pos2 = std::min(pos1 + itsMaxInsertSize, new_items.size());
      for (std::size_t i = pos1; i < pos2; i++)
      {
        const auto &item = magnetometerCacheData[new_items[i]];
        sqlite3pp::command cmd(itsDB, magnetometer_sql);
        try
        {
          sqlite3pp::command delete_cmd(itsDB, magnetometer_delete_sql);
          delete_cmd.bind(":station_id", item.fmisid);
          delete_cmd.bind(":magnetometer", item.magnetometer, sqlite3pp::nocopy);
          delete_cmd.bind(":level", item.level);
          delete_cmd.bind(":data_time", to_epoch(item.data_time));
          execute(delete_cmd);

          bindMagnetometerItem(cmd, item);
          execute(cmd);
          cmd.reset();
        }
        catch (const std::exception &e)
        {
          std::cerr << "Problem updating Magnetometer cache: " << e.what() << '\n';
        }
      }
      commit(xct);
      pos1 = pos2;
    }

    for (const auto &hash : new_hashes)
      insertStatus.add(hash);

    return new_items.size();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Magnetometer cache update failed!");
  }
}

void SpatiaLite::cleanMagnetometerCache(const Fmi::DateTime &newstarttime)
{
  try
  {
    auto oldest = getOldestMagnetometerDataTime();
    if (newstarttime <= oldest)
      return;

    auto epoch_time = to_epoch(newstarttime);

    Spine::WriteLock lock(write_mutex);

    std::string sqlStmt =
        ("DELETE FROM magnetometer_data WHERE data_time < " + Fmi::to_string(epoch_time));

    sqlite3pp::command cmd(itsDB, sqlStmt.c_str());

    execute(cmd);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning of FmiIoT cache failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getMagnetometerData(
    const Spine::Stations & /* stations */,
    const Settings &settings,
    const StationInfo &stationInfo,
    const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
    const Fmi::TimeZones &timezones)
{
  try
  {
    TS::TimeSeriesVectorPtr ret = initializeResultVector(settings);
    std::map<int, TS::TimeSeriesVectorPtr> fmisid_results;
    std::map<int, std::set<Fmi::LocalDateTime>> fmisid_timesteps;

    // Stations
    std::set<std::string> fmisid_ids;
    for (const auto &s : settings.taggedFMISIDs)
      fmisid_ids.insert(Fmi::to_string(s.fmisid));

    if (fmisid_ids.empty())
      return ret;

    std::string fmisids = std::accumulate(std::begin(fmisid_ids),
                                          std::end(fmisid_ids),
                                          std::string{},
                                          [](const std::string &a, const std::string &b)
                                          { return a.empty() ? b : a + ',' + b; });

    const auto params = collectMagnetometerParameters(settings, itsParameterMap);

    if (params.measurand_ids.empty())
      return ret;

    std::string sqlStmt = magnetometerSql(settings, fmisids);

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqlStmt << '\n';

    auto localtz = timezones.time_zone_from_string(settings.timezone);

    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    // Data in magnetometer_data table:
    // level | colname | measurand_id | measurand_code
    // -------+---------+--------------+-----------------
    //    10 | X       |          667 | MAGNX_PT10S_AVG
    //    60 | X       |          668 | MAGNX_PT1M_AVG
    //    10 | Y       |          669 | MAGNY_PT10S_AVG
    //    60 | Y       |          670 | MAGNY_PT1M_AVG
    //    10 | Z       |          671 | MAGNZ_PT10S_AVG
    //    60 | Z       |          672 | MAGNZ_PT1M_AVG
    //    60 | T       |          144 | TTECH_PT1M_AVG
    //   110 | F       |          673 | MAGN_PT10S_AVG

    for (auto row : qry)
    {
      const auto rowData = parseMagnetometerRow(row);
      int fmisid = rowData.fmisid;
      // Initialize result vector and timestep set
      if (fmisid_results.find(fmisid) == fmisid_results.end())
      {
        fmisid_results.insert(std::make_pair(fmisid, initializeResultVector(settings)));
        fmisid_timesteps.insert(std::make_pair(fmisid, std::set<Fmi::LocalDateTime>()));
      }
      Fmi::LocalDateTime localtime(rowData.data_time, localtz);

      auto &result = *(fmisid_results[fmisid]);
      auto &timesteps = fmisid_timesteps[fmisid];
      const Spine::Station &s =
          stationInfo.getStation(fmisid, settings.stationgroups, rowData.data_time);

      const auto names = getMagnetometerParamNames(rowData.level, itsParameterMap);
      emitMagnetometerValues(result, params.timeseriesPositions, localtime, rowData, names, s);

      timesteps.insert(localtime);
    }

    // Get valid timesteps based on data and request
    auto valid_timesteps_per_fmisid =
        getValidTimeSteps(settings, timeSeriesOptions, timezones, fmisid_results);

    // Set data for each valid timestep
    fillMagnetometerTimestepData(
        fmisid_results, valid_timesteps_per_fmisid, params.data_independent_positions, *ret);

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

// ----------------------------------------------------------------------
/*!
 * \brief A note on the R-tree spatial index of flash_data.stroke_location
 *
 * MbrWithin() and PtDistWithin() are scalar SQL functions, so they are applied as row filters
 * and the R-tree index is never consulted. It is tempting to add an explicit
 *
 *   AND flash.ROWID IN (SELECT pkid FROM idx_flash_data_stroke_location WHERE ...)
 *
 * prefilter, but measurements say otherwise. The R-tree knows nothing about stroke_time, so it
 * returns every candidate of the whole cached period, and the primary key index on
 * (stroke_time, ...) is far more selective for the short time intervals the queries actually
 * use. Measured on 2 million strokes spanning 30 days, with a bounding box the size of a WMS
 * tile:
 *
 *   1h interval:   1 ms with the time index alone,  55 ms with the R-tree prefilter
 *   24h interval:  27 ms with the time index alone, 20 ms with the R-tree prefilter
 *
 * So the prefilter only pays off when the interval covers most of the cache, and costs an order
 * of magnitude in the common case. Pruning both dimensions at once would need an R-tree over
 * (stroke_time, longitude, latitude) instead.
 */
// ----------------------------------------------------------------------

TS::TimeSeriesVectorPtr SpatiaLite::getFlashData(const Settings &settings,
                                                 const Fmi::TimeZones &timezones)
{
  try
  {
    string stationtype = FLASH_PRODUCER;

    // Requested parameter name --> result column position
    map<string, int> timeseriesPositions;
    map<string, int> specialPositions;

    // Database column name --> index of the column in the SELECT. Later duplicates win, which
    // matches the previous name keyed lookup of the row values.
    map<string, int> databaseColumns;

    string param = flashQueryParameters(settings,
                                        *itsParameterMap,
                                        stationtype,
                                        timeseriesPositions,
                                        specialPositions,
                                        databaseColumns);
    param = trimCommasFromEnd(param);

    auto starttimeString = Fmi::to_string(to_epoch(settings.starttime));
    auto endtimeString = Fmi::to_string(to_epoch(settings.endtime));

    std::string query =
        "SELECT stroke_time AS stroke_time, "
        "stroke_time_fraction, flash_id, "
        "X(stroke_location) AS longitude, "
        "Y(stroke_location) AS latitude";

    if (!param.empty())
      query += ", " + param;

    query +=
        " FROM flash_data flash "
        "WHERE flash.stroke_time >= " +
        starttimeString + " AND flash.stroke_time <= " + endtimeString + " ";

    query += flashLocationConditions(settings);

    query += "ORDER BY flash.stroke_time ASC, flash.stroke_time_fraction ASC;";

    if (itsDebug)
      std::cout << "SpatiaLite: " << query << '\n';

    TS::TimeSeriesVectorPtr timeSeriesColumns = initializeResultVector(settings);

    // Requested column position --> index of the value in the SELECT
    std::vector<std::pair<int, int>> valueColumns;  // (result position, database column)
    valueColumns.reserve(timeseriesPositions.size());
    for (const auto &p : timeseriesPositions)
    {
      auto pos = databaseColumns.find(p.first);
      if (pos != databaseColumns.end())
        valueColumns.emplace_back(p.second, pos->second);
    }

    int latitude_pos = -1;
    int longitude_pos = -1;
    for (const auto &p : specialPositions)
    {
      if (p.first == "latitude")
        latitude_pos = p.second;
      else if (p.first == "longitude")
        longitude_pos = p.second;
    }

    // Building the sets needed by the request limits is expensive when a thunderstorm produces
    // tens of thousands of strokes, so do it only when the limits are actually in use.
    const bool track_locations = (settings.requestLimits.maxlocations > 0);
    const bool track_obstimes = (settings.requestLimits.maxtimes > 0);
    const bool track_elements = (settings.requestLimits.maxelements > 0);

    {
      // Spine::ReadLock lock(write_mutex);
      sqlite3pp::query qry(itsDB, query.c_str());

      // The time zone is the same for all rows
      auto localtz = timezones.time_zone_from_string(settings.timezone);

      // Consecutive strokes usually share the stroke time, so cache the conversion
      int last_stroke_time = std::numeric_limits<int>::min();
      Fmi::DateTime utctime;
      Fmi::LocalDateTime localtime;

      std::set<std::string> locations;
      std::set<Fmi::DateTime> obstimes;
      size_t n_elements = 0;
      const std::size_t ncolumns = timeSeriesColumns->size();

      for (auto row : qry)
      {
        // These will be always in this order
        int stroke_time = row.get<int>(0);
        // int stroke_time_fraction = row.get<int>(1);
        // int flash_id = row.get<int>(2);
        auto longitude = row.get<double>(3);
        auto latitude = row.get<double>(4);

        if (stroke_time != last_stroke_time)
        {
          last_stroke_time = stroke_time;
          utctime = Fmi::date_time::from_time_t(stroke_time);
          localtime = Fmi::LocalDateTime(utctime, localtz);
        }

        // Rest of the parameters in requested order
        for (const auto &column : valueColumns)
        {
          const int i = column.second;
          TS::Value temp = sqliteColumnValue(row, i);
          timeSeriesColumns->at(column.first).emplace_back(TS::TimedValue(localtime, temp));
        }

        if (latitude_pos >= 0)
          timeSeriesColumns->at(latitude_pos).emplace_back(TS::TimedValue(localtime, latitude));
        if (longitude_pos >= 0)
          timeSeriesColumns->at(longitude_pos).emplace_back(TS::TimedValue(localtime, longitude));

        if (track_elements)
        {
          n_elements += ncolumns;
          check_request_limit(settings.requestLimits, n_elements, TS::RequestLimitMember::ELEMENTS);
        }
        if (track_locations)
        {
          locations.insert(Fmi::to_string(longitude) + Fmi::to_string(latitude));
          check_request_limit(
              settings.requestLimits, locations.size(), TS::RequestLimitMember::LOCATIONS);
        }
        if (track_obstimes)
        {
          obstimes.insert(utctime);
          check_request_limit(
              settings.requestLimits, obstimes.size(), TS::RequestLimitMember::TIMESTEPS);
        }
      }
    }

    return timeSeriesColumns;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting cached flash data failed!");
  }
}

FlashDataItems SpatiaLite::readFlashCacheData(const Fmi::DateTime &starttime)
{
  try
  {
    std::string starttimeString = Fmi::to_string(to_epoch(starttime));

    // The data is sorted for the benefit of the user and FlashMemoryCache::fill
    std::string sql =
        "SELECT stroke_time as stroke_time, flash_id, "
        "multiplicity, peak_current, "
        "sensors, freedom_degree, ellipse_angle, ellipse_major, "
        "ellipse_minor, chi_square, rise_time, ptz_time, cloud_indicator, "
        "angle_indicator, signal_indicator, timing_indicator, stroke_status, "
        "data_source, modified_last AS modified_last, modified_by, "
        "X(stroke_location) AS longitude, "
        "Y(stroke_location) AS latitude, "
        "stroke_time_fraction, created "
        "FROM flash_data "
        "WHERE stroke_time >= " +
        starttimeString + " ORDER BY stroke_time, stroke_time_fraction, flash_id";

    if (itsDebug)
      std::cout << "SpatiaLite: " << sql << '\n';

    FlashDataItems result;

    // Spine::ReadLock lock(write_mutex);
    sqlite3pp::query qry(itsDB, sql.c_str());

    for (auto row : qry)
    {
      FlashDataItem f;

      time_t stroke_time = row.get<int>(0);
      f.stroke_time = Fmi::date_time::from_time_t(stroke_time);
      f.flash_id = row.get<int>(1);
      f.multiplicity = row.get<int>(2);
      f.peak_current = row.get<int>(3);
      f.sensors = row.get<int>(4);
      f.freedom_degree = row.get<int>(5);
      f.ellipse_angle = row.get<double>(6);
      f.ellipse_major = row.get<double>(7);
      f.ellipse_minor = row.get<double>(8);
      f.chi_square = row.get<double>(9);
      f.rise_time = row.get<double>(10);
      f.ptz_time = row.get<double>(11);
      f.cloud_indicator = row.get<int>(12);
      f.angle_indicator = row.get<int>(13);
      f.signal_indicator = row.get<int>(14);
      f.timing_indicator = row.get<int>(15);
      f.stroke_status = row.get<int>(16);
      f.data_source = row.get<int>(17);
      time_t modified_last_time = row.get<int>(18);
      f.modified_last = Fmi::date_time::from_time_t(modified_last_time);
      // this seems to always be null
      // f.modified_by = row.get<int>(19);
      f.longitude = Fmi::stod(row.get<string>(20));
      f.latitude = Fmi::stod(row.get<string>(21));
      // Without the fraction and the creation time the hash of the stroke would differ from
      // that of the same stroke read from the database, and the memory cache would keep both
      f.stroke_time_fraction = row.get<int>(22);
      if (row.column_type(23) != SQLITE_NULL)
        f.created = Fmi::date_time::from_time_t(row.get<int>(23));

      result.emplace_back(f);
    }

    return result;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading flash cache data failed!");
  }
}

FlashCounts SpatiaLite::getFlashCount(const Fmi::DateTime &starttime,
                                      const Fmi::DateTime &endtime,
                                      const Spine::TaggedLocationList &locations)
{
  try
  {
    FlashCounts flashcounts;
    flashcounts.flashcount = 0;
    flashcounts.strokecount = 0;
    flashcounts.iccount = 0;

    std::string sqltemplate =
        "SELECT "
        "IFNULL(SUM(CASE WHEN flash.multiplicity > 0 "
        "THEN 1 ELSE 0 END), 0) AS flashcount, "
        "IFNULL(SUM(CASE WHEN flash.multiplicity = 0 "
        "THEN 1 ELSE 0 END), 0) AS strokecount, "
        "IFNULL(SUM(CASE WHEN flash.cloud_indicator = 1 "
        "THEN 1 ELSE 0 END), 0) AS iccount "
        " FROM flash_data flash "
        "WHERE flash.stroke_time BETWEEN " +
        Fmi::to_string(to_epoch(starttime)) + " AND " + Fmi::to_string(to_epoch(endtime)) + " ";

    if (!locations.empty())
    {
      for (const auto &tloc : locations)
      {
        if (tloc.loc->type == Spine::Location::CoordinatePoint)
        {
          std::string lon = Fmi::to_string(tloc.loc->longitude);
          std::string lat = Fmi::to_string(tloc.loc->latitude);
          // tloc.loc->radius in kilometers and PtDistWithin uses meters
          std::string radius = Fmi::to_string(tloc.loc->radius * 1000);
          sqltemplate += " AND PtDistWithin((SELECT GeomFromText('POINT(" + lon + " " + lat +
                         ")', 4326)), flash.stroke_location, " + radius + ") = 1 ";
        }
        if (tloc.loc->type == Spine::Location::BoundingBox)
        {
          std::string bboxString = tloc.loc->name;
          Spine::BoundingBox bbox(bboxString);

          sqltemplate += "AND MbrWithin(flash.stroke_location, BuildMbr(" +
                         Fmi::to_string(bbox.xMin) + ", " + Fmi::to_string(bbox.yMin) + ", " +
                         Fmi::to_string(bbox.xMax) + ", " + Fmi::to_string(bbox.yMax) + ")) ";
        }
      }
    }

    sqltemplate += ";";

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqltemplate << '\n';

    sqlite3pp::query qry(itsDB, sqltemplate.c_str());
    sqlite3pp::query::iterator iter = qry.begin();
    if (iter != qry.end())
    {
      flashcounts.flashcount = (*iter).get<int>(0);
      flashcounts.strokecount = (*iter).get<int>(1);
      flashcounts.iccount = (*iter).get<int>(2);
    }

    return flashcounts;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting flash count failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getObservationData(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
    const Fmi::TimeZones &timezones,
    const std::unique_ptr<ObservationMemoryCache> &observationMemoryCache)
{
  try
  {
    // Legacy variable. TODO: remove unnecessary variable
    std::string stationtype = settings.stationtype;

    // This maps measurand_id and the parameter position in TimeSeriesVector

    auto qmap = buildQueryMapping(settings, stationtype, false);

    // Should we use the cache?

    bool use_memory_cache = (observationMemoryCache != nullptr);

    if (use_memory_cache)
    {
      auto cache_start_time = observationMemoryCache->getStartTime();
      use_memory_cache =
          (!cache_start_time.is_not_a_date_time() && cache_start_time <= settings.starttime);
    }

    LocationDataItems observations =
        (use_memory_cache ? observationMemoryCache->read_observations(
                                stations, settings, stationInfo, settings.stationgroups, qmap)
                          : readObservationDataFromDB(
                                stations, settings, stationInfo, qmap, settings.stationgroups));

    std::set<int> observed_fmisids;
    for (const auto &item : observations)
      observed_fmisids.insert(item.data.fmisid);

    // Map fmisid to station information
    Engine::Observation::StationMap fmisid_to_station =
        mapQueryStations(stations, observed_fmisids);

    return buildTimeSeriesFromObservations(
        observations, settings, stationtype, fmisid_to_station, qmap, timeSeriesOptions, timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting cached data from SpatiaLite failed!");
  }
}

TS::TimeSeriesVectorPtr SpatiaLite::getObservationDataForMovingStations(
    const Settings &settings,
    const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
    const Fmi::TimeZones &timezones)
{
  try
  {
    // This maps measurand_id and the parameter position in TimeSeriesVector
    auto qmap = buildQueryMapping(settings, settings.stationtype, false);

    LocationDataItems observations =
        readObservationDataOfMovingStationsFromDB(settings, qmap, settings.stationgroups);

    StationMap fmisid_to_station;
    for (const auto &item : observations)
    {
      Spine::Station station;
      station.fmisid = item.data.fmisid;
      station.longitude = item.longitude;
      station.latitude = item.latitude;
      station.elevation = item.elevation;
      station.type = settings.stationtype;
      fmisid_to_station[station.fmisid] = station;
    }

    return buildTimeSeriesFromObservations(observations,
                                           settings,
                                           settings.stationtype,
                                           fmisid_to_station,
                                           qmap,
                                           timeSeriesOptions,
                                           timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting cached data from SpatiaLite database failed!");
  }
}

LocationDataItems SpatiaLite::readObservationDataOfMovingStationsFromDB(
    const Settings &settings,
    const QueryMapping &qmap,
    const std::set<std::string> & /* stationgroup_codes */)
{
  try
  {
    LocationDataItems ret;

    // Safety check
    if (qmap.measurandIds.empty())
      return ret;

    auto measurand_ids = Fmi::join(qmap.measurandIds);
    auto producerIds = Fmi::join(settings.producer_ids);

    auto fmisids =
        Fmi::join(settings.taggedFMISIDs, [](const auto &value) { return value.fmisid; });

    std::string starttime = Fmi::to_string(to_epoch(settings.starttime));
    std::string endtime = Fmi::to_string(to_epoch(settings.endtime));

    std::string sqlStmt =
        "SELECT data.fmisid, data.sensor_no, data.data_time, data.measurand_id, data.data_value, "
        "data.data_quality, data.data_source, m.lon, m.lat, m.elev, data.measurand_no FROM "
        "observation_data "
        "data JOIN moving_locations m ON (m.station_id = data.fmisid and data.data_time between "
        "m.sdate and m.edate) "
        "AND data.fmisid IN (" +
        fmisids +
        ") "
        "AND data.data_time >= " +
        starttime + " AND data.data_time <= " + endtime + " AND data.measurand_id IN (" +
        measurand_ids + ") ";
    if (!producerIds.empty())
      sqlStmt += ("AND data.producer_id IN (" + producerIds + ") ");
    sqlStmt += getSensorQueryCondition(qmap.sensorNumberToMeasurandIds);
    sqlStmt += "AND " + settings.dataFilter.getSqlClause("data_quality", "data.data_quality") +
               " GROUP BY data.fmisid, data.sensor_no, data.data_time, data.measurand_id, "
               "data.data_value, data.data_quality, data.data_source, m.lon, m.lat, m.elev, "
               "data.measurand_no ORDER BY data.fmisid ASC, data.data_time ASC";

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqlStmt << '\n';

    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    for (const auto row : qry)
    {
      if (row.column_type(4) == SQLITE_NULL)  // data_value
        continue;
      if (row.column_type(5) == SQLITE_NULL)  // data_quality
        continue;

      LocationDataItem obs;
      obs.data.fmisid = row.get<int>(0);
      obs.data.sensor_no = row.get<int>(1);
      time_t data_time = row.get<int>(2);
      obs.data.data_time = Fmi::date_time::from_time_t(data_time);
      obs.data.measurand_id = row.get<int>(3);
      obs.data.data_value = row.get<double>(4);
      obs.data.data_quality = row.get<double>(5);
      obs.data.data_source = row.get<double>(6);
      obs.longitude = row.get<double>(7);
      obs.latitude = row.get<double>(8);
      obs.elevation = row.get<double>(9);
      obs.data.measurand_no = row.get<int>(10);
      obs.stationtype = settings.stationtype;
      ret.emplace_back(obs);
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Fetching data from SpatiaLite database failed!");
  }
}

void SpatiaLite::initObservationMemoryCache(
    const Fmi::DateTime &starttime,
    const std::unique_ptr<ObservationMemoryCache> &observationMemoryCache)
{
  try
  {
    // Read all observations starting from the given time
    std::string sql =
        "SELECT data_time, modified_last, data_value, fmisid, sensor_no, measurand_id, "
        "producer_id, measurand_no, data_quality, data_source "
        "FROM observation_data "
        "WHERE observation_data.data_time >= " +
        Fmi::to_string(to_epoch(starttime)) + " ORDER BY fmisid ASC, data_time ASC";

    sqlite3pp::query qry(itsDB, sql.c_str());

    DataItems observations;

    for (const auto row : qry)
    {
      if (row.column_type(2) == SQLITE_NULL)  // data_value
        continue;
      if (row.column_type(8) == SQLITE_NULL)  // data_quality
        continue;

      DataItem obs;
      time_t data_time = row.get<int>(0);
      time_t modified_last_time = row.get<int>(1);
      obs.data_time = Fmi::date_time::from_time_t(data_time);
      obs.modified_last = Fmi::date_time::from_time_t(modified_last_time);
      obs.data_value = row.get<double>(2);
      obs.fmisid = row.get<int>(3);
      obs.sensor_no = row.get<int>(4);
      obs.measurand_id = row.get<int>(5);
      obs.producer_id = row.get<int>(6);
      obs.measurand_no = row.get<int>(7);
      obs.data_quality = row.get<int>(8);
      if (row.column_type(9) != SQLITE_NULL)  // NULL stays -1 as in all other readers
        obs.data_source = row.get<int>(9);
      observations.emplace_back(obs);
    }

    // Feed them into the cache

    observationMemoryCache->fill(observations);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Initializing observation memory cache failed!");
  }
}

void SpatiaLite::initExtMemoryCache(const Fmi::DateTime &starttime,
                                    const std::unique_ptr<ObservationMemoryCache> &extMemoryCache)
{
  try
  {
    // Read all observations starting from the given time
    std::string sql =
        "SELECT data_time, modified_last, data_value, fmisid, sensor_no, measurand_id, "
        "producer_id, measurand_no, data_quality, data_source "
        "FROM weather_data "
        "WHERE weather_data.data_time >= " +
        Fmi::to_string(to_epoch(starttime)) + " ORDER BY fmisid ASC, data_time ASC";

    sqlite3pp::query qry(itsDB, sql.c_str());

    DataItems observations;

    for (const auto row : qry)
    {
      if (row.column_type(2) == SQLITE_NULL)  // data_value
        continue;
      if (row.column_type(8) == SQLITE_NULL)  // data_quality
        continue;

      DataItem obs;
      time_t data_time = row.get<int>(0);
      time_t modified_last_time = row.get<int>(1);
      obs.data_time = Fmi::date_time::from_time_t(data_time);
      obs.modified_last = Fmi::date_time::from_time_t(modified_last_time);
      obs.data_value = row.get<double>(2);
      obs.fmisid = row.get<int>(3);
      obs.sensor_no = row.get<int>(4);
      obs.measurand_id = row.get<int>(5);
      obs.producer_id = row.get<int>(6);
      obs.measurand_no = row.get<int>(7);
      obs.data_quality = row.get<int>(8);
      if (row.column_type(9) != SQLITE_NULL)  // NULL stays -1 as in all other readers
        obs.data_source = row.get<int>(9);
      observations.emplace_back(obs);
    }

    // Feed them into the cache

    extMemoryCache->fill(observations);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Initializing observation memory cache failed!");
  }
}

void SpatiaLite::fetchWeatherDataQCData(const std::string &sqlStmt,
                                        const StationInfo &stationInfo,
                                        const std::set<std::string> &stationgroup_codes,
                                        const TS::RequestLimits &requestLimits,
                                        LocationDataItems &cacheData)
{
  try
  {
    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    std::set<int> fmisids;
    std::set<Fmi::DateTime> obstimes;
    for (const auto row : qry)
    {
      int fmisid = row.get<int>(0);
      unsigned int obstime_db = row.get<int>(1);
      Fmi::DateTime obstime = Fmi::date_time::from_time_t(obstime_db);
      // Get latitude, longitude, elevation from station info. The database may contain
      // observations dated outside the validity period of the station: as for observation_data
      // such a row is kept without the station information instead of failing the request.
      double latitude = 0;
      double longitude = 0;
      double elevation = 0;
      std::string stationtype;
      try
      {
        const Spine::Station &s = stationInfo.getStation(fmisid, stationgroup_codes, obstime);
        latitude = s.latitude;
        longitude = s.longitude;
        elevation = s.elevation;
        stationtype = s.type;
      }
      catch (...)
      {
      }

      int measurand_id = row.get<int>(2);
      std::optional<double> data_value;
      if (row.column_type(3) != SQLITE_NULL)
        data_value = row.get<double>(3);
      int measurand_no = row.get<int>(4);
      int sensor_no = row.get<int>(5);
      int data_quality = 0;
      if (row.column_type(6) != SQLITE_NULL)
        data_quality = row.get<int>(6);
      int data_source = -1;
      if (row.column_type(7) != SQLITE_NULL)
        data_source = row.get<int>(7);
      int producer_id = row.get<int>(8);

      DataItem item{obstime,
                    obstime,
                    data_value,
                    fmisid,
                    sensor_no,
                    measurand_id,
                    producer_id,
                    measurand_no,
                    data_quality,
                    data_source};
      LocationDataItem loc_item{item, longitude, latitude, elevation, stationtype};
      cacheData.push_back(loc_item);

      fmisids.insert(fmisid);
      obstimes.insert(obstime);

      check_request_limit(requestLimits, fmisids.size(), TS::RequestLimitMember::LOCATIONS);
      check_request_limit(requestLimits, obstimes.size(), TS::RequestLimitMember::TIMESTEPS);
      check_request_limit(requestLimits, cacheData.size(), TS::RequestLimitMember::ELEMENTS);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed");
  }
}

std::string SpatiaLite::sqlSelectFromWeatherDataQCData(const Settings &settings,
                                                       const std::string &params,
                                                       const std::string &station_ids) const
{
  // This should be close to readObservationDataFromDB
  try
  {
    if (station_ids.empty())
      return {};

    auto starttime = to_epoch(settings.starttime);
    auto endtime = to_epoch(settings.endtime);

    std::string sqlStmt =
        "SELECT data.fmisid AS fmisid, data.data_time AS obstime, measurand_id, data_value, "
        "measurand_no, data.sensor_no AS sensor_no, data_quality, data_source, producer_id FROM "
        "weather_data data "
        "WHERE data.fmisid IN (" +
        station_ids +
        ") "
        "AND data.data_time";

    if (starttime == endtime)
      sqlStmt += "=" + Fmi::to_string(starttime);
    else
      sqlStmt += " BETWEEN " + Fmi::to_string(starttime) + " AND " + Fmi::to_string(endtime);

    sqlStmt += " AND data.measurand_id IN (" + params + ") ";

    sqlStmt += "AND " + settings.dataFilter.getSqlClause("data_quality", "data.data_quality") +
               "ORDER BY fmisid ASC, obstime ASC";

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqlStmt << '\n';

    return sqlStmt;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Constructing SQL statement for SpatiaLite cache query failed!");
  }
}

std::string SpatiaLite::getWeatherDataQCParams(const std::set<std::string> &param_set) const
{
  try
  {
    // In sqlite cache parameters are stored as integer
    std::string params;
    for (const auto &pname : param_set)
    {
      int int_parameter = itsParameterMap->getRoadAndForeignIds().stringToInteger(pname);
      if (!params.empty())
        params += ",";
      params += Fmi::to_string(int_parameter);
    }
    return params;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed");
  }
}

void SpatiaLite::getMovingStations(Spine::Stations &stations,
                                   const Settings &settings,
                                   const std::string &wkt)
{
  try
  {
    auto sdate = Fmi::to_string(to_epoch(settings.starttime));
    auto edate = Fmi::to_string(to_epoch(settings.endtime));

    std::string sqlStmt =
        ("SELECT distinct station_id FROM moving_locations WHERE ((sdate BETWEEN " + sdate +
         " AND " + edate + ") OR (edate BETWEEN " + sdate + " AND " + edate +
         ") OR (sdate <= " + sdate + " AND edate >=" + edate +
         ")) AND ST_Contains(ST_GeomFromText('" + wkt + "'),MakePoint(lon, lat))");

    if (itsDebug)
      std::cout << "SpatiaLite: " << sqlStmt << '\n';

    sqlite3pp::query qry(itsDB, sqlStmt.c_str());

    DataItems observations;

    for (const auto row : qry)
    {
      Spine::Station station;
      station.fmisid = row.get<int>(0);
      stations.push_back(station);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Fmi::DateTime SpatiaLite::getLatestDataUpdateTime(const std::string &tablename,
                                                  const Fmi::DateTime &starttime,
                                                  const std::string &producer_ids,
                                                  const std::string & /* measurand_ids */)
{
  try
  {
    auto start_time = to_epoch(starttime);

    Fmi::DateTime ret = Fmi::DateTime::NOT_A_DATE_TIME;

    std::string sqlStmt;
    if (tablename == OBSERVATION_DATA_TABLE)
    {
      sqlStmt =
          "select max(modified_last) from observation_data where modified_last IS NOT NULL AND "
          "modified_last >=" +
          Fmi::to_string(start_time);
      if (!producer_ids.empty())
        sqlStmt.append(" AND producer_id in(" + producer_ids + ")");
    }
    else if (tablename == WEATHER_DATA_QC_TABLE)
    {
      sqlStmt =
          "select max(modified_last) from weather_data where modified_last IS NOT NULL AND "
          "modified_last >=" +
          Fmi::to_string(start_time);
    }
    else if (tablename == FLASH_DATA_TABLE)
      sqlStmt =
          "select max(modified_last) from flash_data where modified_last IS NOT NULL AND "
          "modified_last >=" +
          Fmi::to_string(start_time);

    // std::cout << "Spatialite::getLatestDataUpdateTime: "<< sqlStmt << '\n';

    if (!sqlStmt.empty())
    {
      sqlite3pp::query qry(itsDB, sqlStmt.c_str());

      for (const auto row : qry)
      {
        if (row.column_type(0) != SQLITE_NULL)
        {
          auto epoch_time = row.get<int>(0);
          auto ptime_time = Fmi::date_time::from_time_t(epoch_time);
          ret = ptime_time;
        }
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
