#include "CommonDatabaseFunctions.h"
#include "ObservationMemoryCache.h"
#include "Settings.h"
#include "StationInfo.h"
#include "Utils.h"
#include <boost/algorithm/string.hpp>
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <spine/Parameter.h>
#include <timeseries/TimeSeriesInclude.h>
#include <algorithm>
#include <initializer_list>
#include <map>
#include <optional>
#include <utility>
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
using namespace Utils;

TS::TimeSeriesVectorPtr CommonDatabaseFunctions::getMagnetometerData(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const Fmi::TimeZones &timezones)
{
  try
  {
    TS::TimeSeriesGeneratorOptions opt;
    opt.startTime = settings.starttime;
    opt.endTime = settings.endtime;
    opt.timeStep = settings.timestep;
    opt.startTimeUTC = false;
    opt.endTimeUTC = false;

    return getMagnetometerData(stations, settings, stationInfo, opt, timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Fetching data from SpatiaLite LocationDataItems cache failed!");
  }
}

TS::TimeSeriesVectorPtr CommonDatabaseFunctions::getWeatherDataQCData(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const Fmi::TimeZones &timezones,
    const std::unique_ptr<ObservationMemoryCache> &extMemoryCache)
{
  try
  {
    TS::TimeSeriesGeneratorOptions opt;
    opt.startTime = settings.starttime;
    opt.endTime = settings.endtime;
    opt.timeStep = settings.timestep;
    opt.startTimeUTC = false;
    opt.endTimeUTC = false;

    return getWeatherDataQCData(stations, settings, stationInfo, opt, timezones, extMemoryCache);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Fetching data from SpatiaLite LocationDataItems cache failed!");
  }
}

TS::TimeSeriesVectorPtr CommonDatabaseFunctions::getWeatherDataQCData(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
    const Fmi::TimeZones &timezones,
    const std::unique_ptr<ObservationMemoryCache> &extMemoryCache)
{
  try
  {
    // Producer 'fmi' is deprecated
    std::string stationtype = settings.stationtype;
    if (stationtype == "fmi")
      stationtype = "observations_fmi";

    std::string qstations;
    std::map<int, Spine::Station> fmisid_to_station;

    for (const Spine::Station &s : stations)
    {
      if (stationInfo.belongsToGroup(s.fmisid, settings.stationgroups))
      {
        fmisid_to_station.insert(std::make_pair(s.fmisid, s));
        qstations += Fmi::to_string(s.fmisid) + ",";
      }
    }

    // Extra safety check or pop_back() would be undefined behaviour (this has happened)
    if (qstations.empty())
      throw Fmi::Exception(BCP, "Requested stations do not belong to the correct station type");

    qstations.pop_back();  // remove extra comma

    std::string params =
        getWeatherDataQCParams(getWeatherDataQCParameterNames(settings, stationtype));

    // Nothing to read from the database: all requested data parameters are unavailable for
    // the station type (the engine gives them columns of missing values) or only special
    // parameters were requested. Return an empty result as the other observation tables do.
    if (params.empty())
      return initializeResultVector(settings);

    auto qmap = buildQueryMapping(settings, stationtype, true);

    LocationDataItems observations;

    // See if we can use the memory cache if it exists and starttime is ok
    bool use_memory_cache = (extMemoryCache != nullptr);
    if (use_memory_cache)
    {
      auto cache_start_time = extMemoryCache->getStartTime();
      use_memory_cache =
          (!cache_start_time.is_not_a_date_time() && cache_start_time <= settings.starttime);
    }

    if (use_memory_cache)
    {
      observations = extMemoryCache->read_observations(
          stations, settings, stationInfo, settings.stationgroups, qmap);
    }
    else
    {
      // But this is WRONG. Only Oracle and DB should generate this SQL query, and sqlite
      // should use its own code instead.

      std::string query = sqlSelectFromWeatherDataQCData(settings, params, qstations);
      fetchWeatherDataQCData(
          query, stationInfo, settings.stationgroups, settings.requestLimits, observations);
    }

    return buildTimeSeriesFromObservations(
        observations, settings, stationtype, fmisid_to_station, qmap, timeSeriesOptions, timezones,
        true);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting weather data qc data failed!");
  }
}

TS::TimeSeriesVectorPtr CommonDatabaseFunctions::getObservationData(
    const Spine::Stations &stations,
    const Settings &settings,
    const StationInfo &stationInfo,
    const Fmi::TimeZones &timezones,
    const std::unique_ptr<ObservationMemoryCache> &observationMemoryCache)
{
  try
  {
    TS::TimeSeriesGeneratorOptions opt;
    opt.startTime = settings.starttime;
    opt.endTime = settings.endtime;
    opt.timeStep = settings.timestep;
    opt.startTimeUTC = false;
    opt.endTimeUTC = false;

    return getObservationData(
        stations, settings, stationInfo, opt, timezones, observationMemoryCache);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Fetching data from SpatiaLite LocationDataItems cache failed!");
  }
}

std::string CommonDatabaseFunctions::getWeatherDataQCParams(
    const std::set<std::string> &param_set) const
{
  try
  {
    std::string params;
    for (const auto &pname : param_set)
      params += ("'" + pname + "',");
    params = trimCommasFromEnd(params);
    return params;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP,
                                "Fetching data from SpatiaLite LocationDataItems cache failed!");
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
