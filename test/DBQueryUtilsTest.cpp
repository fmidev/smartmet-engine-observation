#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DBQueryUtils.h"
#include "LocationDataItem.h"
#include "ParameterMap.h"
#include "Settings.h"
#include <macgyver/DateTime.h>
#include <macgyver/TimeZones.h>
#include <spine/Parameter.h>
#include <spine/Station.h>
#include <timeseries/TimeSeriesInclude.h>
#include <memory>
#include <string>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

namespace
{
const std::string stationtype = "observations_fmi";

// Gives access to the protected time series builder
class Utils : public DBQueryUtils
{
 public:
  explicit Utils(const ParameterMapPtr& pm) : DBQueryUtils(pm) {}
  using DBQueryUtils::buildQueryMapping;
  using DBQueryUtils::buildTimeSeriesFromObservations;
  using DBQueryUtils::getSensorQueryCondition;
};

LocationDataItem observation(int fmisid, const std::string& time, double value)
{
  LocationDataItem item;
  item.data.fmisid = fmisid;
  item.data.data_time = Fmi::DateTime::from_string(time);
  item.data.measurand_id = 1;
  item.data.data_value = value;
  item.stationtype = stationtype;
  return item;
}

Spine::Station station(int fmisid)
{
  Spine::Station s;
  s.fmisid = fmisid;
  s.timezone = "UTC";
  return s;
}

// Hourly temperatures for 12:00...14:00 UTC with only the listed timesteps
TS::TimeSeriesVectorPtr build(const LocationDataItems& observations)
{
  auto pm = std::make_shared<ParameterMap>();
  pm->addStationParameterMap("t2m", {{stationtype, "1"}});
  ParameterMapPtr parametermap = pm;

  Utils utils(parametermap);
  utils.setAdditionalTimestepOption(AdditionalTimestepOption::JustRequestedTimesteps);

  Settings settings;
  settings.stationtype = stationtype;
  settings.timezone = "UTC";
  settings.starttime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  settings.endtime = Fmi::DateTime::from_string("2026-09-01 14:00:00");
  settings.timestep = 60;
  settings.parameters.emplace_back("t2m", Spine::Parameter::Type::Data);

  TS::TimeSeriesGeneratorOptions options;
  options.startTime = settings.starttime;
  options.endTime = settings.endtime;
  options.timeStep = settings.timestep;

  StationMap stations;
  stations[100] = station(100);
  stations[200] = station(200);
  stations[300] = station(300);

  Fmi::TimeZones timezones;
  auto qmap = utils.buildQueryMapping(settings, stationtype, false);

  return utils.buildTimeSeriesFromObservations(
      observations, settings, stationtype, stations, qmap, options, timezones);
}
}  // namespace

TEST_CASE("A station without observations at the listed timesteps does not hide other stations")
{
  LocationDataItems good = {observation(200, "2026-09-01 12:00:00", 1),
                            observation(200, "2026-09-01 13:00:00", 2),
                            observation(200, "2026-09-01 14:00:00", 3)};

  SECTION("All stations have observations at the listed timesteps")
  {
    auto result = build(good);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 3);
  }

  SECTION("An earlier station has an observation between the timesteps only")
  {
    auto observations = good;
    observations.push_back(observation(100, "2026-09-01 12:10:00", 9));
    auto result = build(observations);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 3);
    REQUIRE(result->at(0).front().value == TS::Value(1.0));
    REQUIRE(result->at(0).back().value == TS::Value(3.0));
  }

  SECTION("A later station has an observation between the timesteps only")
  {
    auto observations = good;
    observations.push_back(observation(300, "2026-09-01 12:10:00", 9));
    auto result = build(observations);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 3);
  }
}

TEST_CASE("A quality flag parameter gives the flag of its own parameter")
{
  auto pm = std::make_shared<ParameterMap>();
  pm->addStationParameterMap("rh", {{stationtype, "2"}});
  pm->addStationParameterMap("t2m", {{stationtype, "1"}});
  ParameterMapPtr parametermap = pm;

  Utils utils(parametermap);

  Settings settings;
  settings.stationtype = stationtype;
  settings.timezone = "UTC";
  settings.starttime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  settings.endtime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  settings.timestep = 60;
  for (const char* name : {"rh", "t2m", "qc_rh", "qc_t2m"})
    settings.parameters.emplace_back(name, Spine::Parameter::Type::Data);

  TS::TimeSeriesGeneratorOptions options;
  options.startTime = settings.starttime;
  options.endTime = settings.endtime;
  options.timeStep = settings.timestep;

  StationMap stations;
  stations[100] = station(100);

  // Humidity 80 with the quality flag 1 and temperature 15 with the quality flag 5
  auto rh = observation(100, "2026-09-01 12:00:00", 80);
  rh.data.measurand_id = 2;
  rh.data.data_quality = 1;
  auto t2m = observation(100, "2026-09-01 12:00:00", 15);
  t2m.data.data_quality = 5;

  Fmi::TimeZones timezones;
  auto qmap = utils.buildQueryMapping(settings, stationtype, false);
  auto result = utils.buildTimeSeriesFromObservations(
      {rh, t2m}, settings, stationtype, stations, qmap, options, timezones);

  REQUIRE(result->size() == 4);
  for (const auto& ts : *result)
    REQUIRE(ts.size() == 1);
  REQUIRE(result->at(0).front().value == TS::Value(80.0));
  REQUIRE(result->at(1).front().value == TS::Value(15.0));
  REQUIRE(result->at(2).front().value == TS::Value(1));
  REQUIRE(result->at(3).front().value == TS::Value(5));
}

TEST_CASE("The measurands of a derived parameter are read from the default sensor")
{
  auto pm = std::make_shared<ParameterMap>();
  pm->addStationParameterMap("t2m", {{stationtype, "1"}});
  pm->addStationParameterMap("winddirection", {{stationtype, "20"}});
  ParameterMapPtr parametermap = pm;
  Utils utils(parametermap);

  Settings settings;
  settings.stationtype = stationtype;
  settings.parameters.emplace_back("t2m", Spine::Parameter::Type::Data);
  settings.parameters.emplace_back("windcompass8", Spine::Parameter::Type::DataDerived);

  SECTION("no sensor is named")
  {
    auto qmap = utils.buildQueryMapping(settings, stationtype, false);
    REQUIRE(Utils::getSensorQueryCondition(qmap.sensorNumberToMeasurandIds) ==
            "AND data.measurand_no = 1 ");
  }

  SECTION("the only regular parameter names a sensor")
  {
    // The wind direction is not asked from sensor 2, and must not be left out
    settings.parameters[0].setSensorNumber(2);
    auto qmap = utils.buildQueryMapping(settings, stationtype, false);
    REQUIRE(Utils::getSensorQueryCondition(qmap.sensorNumberToMeasurandIds) ==
            "AND ((data.sensor_no = 2 AND data.measurand_id = 1) OR data.measurand_no = 1) ");
  }
}
