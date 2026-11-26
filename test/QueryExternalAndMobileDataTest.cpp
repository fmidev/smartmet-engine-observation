#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "ExternalAndMobileProducerConfig.h"
#include "FmiIoTStation.h"
#include "ParameterMap.h"
#include "PostgreSQLObsDB.h"
#include "QueryExternalAndMobileData.h"
#include "Settings.h"
#include "StationtypeConfig.h"
#include <macgyver/DateTime.h>
#include <macgyver/PostgreSQLConnection.h>
#include <macgyver/TimeZones.h>
#include <spine/Parameter.h>
#include <timeseries/TimeSeriesInclude.h>
#include <memory>
#include <string>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

namespace
{
// Any database will do: the local test database has no mobile observations, and the tests
// below are about requests which must be answered without a query.
Fmi::Database::PostgreSQLConnectionOptions test_database()
{
  Fmi::Database::PostgreSQLConnectionOptions options;
  options.host = "smartmet-test";
  options.port = 5444;
  options.database = "fminames";
  options.username = "fminames_user";
  options.password = "fminames_pw";
  return options;
}

// The tests need a PostgreSQL server. Without one (as in the CI containers) they are skipped.
bool database_available()
{
  static const bool available = []
  {
    try
    {
      Fmi::Database::PostgreSQLConnection conn(test_database());
      return conn.isConnected();
    }
    catch (...)
    {
      return false;
    }
  }();
  if (!available)
    WARN("No test database at smartmet-test:5444, test skipped");
  return available;
}

// The tables of mobile observations as temporary tables of the session, with one observation
// of the given producer and measurand
void create_observation(PostgreSQLObsDB& db, int producer, int measurand, double value)
{
  auto& conn = db.getConnection();
  conn.executeNonTransaction(
      "CREATE TEMP TABLE ext_obsdata (prod_id integer, station_id integer, dataset_id text,"
      " data_level integer, mid integer, sensor_no integer, data_time timestamp,"
      " data_value numeric, data_value_txt text, data_quality integer, ctrl_status integer,"
      " created timestamp, altitude numeric, geom geometry)");
  conn.executeNonTransaction(
      "CREATE TEMP TABLE ext_station_v1 (prod_id integer, station_id integer,"
      " station_code text)");
  conn.executeNonTransaction("INSERT INTO ext_station_v1 VALUES (" + std::to_string(producer) +
                             ", 7, 'station1')");
  conn.executeNonTransaction(
      "INSERT INTO ext_obsdata VALUES (" + std::to_string(producer) + ", 7, 'x', 0, " +
      std::to_string(measurand) + ", 1, '2026-09-01 10:00:00', " + std::to_string(value) +
      ", NULL, 1, 0, '2026-09-01 10:01:00', 10, ST_GeomFromText('POINT(25 60)', 4326))");
}

// A request for everything in the morning of the observation
Settings request(const std::string& producer, const std::string& parameter)
{
  Settings settings;
  settings.stationtype = producer;
  settings.timezone = "UTC";
  settings.starttime = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  settings.endtime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  settings.parameters.emplace_back(parameter, Spine::Parameter::Type::Data);
  return settings;
}
}  // namespace

TEST_CASE("The database gives one time series for each requested parameter")
{
  if (!database_available())
    return;

  auto stations = std::make_shared<FmiIoTStations>();
  ExternalAndMobileProducerConfig config;
  config.emplace("fmi_iot",
                 ExternalAndMobileProducerConfigItem(
                     ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));

  StationtypeConfig stationtypes;
  ParameterMapPtr parametermap = std::make_shared<ParameterMap>();
  PostgreSQLObsDB db(test_database(), stationtypes, parametermap);
  create_observation(db, 4, 8165, 12.5);

  QueryExternalAndMobileData query(config, stations);
  Fmi::TimeZones timezones;
  TS::TimeSeriesGeneratorOptions options;
  options.startTime = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  options.endTime = Fmi::DateTime::from_string("2026-09-01 12:00:00");

  auto result = query.values(db, request("fmi_iot", "ta"), options, timezones);
  REQUIRE(result);
  REQUIRE(result->size() == 1);
  REQUIRE(result->at(0).size() == 1);
  REQUIRE(result->at(0).front().value == TS::Value(12.5));
}

TEST_CASE("RoadCloud measurands with upper case letters in their names have values")
{
  if (!database_available())
    return;

  // PostgreSQL returns the names of the result columns in lower case
  auto stations = std::make_shared<FmiIoTStations>();
  ExternalAndMobileProducerConfig config;
  config.emplace("roadcloud",
                 ExternalAndMobileProducerConfigItem(
                     ProducerId(1), Measurands{{"abc_activation", 12}}, "ext_obsdata"));

  StationtypeConfig stationtypes;
  ParameterMapPtr parametermap = std::make_shared<ParameterMap>();
  PostgreSQLObsDB db(test_database(), stationtypes, parametermap);
  create_observation(db, 1, 12, 1);

  QueryExternalAndMobileData query(config, stations);
  Fmi::TimeZones timezones;
  TS::TimeSeriesGeneratorOptions options;
  options.startTime = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  options.endTime = Fmi::DateTime::from_string("2026-09-01 12:00:00");

  auto result = query.values(db, request("roadcloud", "abc_activation"), options, timezones);
  REQUIRE(result);
  REQUIRE(result->size() == 1);
  REQUIRE(result->at(0).size() == 1);
  REQUIRE(result->at(0).front().value == TS::Value(1.0));
}

TEST_CASE("An ITMF request for an area without ITMF stations returns nothing")
{
  if (!database_available())
    return;

  const auto t1 = Fmi::DateTime::from_string("2000-01-01 00:00:00");
  const auto t2 = Fmi::DateTime::from_string("2100-01-01 00:00:00");

  // One station of another target group than ITMF (1201) in the area
  auto stations = std::make_shared<FmiIoTStations>();
  stations->addStation("station1", 1000, 25, 60, 10, t1, t2);

  ExternalAndMobileProducerConfig config;
  config.emplace("fmi_iot",
                 ExternalAndMobileProducerConfigItem(
                     ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));

  Settings settings;
  settings.stationtype = "fmi_iot";
  settings.stationtype_specifier = "itmf";
  settings.timezone = "UTC";
  settings.starttime = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  settings.endtime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  settings.wktArea = "POLYGON((24 59,26 59,26 61,24 61,24 59))";
  settings.parameters.emplace_back("ta", Spine::Parameter::Type::Data);

  StationtypeConfig stationtypes;
  ParameterMapPtr parametermap = std::make_shared<ParameterMap>();
  PostgreSQLObsDB db(test_database(), stationtypes, parametermap);

  QueryExternalAndMobileData query(config, stations);
  Fmi::TimeZones timezones;
  TS::TimeSeriesGeneratorOptions options;

  // Without a station restriction the observations of all stations would be read
  TS::TimeSeriesVectorPtr result;
  REQUIRE_NOTHROW(result = query.values(db, settings, options, timezones));
  REQUIRE(result);
  for (const auto& ts : *result)
    REQUIRE(ts.empty());
}
