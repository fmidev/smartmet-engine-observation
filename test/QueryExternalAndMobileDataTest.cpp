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
}  // namespace

TEST_CASE("An ITMF request for an area without ITMF stations returns nothing")
{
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
