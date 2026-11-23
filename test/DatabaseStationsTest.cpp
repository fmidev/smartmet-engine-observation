#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DatabaseStations.h"
#include "EngineParameters.h"
#include "Settings.h"
#include "StationInfo.h"
#include "StationSettings.h"
#include <macgyver/DateTime.h>
#include <spine/ConfigBase.h>
#include <libconfig.h++>
#include <memory>
#include <string>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

namespace
{
const std::string stationFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";

// The minimal engine configuration: no database drivers, one station type
const char* config_text = R"(
serializedStationsFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";
dbRegistryFolderPath = "/tmp";
parameters = [];
stationtypes = ["road"];
stationtypelist:
(
  {
    stationtype = "road";
    stationGroups = ["EXTRWS", "EXTRWYWS"];
  }
);
database_driver_info: ( );
)";

EngineParametersPtr make_parameters()
{
  auto lc = std::make_shared<libconfig::Config>();
  lc->readString(config_text);
  Spine::ConfigBase cfg(lc, "DatabaseStationsTest");
  auto params = std::make_shared<EngineParameters>(cfg);
  params->stationInfo.store(std::make_shared<StationInfo>(stationFile));
  return params;
}
}  // namespace

TEST_CASE("Road weather station identifiers are translated to fmisids")
{
  EngineParametersPtr params = make_parameters();
  DatabaseStations dbstations(params, nullptr);

  Settings settings;
  settings.stationtype = "road";
  settings.starttime = Fmi::DateTime::from_string("2010-01-01 00:00:00");
  settings.endtime = Fmi::DateTime::from_string("2010-01-02 00:00:00");

  // Find a road station valid at the end time
  auto info = params->stationInfo.load();
  int rwsid = -1;
  int fmisid = -1;
  for (const auto& s : info->stations)
    if (s.rwsid > 0 && settings.endtime >= s.station_start && settings.endtime <= s.station_end)
    {
      rwsid = s.rwsid;
      fmisid = s.fmisid;
      break;
    }
  REQUIRE(rwsid > 0);

  StationSettings stationSettings;
  stationSettings.rwsids.push_back(rwsid);

  auto result = dbstations.translateToFMISID(settings, stationSettings);

  REQUIRE(result.size() == 1);
  REQUIRE(result.front().fmisid == fmisid);
  REQUIRE(result.front().tag == std::to_string(rwsid));
}
