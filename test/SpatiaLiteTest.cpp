#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DataItem.h"
#include "EngineParameters.h"
#include "InsertStatus.h"
#include "Keywords.h"
#include "LocationDataItem.h"
#include "Settings.h"
#include "SpatiaLite.h"
#include "SpatiaLiteCacheParameters.h"
#include "StationInfo.h"
#include <macgyver/DateTime.h>
#include <macgyver/TimeZones.h>
#include <spine/ConfigBase.h>
#include <spine/Parameter.h>
#include <spine/Station.h>
#include <timeseries/TimeSeriesInclude.h>
#include <filesystem>
#include <fstream>
#include <libconfig.h++>
#include <memory>
#include <sqlite3.h>
#include <string>
#include <unistd.h>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

namespace
{
// The minimal engine configuration: no database drivers, one station type
const char* config_text = R"(
serializedStationsFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";
dbRegistryFolderPath = "/tmp";
parameters = [];
stationtypes = ["flash"];
stationtypelist:
(
  {
    stationtype = "flash";
  }
);
database_driver_info: ( );
)";

EngineParametersPtr make_parameters()
{
  auto lc = std::make_shared<libconfig::Config>();
  lc->readString(config_text);
  Spine::ConfigBase cfg(lc, "SpatiaLiteTest");
  return std::make_shared<EngineParameters>(cfg);
}

// A cache file removed when the test ends
struct TemporaryCacheFile
{
  std::filesystem::path path = std::filesystem::temp_directory_path() /
                               ("smartmet_observation_SpatiaLiteTest_" +
                                std::to_string(getpid()) + ".sqlite");
  // The file must exist, otherwise the cache would be opened read only
  TemporaryCacheFile()
  {
    remove();
    std::ofstream out(path);
  }
  ~TemporaryCacheFile() { remove(); }
  void remove() const
  {
    std::error_code ec;
    for (const char* suffix : {"", "-wal", "-shm", "-journal"})
      std::filesystem::remove(path.string() + suffix, ec);
  }
};

}  // namespace

TEST_CASE("An observation outside the validity period of its station does not fail the request")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);
  StationInfo stationinfo("/usr/share/smartmet/test/data/sqlite/stations.txt");

  // Kumpula was established in 2005. The databases do contain observations dated outside the
  // validity periods of the stations.
  DataItem valid;
  valid.fmisid = 101004;
  valid.measurand_id = 1;
  valid.producer_id = 1;
  valid.data_time = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  valid.modified_last = valid.data_time;
  valid.data_value = 12.5;
  DataItem invalid = valid;
  invalid.data_time = Fmi::DateTime::from_string("2000-01-01 00:00:00");
  REQUIRE_THROWS(stationinfo.getStation(invalid.fmisid, {}, invalid.data_time));

  TemporaryCacheFile file;
  SpatiaLite db(file.path.string(), options);
  db.createTables({"weather_data_qc"});
  InsertStatus status(100);
  REQUIRE(db.fillDataCache("weather_data", {invalid, valid}, status) == 2);

  LocationDataItems observations;
  db.fetchWeatherDataQCData(
      "SELECT fmisid, data_time, measurand_id, data_value, measurand_no, sensor_no, "
      "data_quality, data_source, producer_id FROM weather_data ORDER BY data_time",
      stationinfo,
      {},
      TS::RequestLimits(),
      observations);

  REQUIRE(observations.size() == 2);
  REQUIRE(observations[0].data.data_time == invalid.data_time);
  REQUIRE(observations[1].data.data_time == valid.data_time);
  REQUIRE(observations[1].latitude == Approx(60.20307));
}
