#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DataItem.h"
#include "EngineParameters.h"
#include "FlashDataItem.h"
#include "InsertStatus.h"
#include "Keywords.h"
#include "LocationDataItem.h"
#include "MagnetometerDataItem.h"
#include "MovingLocationItem.h"
#include "ObservationMemoryCache.h"
#include "Settings.h"
#include "MobileExternalDataItem.h"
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

FlashDataItem stroke(unsigned int id, const std::string& stroke_time, const std::string& modified)
{
  FlashDataItem item;
  item.flash_id = id;
  item.stroke_time = Fmi::DateTime::from_string(stroke_time);
  item.created = Fmi::DateTime::from_string(modified);
  item.modified_last = Fmi::DateTime::from_string(modified);
  item.longitude = 25;
  item.latitude = 60;
  return item;
}

// One temperature observation of an external producer
MobileExternalDataItem external_observation(int prod_id,
                                            int mid,
                                            const std::string& data_time,
                                            double value)
{
  MobileExternalDataItem item;
  item.prod_id = prod_id;
  item.station_id = 7;
  item.mid = mid;
  item.data_time = Fmi::DateTime::from_string(data_time);
  item.created = item.data_time;
  item.data_value = value;
  item.longitude = 25;
  item.latitude = 60;
  return item;
}

// A request for all cached temperatures
Settings external_request(const std::string& producer)
{
  Settings settings;
  settings.stationtype = producer;
  settings.timezone = "UTC";
  settings.starttime = Fmi::DateTime::NOT_A_DATE_TIME;
  settings.endtime = Fmi::DateTime::NOT_A_DATE_TIME;
  settings.parameters.emplace_back("ta", Spine::Parameter::Type::Data);
  return settings;
}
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

TEST_CASE("Each stroke of a block is cached with its own modification time")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({"flash_data"});

    // The stroke modified last is not the last one of the block
    FlashDataItems strokes;
    strokes.push_back(stroke(1, "2026-09-01 09:00:00", "2026-09-01 11:00:00"));
    strokes.push_back(stroke(2, "2026-09-01 09:30:00", "2026-09-01 10:00:00"));

    InsertStatus status(100);
    REQUIRE(db.fillFlashDataCache(strokes, status) == 2);

    REQUIRE(db.getLatestFlashModifiedTime() == Fmi::DateTime::from_string("2026-09-01 11:00:00"));
  }
}

TEST_CASE("FMI IoT and TAPSI QC observations can be read from the cache")
{
  EngineParametersPtr params = make_parameters();
  params->externalAndMobileProducerConfig.emplace(
      FMI_IOT_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));
  params->externalAndMobileProducerConfig.emplace(
      TAPSI_QC_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(15), Measurands{{"ta", 113149}}, "ext_obsdata"));
  SpatiaLiteCacheParameters options(params);
  Fmi::TimeZones timezones;

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({FMI_IOT_DATA_TABLE, TAPSI_QC_DATA_TABLE});

    SECTION("FMI IoT")
    {
      MobileExternalDataItems observations;
      observations.push_back(external_observation(4, 8165, "2026-09-01 09:00:00", 12.5));
      observations.push_back(external_observation(4, 8165, "2026-09-01 10:00:00", 13.5));
      InsertStatus status(100);
      REQUIRE(db.fillFmiIoTCache(observations, status) == 2);

      TS::TimeSeriesVectorPtr result;
      REQUIRE_NOTHROW(result = db.getFmiIoTData(external_request(FMI_IOT_PRODUCER), timezones));
      REQUIRE(result->size() == 1);
      REQUIRE(!result->at(0).empty());
      REQUIRE(result->at(0).back().value == TS::Value(13.5));
    }
    SECTION("TAPSI QC")
    {
      MobileExternalDataItems observations;
      observations.push_back(external_observation(15, 113149, "2026-09-01 09:00:00", 12.5));
      observations.push_back(external_observation(15, 113149, "2026-09-01 10:00:00", 13.5));
      InsertStatus status(100);
      REQUIRE(db.fillTapsiQcCache(observations, status) == 2);

      TS::TimeSeriesVectorPtr result;
      REQUIRE_NOTHROW(result = db.getTapsiQcData(external_request(TAPSI_QC_PRODUCER), timezones));
      REQUIRE(result->size() == 1);
      REQUIRE(!result->at(0).empty());
      REQUIRE(result->at(0).back().value == TS::Value(13.5));
    }
  }
}

TEST_CASE("The first cached row of an external producer is not lost")
{
  EngineParametersPtr params = make_parameters();
  params->externalAndMobileProducerConfig.emplace(
      FMI_IOT_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));
  SpatiaLiteCacheParameters options(params);
  Fmi::TimeZones timezones;

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({FMI_IOT_DATA_TABLE});

    // Nothing cached: one empty time series for the parameter
    auto result = db.getFmiIoTData(external_request(FMI_IOT_PRODUCER), timezones);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).empty());

    MobileExternalDataItems observations;
    observations.push_back(external_observation(4, 8165, "2026-09-01 09:00:00", 12.5));
    observations.push_back(external_observation(4, 8165, "2026-09-01 10:00:00", 13.5));
    InsertStatus status(100);
    REQUIRE(db.fillFmiIoTCache(observations, status) == 2);

    result = db.getFmiIoTData(external_request(FMI_IOT_PRODUCER), timezones);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 2);
    REQUIRE(result->at(0).at(0).value == TS::Value(12.5));
    REQUIRE(result->at(0).at(0).time.utc_time() ==
            Fmi::DateTime::from_string("2026-09-01 09:00:00"));
    REQUIRE(result->at(0).at(1).value == TS::Value(13.5));
  }
}

TEST_CASE("Cached rows of an external producer are selected by the requested period")
{
  EngineParametersPtr params = make_parameters();
  params->externalAndMobileProducerConfig.emplace(
      FMI_IOT_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));
  SpatiaLiteCacheParameters options(params);
  Fmi::TimeZones timezones;

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({FMI_IOT_DATA_TABLE});

    MobileExternalDataItems observations;
    observations.push_back(external_observation(4, 8165, "2026-09-01 09:00:00", 12.5));
    observations.push_back(external_observation(4, 8165, "2026-09-01 10:00:00", 13.5));
    observations.push_back(external_observation(4, 8165, "2026-09-01 11:00:00", 14.5));
    InsertStatus status(100);
    REQUIRE(db.fillFmiIoTCache(observations, status) == 3);

    SECTION("a period inside the cached data")
    {
      Settings settings = external_request(FMI_IOT_PRODUCER);
      settings.starttime = Fmi::DateTime::from_string("2026-09-01 09:30:00");
      settings.endtime = Fmi::DateTime::from_string("2026-09-01 10:30:00");
      auto result = db.getFmiIoTData(settings, timezones);
      REQUIRE(result->size() == 1);
      REQUIRE(result->at(0).size() == 1);
      REQUIRE(result->at(0).at(0).value == TS::Value(13.5));
    }
    SECTION("the ends of the period are included")
    {
      Settings settings = external_request(FMI_IOT_PRODUCER);
      settings.starttime = Fmi::DateTime::from_string("2026-09-01 10:00:00");
      settings.endtime = Fmi::DateTime::from_string("2026-09-01 11:00:00");
      auto result = db.getFmiIoTData(settings, timezones);
      REQUIRE(result->size() == 1);
      REQUIRE(result->at(0).size() == 2);
      REQUIRE(result->at(0).at(0).value == TS::Value(13.5));
      REQUIRE(result->at(0).at(1).value == TS::Value(14.5));
    }
    SECTION("a period after the cached data")
    {
      Settings settings = external_request(FMI_IOT_PRODUCER);
      settings.starttime = Fmi::DateTime::from_string("2026-09-02 00:00:00");
      settings.endtime = Fmi::DateTime::from_string("2026-09-02 12:00:00");
      auto result = db.getFmiIoTData(settings, timezones);
      REQUIRE(result->size() == 1);
      REQUIRE(result->at(0).empty());
    }
  }
}

TEST_CASE("Cached NetAtmo observations are selected by a WKT area")
{
  EngineParametersPtr params = make_parameters();
  params->externalAndMobileProducerConfig.emplace(
      NETATMO_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(3), Measurands{{"temperature", 37}}, "ext_obsdata"));
  SpatiaLiteCacheParameters options(params);
  Fmi::TimeZones timezones;

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({NETATMO_DATA_TABLE});

    MobileExternalDataItems observations;
    observations.push_back(external_observation(3, 37, "2026-09-01 09:00:00", 12.5));
    InsertStatus status(100);
    REQUIRE(db.fillNetAtmoCache(observations, status) == 1);

    // The observation is at 25,60
    Settings settings = external_request(NETATMO_PRODUCER);
    settings.parameters.clear();
    settings.parameters.emplace_back("temperature", Spine::Parameter::Type::Data);
    settings.wktArea = "POLYGON ((24 59,24 61,26 61,26 59,24 59))";
    TS::TimeSeriesVectorPtr result;
    REQUIRE_NOTHROW(result = db.getNetAtmoData(settings, timezones));
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 1);
    REQUIRE(result->at(0).at(0).value == TS::Value(12.5));

    settings.wktArea = "POLYGON ((20 59,20 61,22 61,22 59,20 59))";
    REQUIRE_NOTHROW(result = db.getNetAtmoData(settings, timezones));
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).empty());
  }
}

TEST_CASE("Strokes read back from the flash cache are the strokes stored")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({"flash_data"});

    // Two strokes of the same second, created before they were last modified
    FlashDataItems strokes;
    strokes.push_back(stroke(1, "2026-09-01 09:00:00", "2026-09-01 11:00:00"));
    strokes.push_back(stroke(2, "2026-09-01 09:00:00", "2026-09-01 11:00:00"));
    strokes[0].stroke_time_fraction = 300;
    strokes[1].stroke_time_fraction = 700;
    strokes[0].created = strokes[1].created = Fmi::DateTime::from_string("2026-09-01 09:01:00");

    InsertStatus status(100);
    REQUIRE(db.fillFlashDataCache(strokes, status) == 2);

    auto cached = db.readFlashCacheData(Fmi::DateTime::from_string("2026-09-01 00:00:00"));
    REQUIRE(cached.size() == 2);
    for (std::size_t i = 0; i < 2; i++)
    {
      REQUIRE(cached[i].flash_id == strokes[i].flash_id);
      REQUIRE(cached[i].stroke_time_fraction == strokes[i].stroke_time_fraction);
      REQUIRE(cached[i].created == strokes[i].created);
      // The memory cache recognizes a stroke read again from the database by its hash
      REQUIRE(cached[i].hash_value() == strokes[i].hash_value());
    }
  }
}

TEST_CASE("Moving stations are searched by area from the cached locations")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({"observation_data"});

    // One buoy inside the search area and one outside it
    MovingLocationItems locations(2);
    locations[0].station_id = 1001;
    locations[0].lon = 25;
    locations[0].lat = 60;
    locations[1].station_id = 1002;
    locations[1].lon = 5;
    locations[1].lat = 70;
    for (auto& location : locations)
    {
      location.sdate = Fmi::DateTime::from_string("2026-09-01 00:00:00");
      location.edate = Fmi::DateTime::from_string("2026-09-02 00:00:00");
    }

    InsertStatus status(100);
    REQUIRE(db.fillMovingLocationsCache(locations, status) == 2);

    Settings settings;
    settings.starttime = Fmi::DateTime::from_string("2026-09-01 06:00:00");
    settings.endtime = Fmi::DateTime::from_string("2026-09-01 12:00:00");

    Spine::Stations stations;
    db.getMovingStations(stations, settings, "POLYGON((24 59,26 59,26 61,24 61,24 59))");
    REQUIRE(stations.size() == 1);
    REQUIRE(stations[0].fmisid == 1001);

    // The latest location is open ended until the station moves on
    MovingLocationItems moved(1, locations[0]);
    moved[0].sdate = Fmi::DateTime::from_string("2026-09-02 00:00:01");
    moved[0].edate = Fmi::DateTime::from_string("9999-12-31 00:00:00");
    REQUIRE(db.fillMovingLocationsCache(moved, status) == 1);

    moved.push_back(moved[0]);
    moved[0].edate = Fmi::DateTime::from_string("2026-09-03 00:00:00");
    moved[1].sdate = Fmi::DateTime::from_string("2026-09-03 00:00:01");
    moved[1].lon = 15;
    REQUIRE(db.fillMovingLocationsCache(moved, status) == 2);

    // The station is no longer in its old location
    settings.starttime = Fmi::DateTime::from_string("2026-09-03 06:00:00");
    settings.endtime = Fmi::DateTime::from_string("2026-09-03 12:00:00");
    stations.clear();
    db.getMovingStations(stations, settings, "POLYGON((24 59,26 59,26 61,24 61,24 59))");
    REQUIRE(stations.empty());
    db.getMovingStations(stations, settings, "POLYGON((14 59,16 59,16 61,14 61,14 59))");
    REQUIRE(stations.size() == 1);

    // A location which arrives late ends the previous one, which is not read again
    MovingLocationItems late(1, moved[1]);
    late[0].sdate = Fmi::DateTime::from_string("2026-09-04 00:00:00");
    late[0].lon = 35;
    REQUIRE(db.fillMovingLocationsCache(late, status) == 1);

    settings.starttime = Fmi::DateTime::from_string("2026-09-04 06:00:00");
    settings.endtime = Fmi::DateTime::from_string("2026-09-04 12:00:00");
    stations.clear();
    db.getMovingStations(stations, settings, "POLYGON((14 59,16 59,16 61,14 61,14 59))");
    REQUIRE(stations.empty());
    db.getMovingStations(stations, settings, "POLYGON((34 59,36 59,36 61,34 61,34 59))");
    REQUIRE(stations.size() == 1);
  }
}

namespace
{
// The first column of the first row of a query made directly to the cache file
double query_number(const std::filesystem::path& path, const std::string& sql)
{
  sqlite3* db = nullptr;
  REQUIRE(sqlite3_open_v2(path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) == SQLITE_OK);
  sqlite3_stmt* stmt = nullptr;
  REQUIRE(sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr) == SQLITE_OK);
  REQUIRE(sqlite3_step(stmt) == SQLITE_ROW);
  double value = sqlite3_column_double(stmt, 0);
  sqlite3_finalize(stmt);
  sqlite3_close(db);
  return value;
}

MagnetometerDataItem magnetometer_observation(double x, const std::string& modified)
{
  MagnetometerDataItem item;
  item.fmisid = 101004;
  item.magnetometer = "NUR";
  item.level = 110;
  item.data_time = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  item.x = x;
  item.modified_last = Fmi::DateTime::from_string(modified);
  return item;
}
}  // namespace

TEST_CASE("A corrected magnetometer observation replaces the cached one")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({"magnetometer_data"});

    InsertStatus status(100);
    REQUIRE(db.fillMagnetometerDataCache({magnetometer_observation(1, "2026-09-01 09:01:00")},
                                         status) == 1);
    // The same observation with a new value, and once more after a restart has emptied the
    // memory of what has been inserted
    REQUIRE(db.fillMagnetometerDataCache({magnetometer_observation(2, "2026-09-01 10:00:00")},
                                         status) == 1);
    InsertStatus status_after_restart(100);
    REQUIRE(db.fillMagnetometerDataCache({magnetometer_observation(2, "2026-09-01 10:00:00")},
                                         status_after_restart) == 1);
  }
  REQUIRE(query_number(file.path, "SELECT count(*) FROM magnetometer_data") == 1);
  REQUIRE(query_number(file.path, "SELECT x FROM magnetometer_data") == 2);
}

TEST_CASE("An observation without a data source is the same in the memory cache")
{
  EngineParametersPtr params = make_parameters();
  SpatiaLiteCacheParameters options(params);

  // The data source is unknown (NULL in the database), as for most observations
  DataItem item;
  item.fmisid = 101004;
  item.measurand_id = 1;
  item.producer_id = 1;
  item.data_time = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  item.modified_last = Fmi::DateTime::from_string("2026-09-01 09:01:00");
  item.data_value = 12.5;
  item.data_quality = 1;
  REQUIRE(item.data_source == -1);

  for (const std::string table : {"observation_data", "weather_data"})
  {
    TemporaryCacheFile file;
    SpatiaLite db(file.path.string(), options);
    db.createTables({"observation_data", "weather_data_qc"});

    InsertStatus status(100);
    REQUIRE(db.fillDataCache(table, {item}, status) == 1);

    // The memory cache is initialized from the disk cache at startup
    auto cache = std::make_unique<ObservationMemoryCache>();
    auto starttime = Fmi::DateTime::from_string("2026-09-01 00:00:00");
    if (table == "observation_data")
      db.initObservationMemoryCache(starttime, cache);
    else
      db.initExtMemoryCache(starttime, cache);

    // The first update reads the observation again from the database: nothing is new
    REQUIRE(cache->fill({item}) == 0);
  }
}

// The mobile and external cache tables have no key, so an observation read again (after a
// restart, which empties the insert status, or as a correction) used to be stored twice
TEST_CASE("An external observation cached again replaces the earlier one")
{
  EngineParametersPtr params = make_parameters();
  params->externalAndMobileProducerConfig.emplace(
      FMI_IOT_PRODUCER,
      ExternalAndMobileProducerConfigItem(ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata"));
  SpatiaLiteCacheParameters options(params);
  Fmi::TimeZones timezones;

  TemporaryCacheFile file;
  {
    SpatiaLite db(file.path.string(), options);
    db.createTables({FMI_IOT_DATA_TABLE});

    MobileExternalDataItems observations;
    observations.push_back(external_observation(4, 8165, "2026-09-01 09:00:00", 12.5));
    {
      InsertStatus status(100);
      REQUIRE(db.fillFmiIoTCache(observations, status) == 1);
    }
    observations[0].data_value = 13.5;
    {
      InsertStatus status(100);
      REQUIRE(db.fillFmiIoTCache(observations, status) == 1);
    }

    auto result = db.getFmiIoTData(external_request(FMI_IOT_PRODUCER), timezones);
    REQUIRE(result->size() == 1);
    REQUIRE(result->at(0).size() == 1);
    REQUIRE(result->at(0).at(0).value == TS::Value(13.5));
  }
  REQUIRE(query_number(file.path, "SELECT COUNT(*) FROM ext_obsdata_fmi_iot") == 1);
}
