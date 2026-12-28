// FIN and EXT observations in the memory cache. The results must be the same as from SpatiaLite.

#define CATCH_CONFIG_MAIN
#include "ComparisonCache.h"
#include "DatabaseDriverInfo.h"
#include "EngineParameters.h"
#include "Keywords.h"
#include "MemoryCache.h"
#include "MovingLocationItem.h"
#include "ObservationCacheFactory.h"
#include "ObservationCacheProxy.h"
#include "PersistentStore.h"
#include "RoadAndForeignIds.h"
#include "Settings.h"
#include "StationInfo.h"
#include <catch2/catch.hpp>
#include <spine/ConfigBase.h>
#include <timeseries/TimeSeriesInclude.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

using namespace SmartMet;
using namespace SmartMet::Engine::Observation;

namespace
{
struct TempDir
{
  std::string path;
  TempDir()
  {
    char name[] = "/tmp/ObservationChunkCacheTestXXXXXX";
    path = mkdtemp(name);
  }
  ~TempDir()
  {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
};

// {name, fmi, road, foreign}
const std::vector<std::array<std::string, 4>> parameter_names{
    {"temperature", "1", "ILMA", "TA"},
    {"relativehumidity", "29", "KOSTE", "RH"},
    {"dewpoint", "32", "KASTEP", "TD"},
    {"windspeedms", "41", "KTUULI", "WS"},
    {"winddirection", "44", "TSUUNT", "WD"},
    {"totalcloudcover", "119", "", "CN"},
    {"wawa", "56", "", "WW"},
    {"pressure", "37", "IPAINE", "PSEA"}};
const std::vector<int> fin_measurands{1, 29, 32, 41, 44, 119, 56, 37, 777};
const std::vector<int> fin_stations{101004, 100971, 101982, 101932};

const std::string tables = "observation_data,weather_data_qc";

// The same tables in the memory cache and in SpatiaLite, which answers the requests
struct Caches
{
  EngineParametersPtr params;
  std::shared_ptr<ObservationCacheProxy> proxy;
  std::shared_ptr<ObservationCache> memory;
  std::shared_ptr<ObservationCache> sqlite;
  std::shared_ptr<ComparisonCache> comparison;

  explicit Caches(const std::string& dir, bool compare = true)
  {
    std::string names;
    std::string groups;
    for (const auto& p : parameter_names)
    {
      names += (names.empty() ? "\"" : ", \"") + p[0] + "\"";
      groups += p[0] + ": { icebuoy = \"" + p[1] + "\"; fmi = \"" + p[1] + "\"; road = \"" + p[2] +
                "\"; foreign = \"" + p[3] + "\"; };\n";
    }
    const std::string sqlite_file = dir + "/cache.sqlite";
    if (compare)
      std::ofstream(sqlite_file, std::ios::app).close();
    const std::string text = R"(
serializedStationsFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";
dbRegistryFolderPath = "/tmp";
quiet = true;
stationtypes = ["fmi", "road", "foreign", "icebuoy"];
stationtypelist:
(
  { stationtype = "fmi"; useCommonQueryMethod = true; databaseTableName = "observation_data_r1";
    stationGroups = ["AWS", "SYNOP", "CLIM", "AVI"]; producerIds = [1, 2]; },
  { stationtype = "road"; databaseTableName = "weather_data_qc";
    stationGroups = ["EXTRWS", "EXTRWYWS"]; },
  { stationtype = "foreign"; databaseTableName = "weather_data_qc"; stationGroups = ["EXTSYNOP"]; },
  { stationtype = "icebuoy"; useCommonQueryMethod = true; databaseTableName = "observation_data_r1"; }
);
database_driver_info:
(
  {
    name = "spatialite_test_fmi_observations";
    tables = ["observation_data", "weather_data_qc"];
    caches = [)" + (compare ? "\"spatialite_test_cache:" + tables + "\", " : std::string()) +
                             "\"memory_test_cache:" + tables + R"("];
    active = true;
  }
);
database_info:
{
  connect_info:
  {
    spatialite_test_cache: { spatialiteFile = ")" +
                             sqlite_file + R"("; };
    memory_test_cache: { snapshotDirectory = ")" +
                             dir + R"(/snapshot"; };
  };
  common_info:
  {
    spatialite_test_fmi_observations: { };
    spatialite_test_cache: { synchronous = "NORMAL"; journal_mode = "WAL"; auto_vacuum = "NONE";
      temp_store = "MEMORY"; timeout = 30000; threads = 0; cache_size = 0L; shared_cache = false;
      read_uncommitted = true; wal_autocheckpoint = 1000; mmap_size = 0L; poolSize = 5;
      maxInsertSize = 5000; dataInsertCacheSize = 100000; weatherDataQCInsertCacheSize = 100000;
      flashInsertCacheSize = 100000; };
    memory_test_cache: { snapshotInterval = 0; )" +
                             (compare ? "compareWith = \"spatialite_test_cache\";" : "") + R"( };
  };
};
parameters = [)" + names + "];\n" +
                             groups;
    auto lc = std::make_shared<libconfig::Config>();
    lc->readString(text);
    Spine::ConfigBase cfg(lc, "ObservationChunkCacheTest");
    params = std::make_shared<EngineParameters>(cfg);
    static const auto info =
        std::make_shared<StationInfo>("/usr/share/smartmet/test/data/sqlite/stations.txt");
    params->stationInfo.store(info);

    proxy = ObservationCacheFactory::create(params, cfg);
    memory = proxy->getCacheByName("memory_test_cache");
    sqlite = proxy->getCacheByName("spatialite_test_cache");
    comparison =
        std::dynamic_pointer_cast<ComparisonCache>(proxy->getCacheByTableName("observation_data"));
    for (const auto& cache : {memory, sqlite})
      if (cache)
        cache->initializeConnectionPool();
  }
  ~Caches() { proxy->shutdown(); }
};

Fmi::DateTime now()
{
  static const auto t = Fmi::SecondClock::universal_time();
  return t;
}
const auto week = Fmi::Hours(170);
const auto hour = Fmi::Hours(1);

std::vector<int> find_stations(const Caches& caches, const std::string& group, std::size_t n)
{
  std::vector<int> ret;
  for (const auto& s : caches.params->stationInfo.load()->stations)
    if (ret.size() < n && s.type == group && s.station_start < now() - week &&
        s.station_end > now())
      ret.push_back(s.fmisid);
  return ret;
}

int pick(std::mt19937& rng, const std::vector<int>& values)
{
  return values[rng() % values.size()];
}

DataItem make_item(std::mt19937& rng, int fmisid, int measurand)
{
  DataItem item;
  item.fmisid = fmisid;
  item.measurand_id = measurand;
  item.data_time = now() - Fmi::Minutes(10 * static_cast<int>(rng() % (6 * 100)));
  // The tests correct these later, but not in the future
  item.modified_last = std::min(item.data_time + Fmi::Minutes(5), now() - Fmi::Seconds(2));
  if (rng() % 20 != 0)
    item.data_value = static_cast<int>(rng() % 1000) / 10.0;
  item.sensor_no = 1 + (rng() % 5 == 0 ? rng() % 3 : 0);
  item.measurand_no = (item.sensor_no == 1 ? 1 : 2);
  item.data_quality = (rng() % 10 == 0 ? 9 : rng() % 6);
  item.data_source = static_cast<int>(rng() % 4) - 1;
  return item;
}

// The key of the database tables is unique
DataItems unique_items(const DataItems& items)
{
  std::set<std::tuple<int, Fmi::DateTime, int, int, int, int>> keys;
  DataItems ret;
  for (const auto& i : items)
    if (keys.emplace(
                i.fmisid, i.data_time, i.measurand_id, i.producer_id, i.measurand_no, i.sensor_no)
            .second)
      ret.push_back(i);
  return ret;
}

DataItems make_fin(int n, int seed)
{
  std::mt19937 rng(seed);
  DataItems items;
  for (int i = 0; i < n; i++)
  {
    items.push_back(make_item(rng, pick(rng, fin_stations), pick(rng, fin_measurands)));
    items.back().producer_id = 1 + rng() % 3;  // 3 is not a producer of the station type
  }
  return unique_items(items);
}

DataItems make_ext(const Caches& caches, int n, int seed)
{
  std::mt19937 rng(seed);
  const auto road = find_stations(caches, "EXTRWS", 5);
  const auto foreign = find_stations(caches, "EXTSYNOP", 5);
  const auto& ids = caches.params->parameterMap->getRoadAndForeignIds();
  DataItems items;
  for (int i = 0; i < n; i++)
  {
    const bool is_road = rng() % 2;
    std::string name;
    while (name.empty())
      name = parameter_names[rng() % parameter_names.size()][is_road ? 2 : 3];
    items.push_back(make_item(rng, pick(rng, is_road ? road : foreign), ids.stringToInteger(name)));
    items.back().producer_id = (is_road ? RoadProducer : ForeignProducer);
  }
  return unique_items(items);
}

Spine::Parameter parameter(const std::string& name, int sensor = 0, bool quality = false)
{
  Spine::Parameter p(name, Spine::Parameter::Type::Data);
  if (sensor > 0)
    p.setSensorNumber(sensor);
  if (quality)
    p.setSensorParameter("qc");
  return p;
}

Settings make_settings(const std::string& producer,
                       const std::vector<int>& stations,
                       const Fmi::DateTime& t1,
                       const Fmi::DateTime& t2)
{
  Settings settings;
  settings.stationtype = producer;
  settings.useCommonQueryMethod = (producer == "fmi" || producer == "icebuoy");
  settings.timezone = "Europe/Helsinki";
  settings.starttime = t1;
  settings.endtime = t2;
  settings.starttimeGiven = true;
  settings.timestep = 0;
  settings.dataFilter.setDataFilter("data_quality", "le 5");
  if (producer == "fmi")
    settings.producer_ids = {1, 2};
  if (producer == "fmi")
    settings.stationgroups = {"AWS", "SYNOP", "CLIM", "AVI"};
  else if (producer == "road")
    settings.stationgroups = {"EXTRWS", "EXTRWYWS"};
  else if (producer == "foreign")
    settings.stationgroups = {"EXTSYNOP"};
  for (const auto fmisid : stations)
    settings.taggedFMISIDs.emplace_back(std::to_string(fmisid), fmisid);
  return settings;
}

// Something of everything a request can contain
Settings random_settings(std::mt19937& rng, const Caches& caches)
{
  const std::string producer = std::vector<std::string>{"fmi", "road", "foreign"}[rng() % 3];
  auto stations =
      (producer == "fmi" ? fin_stations
                         : find_stations(caches, producer == "road" ? "EXTRWS" : "EXTSYNOP", 5));
  std::shuffle(stations.begin(), stations.end(), rng);
  stations.resize(1 + rng() % stations.size());

  const auto t1 = now() - Fmi::Minutes(10 * static_cast<int>(rng() % 600));
  const auto t2 = t1 + Fmi::Minutes(10 * static_cast<int>(rng() % 4 == 0 ? 0 : rng() % 300));
  auto settings = make_settings(producer, stations, t1, t2);

  settings.timestep = std::vector<int>{0, 1, 10, 60}[rng() % 4];
  if (rng() % 4 == 0)
    settings.timezone = "localtime";
  if (rng() % 4 == 0)
    settings.dataFilter.setDataFilter("data_quality", "eq 9");  // replaces or extends
  if (producer == "fmi" && rng() % 4 == 0)
    settings.producer_ids.clear();
  if (rng() % 5 == 0)
    settings.stationgroups.clear();

  const auto n = 1 + rng() % 5;
  for (std::size_t i = 0; i < n; i++)
  {
    const auto& p = parameter_names[rng() % parameter_names.size()];
    if (p[producer == "fmi" ? 1 : (producer == "road" ? 2 : 3)].empty())
      continue;
    switch (rng() % 6)
    {
      case 0:
        settings.parameters.push_back(parameter(p[0], 1 + rng() % 3));
        break;
      case 1:
        settings.parameters.push_back(parameter("qc_" + p[0]));
        break;
      case 2:
        settings.parameters.push_back(parameter(p[0], 2, true));
        break;
      default:
        settings.parameters.push_back(parameter(p[0]));
    }
  }
  const std::vector<std::string> special{
      "fmisid", "stationname", "stationlatitude", "stationlongitude", "windcompass8", "feelslike"};
  for (const auto& name : special)
    if (rng() % 5 == 0)
      settings.parameters.emplace_back(name, Spine::Parameter::Type::DataIndependent);
  if (producer != "road" && rng() % 5 == 0)
    settings.parameters.emplace_back("smartsymbol", Spine::Parameter::Type::DataDerived);
  if (settings.parameters.empty())
    settings.parameters.push_back(parameter("temperature"));
  return settings;
}

using Query = std::function<TS::TimeSeriesVectorPtr(ObservationCache&, Settings)>;

const Query plain_query = [](ObservationCache& cache, Settings settings)
{ return cache.valuesFromCache(settings); };

const Query timestep_query = [](ObservationCache& cache, Settings settings)
{
  TS::TimeSeriesGeneratorOptions options;
  options.startTime = settings.starttime;
  options.endTime = settings.endtime;
  options.timeStep = (settings.timestep > 0 ? settings.timestep : 60);
  options.startTimeUTC = false;
  options.endTimeUTC = false;
  return cache.valuesFromCache(settings, options);
};

// An exception is also a result
std::pair<TS::TimeSeriesVectorPtr, bool> run(const Query& query,
                                             ObservationCache& cache,
                                             const Settings& settings)
{
  try
  {
    return {query(cache, settings), false};
  }
  catch (...)
  {
    return {nullptr, true};
  }
}

// Returns the total number of values
std::size_t compare(const Caches& caches, int queries, int seed)
{
  std::mt19937 rng(seed);
  std::size_t total = 0;
  std::size_t failed = 0;
  for (int i = 0; i < queries; i++)
  {
    const auto settings = random_settings(rng, caches);
    std::string text = settings.stationtype + " step " + std::to_string(settings.timestep);
    for (const auto& p : settings.parameters)
      text +=
          " " + p.name() + (p.getSensorNumber() ? "#" + std::to_string(*p.getSensorNumber()) : "");
    INFO("query " << i << ": " << text);

    REQUIRE(caches.memory->dataAvailableInCache(settings) ==
            caches.sqlite->dataAvailableInCache(settings));
    const auto& query = (i % 2 == 0 ? plain_query : timestep_query);
    const auto expected = run(query, *caches.sqlite, settings);
    const auto result = run(query, *caches.memory, settings);
    REQUIRE(result.second == expected.second);
    failed += (result.second ? 1 : 0);
    REQUIRE(result_difference(expected.first, result.first) == "");
    if (result.first)
      for (const auto& column : *result.first)
        for (const auto& value : column)
          if (!std::holds_alternative<TS::None>(value.value))
            ++total;
  }
  CHECK(failed < static_cast<std::size_t>(queries) / 10);
  return total;
}
}  // namespace

TEST_CASE("The results are the same as from SpatiaLite")
{
  TempDir dir;
  const Caches caches(dir.path);
  REQUIRE(find_stations(caches, "EXTRWS", 5).size() == 5);
  REQUIRE(find_stations(caches, "EXTSYNOP", 5).size() == 5);

  const auto fill = [&](const DataItems& fin, const DataItems& ext)
  {
    for (const auto& cache : {caches.memory, caches.sqlite})
    {
      cache->fillDataCache(fin);
      cache->fillWeatherDataQCCache(ext);
      cache->cleanDataCache(week, hour);
      cache->cleanWeatherDataQCCache(week, hour);
    }
  };
  auto fin = make_fin(20000, 1);
  auto ext = make_ext(caches, 20000, 2);

  // Data exactly at the start of the window so that both caches have the same start time
  fin.push_back(fin.front());
  fin.back().data_time = now() - Fmi::Hours(169);
  ext.push_back(ext.front());
  ext.back().data_time = now() - Fmi::Hours(169);
  fill(fin, ext);
  REQUIRE(compare(caches, 600, 3) > 10000);

  // Corrections, removals and new data
  for (auto* items : {&fin, &ext})
    for (std::size_t i = 0; i < items->size(); i += 7)
    {
      auto& item = (*items)[i];
      item.modified_last = now() - Fmi::Seconds(1);  // later than any original
      if (i % 2 == 0)
        item.data_value = 9999;
      else
        item.data_value = 555;
    }
  fill(fin, ext);

  // Of several versions the memory cache keeps the last modified, and SpatiaLite the last written
  auto new_fin = make_fin(2000, 4);
  auto new_ext = make_ext(caches, 2000, 5);
  for (auto* items : {&new_fin, &new_ext})
    for (auto& item : *items)
      item.modified_last = now();
  fill(new_fin, new_ext);
  REQUIRE(compare(caches, 600, 6) > 10000);

  REQUIRE(caches.memory->getLatestObservationTime() == caches.sqlite->getLatestObservationTime());
  REQUIRE(caches.memory->getLatestWeatherDataQCTime() ==
          caches.sqlite->getLatestWeatherDataQCTime());
  for (const std::string producers : {"", "1", "2,3", "99"})
    REQUIRE(
        caches.memory->getLatestDataUpdateTime("observation_data", now() - week, producers, "") ==
        caches.sqlite->getLatestDataUpdateTime("observation_data", now() - week, producers, ""));
  REQUIRE(caches.memory->getLatestDataUpdateTime("weather_data_qc", now() - week, "", "") == now());
}

// The latest location has no end time until the station moves
TEST_CASE("Moving stations in SpatiaLite")
{
  TempDir dir;
  const Caches caches(dir.path);
  const auto& cache = *caches.sqlite;
  const auto before = [](int hours) { return now() - Fmi::Hours(hours); };
  const auto no_end = Fmi::DateTime::from_string("9999-12-31 00:00:00");

  DataItems items(4);
  for (std::size_t i = 0; i < items.size(); i++)
  {
    items[i].fmisid = 101004;
    items[i].measurand_id = items[i].producer_id = items[i].sensor_no = items[i].measurand_no = 1;
    items[i].data_quality = 1;
    items[i].data_value = 1;
    items[i].data_time = items[i].modified_last = before(std::vector<int>{30, 20, 10, 5}[i]);
  }
  cache.fillDataCache(items);

  const auto location = [](const Fmi::DateTime& t1, const Fmi::DateTime& t2, double lon)
  {
    MovingLocationItem item;
    item.station_id = 101004;
    item.sdate = t1;
    item.edate = t2;
    item.lon = lon;
    item.lat = 60;
    return item;
  };
  const auto longitudes = [&]()
  {
    auto settings = make_settings("icebuoy", {101004}, before(40), now());
    settings.parameters = {parameter("temperature")};
    settings.parameters.emplace_back("longitude", Spine::Parameter::Type::DataIndependent);
    std::vector<double> ret;
    const auto result = plain_query(*caches.sqlite, settings);
    for (const auto& value : result->at(1))
      ret.push_back(std::get<double>(value.value));
    return ret;
  };

  cache.fillMovingLocationsCache({location(before(35), no_end, 20)});
  REQUIRE(longitudes() == std::vector<double>{20, 20, 20, 20});

  // Moves west, and the end time of the first location is read
  const auto second = Fmi::Seconds(1);
  cache.fillMovingLocationsCache(
      {location(before(35), before(15) - second, 20), location(before(15), no_end, 10)});
  REQUIRE(longitudes() == std::vector<double>{20, 20, 10, 10});

  // Moves again, but the end time of the previous location is not read
  cache.fillMovingLocationsCache({location(before(7), no_end, 5)});
  REQUIRE(longitudes() == std::vector<double>{20, 20, 10, 5});

  // A late location between the earlier ones
  cache.fillMovingLocationsCache({location(before(25), before(15) - second, 15)});
  REQUIRE(longitudes() == std::vector<double>{20, 15, 10, 5});
}

TEST_CASE("Observations outside the validity of the station have no location")
{
  TempDir dir;
  const Caches caches(dir.path);
  DataItem item;
  item.fmisid = 101004;  // established in 2005
  item.measurand_id = 1;
  item.producer_id = 1;
  item.data_value = 1.5;
  item.data_time = Fmi::DateTime::from_string("2004-01-01 00:00:00");
  item.modified_last = item.data_time;
  auto valid = item;
  valid.data_time = Fmi::DateTime::from_string("2006-01-01 00:00:00");
  auto settings = make_settings("fmi",
                                {101004},
                                Fmi::DateTime::from_string("2003-01-01 00:00:00"),
                                Fmi::DateTime::from_string("2007-01-01 00:00:00"));
  settings.parameters = {parameter("temperature")};
  settings.parameters.emplace_back("latitude", Spine::Parameter::Type::DataIndependent);
  for (const auto& cache : {caches.memory, caches.sqlite})
    cache->fillDataCache({item, valid});
  const auto result = plain_query(*caches.memory, settings);
  REQUIRE(result->front().size() == 2);
  REQUIRE(result_difference(plain_query(*caches.sqlite, settings), result) == "");
}

TEST_CASE("Request limits apply as in SpatiaLite")
{
  TempDir dir;
  const Caches caches(dir.path);
  const auto fin = make_fin(3000, 1);
  const auto ext = make_ext(caches, 3000, 1);
  for (const auto& cache : {caches.memory, caches.sqlite})
  {
    cache->fillDataCache(fin);
    cache->fillWeatherDataQCCache(ext);
    cache->cleanDataCache(week, hour);
    cache->cleanWeatherDataQCCache(week, hour);
  }
  std::size_t rejected = 0;
  std::size_t accepted = 0;
  for (const std::string producer : {"fmi", "road"})
  {
    const auto stations = (producer == "fmi" ? fin_stations : find_stations(caches, "EXTRWS", 5));
    auto settings = make_settings(producer, stations, now() - Fmi::Hours(90), now());
    settings.parameters = {parameter("temperature")};
    for (int member = 0; member < 3; member++)
      for (int limit = 1; limit < 400; limit += (limit < 10 ? 1 : 13))
      {
        settings.requestLimits = {};
        auto& limits = settings.requestLimits;
        (member == 0 ? limits.maxlocations : (member == 1 ? limits.maxtimes : limits.maxelements)) =
            limit;
        const auto expected = run(plain_query, *caches.sqlite, settings);
        INFO(producer << " " << member << " " << limit);
        REQUIRE(run(plain_query, *caches.memory, settings).second == expected.second);
        ++(expected.second ? rejected : accepted);
      }
  }
  REQUIRE(rejected > 50);
  REQUIRE(accepted > 50);
}

TEST_CASE("Availability")
{
  TempDir dir;
  const Caches caches(dir.path);
  auto& cache = *caches.memory;
  auto settings = make_settings("fmi", fin_stations, now() - hour, now());
  settings.parameters = {parameter("temperature")};
  REQUIRE(!cache.dataAvailableInCache(settings));
  REQUIRE(cache.getLatestObservationModifiedTime().is_not_a_date_time());

  // Not before the first cleaning, which tells what the cache should contain
  cache.fillDataCache(make_fin(1000, 1));
  REQUIRE(!cache.dataAvailableInCache(settings));
  cache.cleanDataCache(week, hour);
  REQUIRE(cache.dataAvailableInCache(settings));
  settings.starttime = now() - week - hour;
  REQUIRE(!cache.dataAvailableInCache(settings));
  settings.starttime = now() - hour;

  // The tables are independent
  settings.stationtype = "road";
  REQUIRE(!cache.dataAvailableInCache(settings));

  // Moving stations are left for the database
  settings.stationtype = "icebuoy";
  REQUIRE(!cache.dataAvailableInCache(settings));
  REQUIRE_THROWS(cache.valuesFromCache(settings));
  settings.stationtype = "netatmo";
  settings.useCommonQueryMethod = false;
  REQUIRE(!cache.dataAvailableInCache(settings));
}

TEST_CASE("Restart and damaged files")
{
  TempDir dir;
  const auto fin = make_fin(20000, 1);
  TS::TimeSeriesVectorPtr expected;
  auto settings = make_settings("fmi", fin_stations, now() - Fmi::Hours(100), now());
  settings.parameters = {parameter("temperature"), parameter("pressure")};
  Fmi::DateTime modified;
  Fmi::DateTime producer_modified;
  {
    const Caches caches(dir.path, false);
    REQUIRE(!caches.comparison);
    caches.memory->fillDataCache(fin);
    caches.memory->cleanDataCache(week, hour);
    caches.memory->fillWeatherDataQCCache(make_ext(caches, 100, 1));
    caches.memory->cleanWeatherDataQCCache(week, hour);
    expected = plain_query(*caches.memory, settings);
    REQUIRE(!expected->front().empty());
    modified = caches.memory->getLatestObservationModifiedTime();
    producer_modified =
        caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "3", "");
  }
  {
    const Caches caches(dir.path, false);
    REQUIRE(caches.memory->getLatestObservationModifiedTime() == modified);
    REQUIRE(caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "3", "") ==
            producer_modified);
    REQUIRE(caches.memory->dataAvailableInCache(settings));
    REQUIRE(result_difference(expected, plain_query(*caches.memory, settings)) == "");
    REQUIRE(!caches.memory->getLatestWeatherDataQCModifiedTime().is_not_a_date_time());
    REQUIRE(caches.memory->getCacheStats().at("weather_data_qc").size > 0);
  }

  // One damaged file: everything is read again, meanwhile only its interval is not available
  const auto bucket = to_store_time(now() - Fmi::Hours(50)) / (3 * 3600);
  const auto file = dir.path + "/snapshot/observation_data/" + std::to_string(bucket) + ".chunk";
  REQUIRE(std::filesystem::exists(file));
  std::filesystem::resize_file(file, 1000);
  {
    const Caches caches(dir.path, false);
    REQUIRE(caches.memory->getLatestObservationModifiedTime().is_not_a_date_time());
    REQUIRE(caches.memory->getLatestObservationTime().is_not_a_date_time());
    REQUIRE(!caches.memory->getLatestWeatherDataQCModifiedTime().is_not_a_date_time());
    REQUIRE(!caches.memory->dataAvailableInCache(settings));
    auto latest = settings;
    latest.starttime = now() - Fmi::Hours(24);
    REQUIRE(caches.memory->dataAvailableInCache(latest));

    caches.memory->fillDataCache(fin);
    REQUIRE(caches.memory->dataAvailableInCache(settings));
    REQUIRE(caches.memory->getLatestObservationModifiedTime() == modified);
    REQUIRE(result_difference(expected, plain_query(*caches.memory, settings)) == "");
  }
}

TEST_CASE("Bad values do not stop the updates")
{
  TempDir dir;
  const Caches caches(dir.path, false);
  auto items = make_fin(10, 1);
  items[3].data_quality = 100000;
  items[9].sensor_no = -40000;
  REQUIRE(caches.memory->fillDataCache(items) == 8);
}

TEST_CASE("The cache recovers from a clock which has been ahead")
{
  TempDir dir;
  const auto fin = make_fin(1000, 1);
  auto settings = make_settings("fmi", fin_stations, now() - Fmi::Hours(100), now());
  settings.parameters = {parameter("temperature")};
  const auto ahead = Fmi::Hours(-1000);  // cleaning with the clock ahead
  const auto require_recovery = [&](ObservationCache& cache)
  {
    REQUIRE(cache.getLatestObservationModifiedTime().is_not_a_date_time());  // read everything
    REQUIRE(!cache.dataAvailableInCache(settings));
    cache.fillDataCache(fin);
    cache.cleanDataCache(week, hour);
    REQUIRE(cache.dataAvailableInCache(settings));
    REQUIRE(!plain_query(cache, settings)->front().empty());
  };
  {
    const Caches caches(dir.path, false);
    auto& cache = *caches.memory;
    cache.fillDataCache(fin);
    cache.cleanDataCache(week, hour);
    REQUIRE(cache.dataAvailableInCache(settings));

    // Without a restart
    cache.cleanDataCache(ahead, ahead);
    REQUIRE(!cache.dataAvailableInCache(settings));
    cache.cleanDataCache(week, hour);
    require_recovery(cache);

    // The wrong start time is saved in the snapshot
    cache.cleanDataCache(ahead, ahead);
  }
  {
    const Caches caches(dir.path, false);
    require_recovery(*caches.memory);
  }
  const Caches caches(dir.path, false);
  REQUIRE(caches.memory->dataAvailableInCache(settings));
  REQUIRE(!plain_query(*caches.memory, settings)->front().empty());
}

TEST_CASE("Modification times in the future do not hide later changes")
{
  TempDir dir;
  auto items = make_fin(100, 1);
  for (auto& item : items)
    item.producer_id = 1;
  items[5].modified_last = now() + Fmi::Hours(1000);
  const auto clock = []() { return Fmi::SecondClock::universal_time(); };
  Fmi::DateTime saved;
  {
    const Caches caches(dir.path, false);
    caches.memory->fillDataCache(items);
    caches.memory->cleanDataCache(week, hour);
    saved = caches.memory->getLatestObservationModifiedTime();
    REQUIRE(saved >= now());
    REQUIRE(saved <= clock());
    const auto updated =
        caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "1", "");
    REQUIRE(updated >= now());
    REQUIRE(updated <= clock());
  }
  const Caches caches(dir.path, false);
  REQUIRE(caches.memory->getLatestObservationModifiedTime() == saved);
  REQUIRE(caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "1", "") <=
          clock());
}

TEST_CASE("A mark in the future is limited when the snapshot is restored")
{
  TempDir dir;
  const auto time = store_time_now();
  PackedObservation row{};
  row.data_time = time - 1000;
  row.modified_last = time - 900;
  {
    ObservationStore store(3 * 3600);
    ChunkSnapshot<ObservationTraits> snapshot(dir.path);
    store.clean(time - 100000);
    store.fill({{1, row}}, time + 100000);
    snapshot.save(store);
  }
  PersistentStore<ObservationTraits> store(3 * 3600, "test");
  store.openSnapshot(dir.path, true);
  REQUIRE(store.size() == 1);
  REQUIRE(*store.state()->mark >= time);
  REQUIRE(*store.state()->mark <= store_time_now());
}

TEST_CASE("Removing a value is an update of the producer")
{
  TempDir dir;
  const Caches caches(dir.path, false);
  std::mt19937 rng(1);
  auto item = make_item(rng, 101004, 1);
  item.producer_id = 1;
  item.data_value = 5;
  item.data_time = now() - Fmi::Hours(5);
  item.modified_last = now() - Fmi::Hours(4);
  const auto updated = [&]()
  { return caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "1", ""); };
  caches.memory->fillDataCache({item});
  REQUIRE(updated() == item.modified_last);
  item.data_value = removed_value;
  item.modified_last = now() - Fmi::Hours(3);
  REQUIRE(caches.memory->fillDataCache({item}) == 1);
  REQUIRE(updated() == item.modified_last);
}

namespace
{
// Fails when requested, for the comparison mode
class FailingCache : public MemoryCache
{
 public:
  using MemoryCache::MemoryCache;
  std::size_t fillDataCache(const DataItems& items) const override
  {
    ++fills;
    if (fail)
      throw std::runtime_error("failing on purpose");
    return MemoryCache::fillDataCache(items);
  }
  void cleanDataCache(const Fmi::TimeDuration& keep,
                      const Fmi::TimeDuration& keep_memory) const override
  {
    if (fail)
      throw std::runtime_error("failing on purpose");
    MemoryCache::cleanDataCache(keep, keep_memory);
  }
  mutable int fills = 0;
  bool fail = false;
};
}  // namespace

TEST_CASE("A failing cache does not disturb the one it is compared with")
{
  TempDir dir;
  const Caches caches(dir.path);
  auto settings = make_settings("fmi", fin_stations, now() - Fmi::Hours(100), now());
  settings.parameters = {parameter("temperature")};
  const auto first = make_fin(100, 1);
  const auto second = make_fin(5000, 2);

  for (const bool fail_in_fill : {true, false})
  {
    const auto candidate = std::make_shared<FailingCache>("memory_test_cache", caches.params);
    const ComparisonCache comparison(caches.sqlite, candidate, caches.params);
    comparison.fillDataCache(first);
    comparison.cleanDataCache(week, hour);
    REQUIRE(candidate->fills == 1);
    REQUIRE(!comparison.statistics().candidate_failed);

    candidate->fail = true;
    if (fail_in_fill)
    {
      REQUIRE_NOTHROW(comparison.fillDataCache(second));
      REQUIRE(caches.sqlite->getLatestObservationModifiedTime() ==
              comparison.getLatestObservationModifiedTime());
    }
    else
      REQUIRE_NOTHROW(comparison.cleanDataCache(week, hour));
    REQUIRE(comparison.statistics().candidate_failed);

    // It is left out also after it works again, since it misses an update
    candidate->fail = false;
    const auto fills = candidate->fills;
    comparison.fillDataCache(second);
    REQUIRE(candidate->fills == fills);
    REQUIRE(comparison.getLatestObservationModifiedTime() ==
            caches.sqlite->getLatestObservationModifiedTime());
  }

  // The reference got everything, and answers without comparing
  const auto candidate = std::make_shared<FailingCache>("memory_test_cache", caches.params);
  ComparisonCache comparison(caches.sqlite, candidate, caches.params);
  candidate->fail = true;
  comparison.fillDataCache(second);
  const auto expected = plain_query(*caches.sqlite, settings);
  REQUIRE(!expected->front().empty());
  REQUIRE(result_difference(expected, plain_query(comparison, settings)) == "");
  const auto s = comparison.statistics();
  REQUIRE(s.compared + s.different + s.unavailable + s.skipped == 0);
}

TEST_CASE("Comparison mode")
{
  TempDir dir;
  const Caches caches(dir.path);
  REQUIRE(caches.comparison);
  REQUIRE(caches.proxy->getCacheByTableName("weather_data_qc") == caches.comparison);
  auto& cache = *caches.comparison;
  const auto fin = make_fin(5000, 1);

  caches.sqlite->fillDataCache(fin);
  REQUIRE(cache.getLatestObservationModifiedTime().is_not_a_date_time());
  REQUIRE(cache.getLatestObservationTime().is_not_a_date_time());
  cache.fillDataCache(fin);
  cache.fillWeatherDataQCCache(make_ext(caches, 5000, 2));
  cache.cleanDataCache(week, hour);
  cache.cleanWeatherDataQCCache(week, hour);
  REQUIRE(cache.getLatestObservationModifiedTime() ==
          caches.sqlite->getLatestObservationModifiedTime());
  REQUIRE(cache.getLatestWeatherDataQCTime() == caches.sqlite->getLatestWeatherDataQCTime());

  std::mt19937 rng(3);
  for (int i = 0; i < 100; i++)
    run(i % 2 == 0 ? plain_query : timestep_query, cache, random_settings(rng, caches));
  REQUIRE(cache.statistics().compared > 80);
  REQUIRE(cache.statistics().different == 0);
  REQUIRE(cache.statistics().unavailable + cache.statistics().skipped == 0);

  // A row only in the memory cache
  auto settings = make_settings("fmi", {101004}, now() - week + hour, now());
  settings.parameters = {parameter("temperature")};
  const auto n = plain_query(cache, settings)->front().size();
  std::mt19937 rng2(4);
  auto extra = make_item(rng2, 101004, 1);
  extra.data_time = now() - Fmi::Seconds(1234);
  extra.data_value = 1;
  extra.producer_id = 1;
  extra.sensor_no = extra.measurand_no = 1;
  extra.data_quality = 1;
  caches.memory->fillDataCache({extra});
  REQUIRE(plain_query(cache, settings)->front().size() == n);
  REQUIRE(cache.statistics().different == 1);
}

TEST_CASE("Queries during updates")
{
  TempDir dir;
  const Caches caches(dir.path, false);
  const auto info = caches.params->stationInfo.load();
  caches.memory->fillDataCache(make_fin(5000, 1));
  caches.memory->cleanDataCache(week, hour);
  auto settings = make_settings("fmi", fin_stations, now() - Fmi::Hours(100), now());
  settings.parameters = {parameter("temperature")};

  std::atomic<bool> stop{false};
  std::atomic<int> failures{0};
  std::atomic<int> queries{0};
  std::vector<std::thread> readers;
  for (int i = 0; i < 3; i++)
    readers.emplace_back(
        [&]()
        {
          std::size_t latest = 0;
          while (!stop)
          {
            if (!caches.memory->dataAvailableInCache(settings))
              ++failures;
            const auto n = plain_query(*caches.memory, settings)->front().size();
            if (n < latest)  // only new rows are added
              ++failures;
            latest = n;
            caches.memory->getCacheStats();
            caches.memory->getLatestDataUpdateTime("observation_data", now() - week, "1", "");
            ++queries;
          }
        });
  for (int i = 0; i < 40 || queries < 20; i++)
  {
    auto items = make_fin(200, 100 + i);
    for (auto& item : items)
    {
      item.data_value = 5;
      item.data_quality = 1;
      item.producer_id = 1;
      item.sensor_no = item.measurand_no = 1;
      item.data_time += Fmi::Seconds(1 + i % 500);
    }
    caches.memory->fillDataCache(items);
    caches.memory->cleanDataCache(week, hour);
  }
  stop = true;
  for (auto& reader : readers)
    reader.join();
  REQUIRE(failures == 0);
}
