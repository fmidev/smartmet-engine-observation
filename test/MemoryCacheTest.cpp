#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "ComparisonCache.h"
#include "DatabaseDriverInfo.h"
#include "EngineParameters.h"
#include "FlashChunkCache.h"
#include "FlashMemoryCache.h"
#include "InsertStatus.h"
#include "Keywords.h"
#include "MemoryCache.h"
#include "ObservationCacheFactory.h"
#include "Settings.h"
#include "SpatiaLite.h"
#include "SpatiaLiteCacheParameters.h"
#include <macgyver/DateTime.h>
#include <macgyver/TimeZones.h>
#include <spine/ConfigBase.h>
#include <spine/Parameter.h>
#include <timeseries/TimeSeriesInclude.h>
#include <atomic>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <libconfig.h++>
#include <memory>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;
namespace fs = std::filesystem;

namespace
{
struct TempDir
{
  TempDir()
  {
    auto name = (fs::temp_directory_path() / "MemoryCacheTestXXXXXX").string();
    if (::mkdtemp(name.data()) == nullptr)
      throw std::runtime_error("mkdtemp failed");
    path = name;
  }
  ~TempDir() { fs::remove_all(path); }
  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;
  std::string path;
};

const std::vector<std::string> data_parameters{"flash_id",
                                               "multiplicity",
                                               "peak_current",
                                               "sensors",
                                               "freedom_degree",
                                               "ellipse_angle",
                                               "ellipse_major",
                                               "ellipse_minor",
                                               "chi_square",
                                               "rise_time",
                                               "ptz_time",
                                               "cloud_indicator",
                                               "angle_indicator",
                                               "signal_indicator",
                                               "timing_indicator",
                                               "stroke_status",
                                               "data_source",
                                               "stroke_time",
                                               "stroke_time_fraction",
                                               "created",
                                               "modified_last"};

// One driver with a memory cache for the given tables
EngineParametersPtr make_parameters(const std::string& directory,
                                    const std::string& tables = "flash_data",
                                    const std::string& common = "",
                                    const std::string& sqlite_file = "",
                                    const std::string& sqlite_tables = "flash_data")
{
  std::string names;
  std::string groups;
  for (const auto& name : data_parameters)
  {
    names += (names.empty() ? "\"" : ", \"") + name + "\"";
    groups += name + ": { flash = \"" + name + "\"; };\n";
  }
  std::string sqlite_cache;
  std::string sqlite_connect;
  std::string sqlite_common;
  if (!sqlite_file.empty())
  {
    sqlite_cache = "\"spatialite_test_cache:" + sqlite_tables + "\", ";
    sqlite_connect = "spatialite_test_cache: { spatialiteFile = \"" + sqlite_file + "\"; };";
    sqlite_common = R"(spatialite_test_cache: { synchronous = "NORMAL"; journal_mode = "WAL";
      auto_vacuum = "NONE"; temp_store = "MEMORY"; timeout = 30000; threads = 0; cache_size = 0L;
      shared_cache = false; read_uncommitted = true; wal_autocheckpoint = 1000; mmap_size = 0L;
      poolSize = 5; maxInsertSize = 5000; dataInsertCacheSize = 100000;
      weatherDataQCInsertCacheSize = 100000; flashInsertCacheSize = 100000; };)";
  }
  const std::string text = R"(
serializedStationsFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";
dbRegistryFolderPath = "/tmp";
quiet = true;
stationtypes = ["flash"];
stationtypelist: ( { stationtype = "flash"; } );
database_driver_info:
(
  {
    name = "spatialite_test_fmi_observations";
    tables = ["flash_data"];
    caches = [)" + sqlite_cache +
                           R"("memory_test_cache:)" + tables + R"("];
    active = true;
  }
);
database_info:
{
  connect_info: { )" + sqlite_connect +
                           R"( memory_test_cache: { snapshotDirectory = ")" + directory +
                           R"("; }; };
  common_info:
  {
    spatialite_test_fmi_observations: { };
    )" + sqlite_common + R"(
    memory_test_cache: { snapshotInterval = 0; )" +
                           common + R"( };
  };
};
parameters = [)" + names + "];\n" +
                           groups;
  auto lc = std::make_shared<libconfig::Config>();
  lc->readString(text);
  Spine::ConfigBase cfg(lc, "MemoryCacheTest");
  return std::make_shared<EngineParameters>(cfg);
}

Fmi::DateTime now()
{
  static const auto t = Fmi::SecondClock::universal_time();
  return t;
}

// Strokes of the latest ten days, some of them in the same flash
FlashDataItems make_strokes(int n, int seed, const Fmi::DateTime& modified)
{
  std::mt19937 rng(seed);
  FlashDataItems strokes;
  for (int i = 0; i < n; i++)
  {
    FlashDataItem f;
    if (i > 0 && rng() % 4 == 0)
      f = strokes.back();
    else
    {
      f.stroke_time = now() - Fmi::Seconds(static_cast<int>(rng() % (10 * 86400)));
      f.flash_id = 1000 * seed + i;
      f.multiplicity = 1 + rng() % 4;
    }
    if (!strokes.empty() && f.flash_id == strokes.back().flash_id)
      f.multiplicity = 0;
    f.stroke_time_fraction = i;
    f.created = modified;
    f.modified_last = modified;
    // The doubles nearest to four decimals, as in the database. SQLite stores them as text.
    f.longitude = (190000 + rng() % 130000) / 10000.0;
    f.latitude = (590000 + rng() % 110000) / 10000.0;
    f.peak_current = static_cast<int>(rng() % 200) - 100;
    f.sensors = rng() % 10;
    f.freedom_degree = rng() % 10;
    f.ellipse_angle = rng() % 180;
    f.ellipse_major = (rng() % 100) / 10.0;
    f.ellipse_minor = (rng() % 100) / 10.0;
    f.chi_square = (rng() % 100) / 100.0;
    f.rise_time = (rng() % 100) / 10.0;
    f.ptz_time = (rng() % 100) / 10.0;
    f.cloud_indicator = rng() % 2;
    f.angle_indicator = rng() % 2;
    f.signal_indicator = rng() % 2;
    f.timing_indicator = rng() % 2;
    f.stroke_status = rng() % 3;
    f.data_source = static_cast<int>(rng() % 3) - 1;
    strokes.push_back(f);
  }
  return strokes;
}

Settings make_settings(const Fmi::DateTime& starttime, const Fmi::DateTime& endtime)
{
  Settings settings;
  settings.stationtype = FLASH_PRODUCER;
  settings.timezone = "Europe/Helsinki";
  settings.starttime = starttime;
  settings.endtime = endtime;
  for (const auto& name : data_parameters)
    settings.parameters.emplace_back(name, Spine::Parameter::Type::Data);
  settings.parameters.emplace_back("longitude", Spine::Parameter::Type::DataIndependent);
  settings.parameters.emplace_back("latitude", Spine::Parameter::Type::DataIndependent);
  return settings;
}

Spine::TaggedLocationList circle(double lon, double lat, double radius)
{
  auto loc = std::make_shared<Spine::Location>(lon, lat);
  loc->type = Spine::Location::CoordinatePoint;
  loc->radius = radius;
  Spine::TaggedLocationList ret;
  ret.emplace_back("circle", loc);
  return ret;
}

Spine::TaggedLocationList box(const std::string& corners)
{
  auto loc = std::make_shared<Spine::Location>(0, 0);
  loc->type = Spine::Location::BoundingBox;
  loc->name = corners;
  Spine::TaggedLocationList ret;
  ret.emplace_back("box", loc);
  return ret;
}

std::string to_string(const TS::TimedValue& v)
{
  std::ostringstream out;
  out << v.time << ' ';
  if (const auto* i = std::get_if<int>(&v.value))
    out << "int " << *i;
  else if (const auto* d = std::get_if<double>(&v.value))
    out << "double " << *d;
  else
    out << "type " << v.value.index();
  return out.str();
}

// Describes the first difference, empty if there is none
std::string difference(const TS::TimeSeriesVectorPtr& a, const TS::TimeSeriesVectorPtr& b)
{
  if (a->size() != b->size())
    return "different number of columns";
  for (std::size_t i = 0; i < a->size(); i++)
  {
    const auto column = "column " + std::to_string(i);
    if ((*a)[i].size() != (*b)[i].size())
      return column + ": " + std::to_string((*a)[i].size()) + " and " +
             std::to_string((*b)[i].size()) + " rows";
    for (std::size_t j = 0; j < (*a)[i].size(); j++)
      if ((*a)[i][j].time != (*b)[i][j].time || !((*a)[i][j].value == (*b)[i][j].value))
        return column + " row " + std::to_string(j) + ": " + to_string((*a)[i][j]) + " and " +
               to_string((*b)[i][j]);
  }
  return {};
}

bool same_counts(const FlashCounts& a, const FlashCounts& b)
{
  return a.flashcount == b.flashcount && a.strokecount == b.strokecount && a.iccount == b.iccount;
}

const auto year = Fmi::Hours(8800);
}  // namespace

TEST_CASE("The memory cache gives the same answers as SpatiaLite and the present memory cache")
{
  TempDir dir;
  const auto params = make_parameters("");
  std::ofstream(dir.path + "/cache.sqlite").close();
  SpatiaLiteCacheParameters options(params);
  SpatiaLite db(dir.path + "/cache.sqlite", options);
  db.createTables({"flash_data"});
  InsertStatus status(100000);
  MemoryCache cache("memory_test_cache", params);
  cache.initializeConnectionPool();
  cache.cleanFlashDataCache(year, year);
  FlashMemoryCache old_cache;
  old_cache.clean(now() - year);

  const auto add = [&](FlashDataItems strokes)
  {
    db.fillFlashDataCache(strokes, status);
    std::sort(strokes.begin(), strokes.end());
    old_cache.fill(strokes);
    return cache.fillFlashDataCache(strokes);
  };
  auto strokes = make_strokes(5000, 1, now() - Fmi::Hours(1));
  REQUIRE(add(strokes) == 5000);
  REQUIRE(add(strokes) == 0);

  // Corrections and new strokes. The present memory cache may keep the old version of a corrected
  // stroke, so it is compared only before them.
  const auto compare = [&](bool compare_old)
  {
    const Fmi::TimeZones timezones;
    std::mt19937 rng(5);
    std::size_t total = 0;
    for (int i = 0; i < 60; i++)
    {
      const auto t1 = now() - Fmi::Seconds(static_cast<int>(rng() % (11 * 86400)));
      const auto t2 = t1 + Fmi::Seconds(static_cast<int>(rng() % (i % 2 == 0 ? 7200 : 864000)));
      auto settings = make_settings(t1, t2);
      if (i % 5 == 1)
        settings.taggedLocations = box("22,61,27.5,66");
      if (i % 5 == 2 || i % 5 == 4)
        settings.boundingBox = {{"minx", 20}, {"miny", 60}, {"maxx", 26}, {"maxy", 64.5}};
      if (i % 5 == 3)
        settings.taggedLocations = circle(25, 65, 200);
      if (i % 5 == 4)
        settings.taggedLocations = box("29,68,30,69");  // the bounding box setting replaces it

      const auto expected = db.getFlashData(settings, timezones);
      const auto result = cache.valuesFromCache(settings);
      INFO("query " << i);
      REQUIRE(difference(result, expected) == "");
      total += result->front().size();

      REQUIRE(same_counts(cache.getFlashCount(t1, t2, settings.taggedLocations),
                          db.getFlashCount(t1, t2, settings.taggedLocations)));
      if (compare_old)
        REQUIRE(same_counts(cache.getFlashCount(t1, t2, settings.taggedLocations),
                            old_cache.getFlashCount(t1, t2, settings.taggedLocations)));
    }
    REQUIRE(total > 1000);
  };
  compare(true);

  for (std::size_t i = 0; i < strokes.size(); i += 7)
  {
    strokes[i].modified_last = now();
    strokes[i].longitude = (190 + i % 100) / 10.0;
    strokes[i].multiplicity = i % 3;
  }
  add(strokes);
  add(make_strokes(500, 2, now()));
  compare(false);

  REQUIRE(cache.getLatestFlashModifiedTime() == db.getLatestFlashModifiedTime());
  REQUIRE(cache.getLatestFlashTime() == db.getLatestFlashTime());
  REQUIRE(cache.getMaxFlashId() == db.getMaxFlashId());
  REQUIRE(cache.getCacheStats().at("flash_data").size == 5500);
}

TEST_CASE("Unknown and special parameters keep the columns in place")
{
  MemoryCache cache("memory_test_cache", make_parameters(""));
  cache.initializeConnectionPool();
  cache.fillFlashDataCache(make_strokes(10, 1, now()));
  Settings settings;
  settings.stationtype = FLASH_PRODUCER;
  settings.timezone = "UTC";
  settings.starttime = now() - year;
  settings.endtime = now();
  settings.parameters.emplace_back("unknown", Spine::Parameter::Type::Data);
  settings.parameters.emplace_back("place", Spine::Parameter::Type::DataIndependent);
  settings.parameters.emplace_back("multiplicity", Spine::Parameter::Type::Data);
  const auto result = cache.valuesFromCache(settings);
  REQUIRE(result->size() == 3);
  REQUIRE(result->at(0).empty());
  REQUIRE(result->at(1).size() == 10);
  REQUIRE(result->at(2).size() == 10);
  REQUIRE(std::get_if<int>(&result->at(2).front().value) != nullptr);
}

TEST_CASE("Request limits apply")
{
  MemoryCache cache("memory_test_cache", make_parameters(""));
  cache.initializeConnectionPool();
  cache.fillFlashDataCache(make_strokes(100, 1, now()));
  auto settings = make_settings(now() - year, now());
  const auto columns = settings.parameters.size();

  settings.requestLimits.maxelements = 100 * columns;
  REQUIRE_NOTHROW(cache.valuesFromCache(settings));
  settings.requestLimits.maxelements = 100 * columns - 1;
  REQUIRE_THROWS(cache.valuesFromCache(settings));
  settings.requestLimits = {};
  settings.requestLimits.maxlocations = 50;
  REQUIRE_THROWS(cache.valuesFromCache(settings));
  settings.requestLimits = {};
  settings.requestLimits.maxtimes = 50;
  REQUIRE_THROWS(cache.valuesFromCache(settings));
}

TEST_CASE("Available interval")
{
  MemoryCache cache("memory_test_cache", make_parameters(""));
  cache.initializeConnectionPool();
  const auto hour = Fmi::Hours(1);
  REQUIRE(!cache.flashIntervalIsCached(now() - hour, now()));
  REQUIRE(cache.getLatestFlashModifiedTime().is_not_a_date_time());
  REQUIRE(cache.getLatestFlashTime().is_not_a_date_time());

  cache.cleanFlashDataCache(Fmi::Hours(100), hour);
  REQUIRE(!cache.flashIntervalIsCached(now() - hour, now()));  // cleaned but not filled
  cache.fillFlashDataCache(make_strokes(100, 1, now()));
  REQUIRE(cache.flashIntervalIsCached(now() - Fmi::Hours(99), now()));
  REQUIRE(cache.flashIntervalIsCached(now() - hour, now() + hour));
  REQUIRE(!cache.flashIntervalIsCached(now() - Fmi::Hours(101), now()));

  auto settings = make_settings(now() - hour, now());
  REQUIRE(cache.dataAvailableInCache(settings));
  settings.stationtype = "road";
  REQUIRE(!cache.dataAvailableInCache(settings));
  REQUIRE_THROWS(cache.valuesFromCache(settings));

  REQUIRE(cache.getLatestDataUpdateTime("flash_data", now() - hour, "", "") == now());
  REQUIRE(cache.getLatestDataUpdateTime("flash_data", now() + hour, "", "").is_not_a_date_time());
}

TEST_CASE("Generations")
{
  FlashChunkCache cache;
  const auto t = now();
  const auto generation = [&](const Fmi::DateTime& t1, const Fmi::DateTime& t2, double lon)
  { return cache.latestGeneration(t1, t2, lon, 60, lon + 1, 61); };
  const auto stroke = [](const Fmi::DateTime& time, double lon, unsigned int id)
  {
    FlashDataItem f;
    f.stroke_time = time;
    f.modified_last = time;
    f.longitude = lon;
    f.latitude = 60.5;
    f.flash_id = id;
    return f;
  };
  const auto minute = Fmi::Minutes(1);
  const auto hour = Fmi::Hours(1);

  cache.clean(t - year);
  REQUIRE(!generation(t - hour, t, 20));  // not filled
  cache.fill({stroke(t - hour, 20.5, 1)});
  const auto first = generation(t - hour, t, 20);
  REQUIRE(first);
  REQUIRE(*first > 0);
  REQUIRE(generation(t - hour, t, 25) == 0U);
  REQUIRE(generation(t - minute, t, 20) == 0U);
  REQUIRE(!generation(t - year - hour, t, 20));

  // Nothing new, nothing changes
  cache.fill({stroke(t - hour, 20.5, 1)});
  REQUIRE(generation(t - hour, t, 20) == first);

  // A moved stroke changes both its old and new area
  auto moved = stroke(t - hour, 25.5, 1);
  moved.modified_last = t;
  cache.fill({moved});
  REQUIRE(*generation(t - hour, t, 20) > *first);
  REQUIRE(*generation(t - hour, t, 25) > *first);

  // Changes in old data are seen also after the old generations have been combined
  const auto day = Fmi::Hours(24);
  const auto old = t - day * 100;
  for (unsigned int i = 0; i < 20; i++)
  {
    const auto before = generation(old, old + hour, 20);
    const auto recent = generation(t - hour, t, 20);
    cache.fill({stroke(old + minute, 20.5, 100 + i)});
    REQUIRE(*generation(old, old + hour, 20) > *before);
    REQUIRE(generation(t - hour, t, 20) == recent);
    cache.clean(t - year);
    REQUIRE(*generation(old, old + hour, 20) > *before);
  }
  cache.clean(t - day);
  REQUIRE(!generation(old, old + hour, 20));
  REQUIRE(*generation(t - hour, t, 20) > 0);
}

TEST_CASE("The cache continues from its snapshot after a restart")
{
  TempDir dir;
  const auto params = make_parameters(dir.path + "/new/directory");
  const auto strokes = make_strokes(2000, 1, now() - Fmi::Hours(1));
  const auto t1 = now() - Fmi::Hours(12 * 24);
  auto settings = make_settings(t1, now());
  TS::TimeSeriesVectorPtr expected;
  {
    MemoryCache cache("memory_test_cache", params);
    cache.initializeConnectionPool();
    cache.cleanFlashDataCache(year, year);
    cache.fillFlashDataCache(strokes);
    cache.cleanFlashDataCache(year, year);  // saves
    expected = cache.valuesFromCache(settings);

    // The directory is reserved: another process starts empty, and does not disturb this one
    MemoryCache other("memory_test_cache", params);
    other.initializeConnectionPool();
    REQUIRE(other.getLatestFlashModifiedTime().is_not_a_date_time());
    other.fillFlashDataCache(make_strokes(10, 2, now()));
    other.cleanFlashDataCache(year, year);
  }
  // The other one was closed first, without the directory
  {
    MemoryCache cache("memory_test_cache", params);
    cache.initializeConnectionPool();
    REQUIRE(cache.getLatestFlashModifiedTime() == now() - Fmi::Hours(1));
    REQUIRE(cache.flashIntervalIsCached(t1, now()));
    REQUIRE(difference(cache.valuesFromCache(settings), expected) == "");
    REQUIRE(cache.fillFlashDataCache(strokes) == 0);
    REQUIRE(*cache.getFlashGeneration(t1, now(), 0, 0, 90, 90) > 0);

    // Saved at shutdown
    cache.fillFlashDataCache(make_strokes(10, 3, now()));
    cache.shutdown();
    MemoryCache next("memory_test_cache", params);
    next.initializeConnectionPool();
    REQUIRE(next.getCacheStats().at("flash_data").size == 2010);
  }

  // A damaged file: everything is read again, and meanwhile its day is not available
  std::string file;
  for (const auto& entry : fs::directory_iterator(dir.path + "/new/directory/flash_data"))
    if (entry.path().extension() == ".chunk")
      file = std::max(file, entry.path().string());
  fs::resize_file(file, fs::file_size(file) - 1);
  MemoryCache cache("memory_test_cache", params);
  cache.initializeConnectionPool();
  cache.cleanFlashDataCache(year, year);
  REQUIRE(cache.getLatestFlashModifiedTime().is_not_a_date_time());
  REQUIRE(cache.getLatestFlashTime().is_not_a_date_time());
  REQUIRE(!cache.flashIntervalIsCached(t1, now()));
  REQUIRE(cache.flashIntervalIsCached(t1, t1 + Fmi::Hours(24)));
  REQUIRE(!cache.getFlashGeneration(t1, now(), 0, 0, 90, 90));
  cache.fillFlashDataCache(strokes);
  REQUIRE(cache.flashIntervalIsCached(t1, now()));
  REQUIRE(!cache.getLatestFlashModifiedTime().is_not_a_date_time());
}

TEST_CASE("One bad stroke does not stop the updates")
{
  FlashChunkCache cache;
  auto strokes = make_strokes(3, 1, now());
  strokes[1].peak_current = 100000;
  REQUIRE(cache.fill(strokes) == 2);
}

TEST_CASE("Configuration")
{
  // Selected by the prefix of the cache name
  const auto params = make_parameters("");
  auto lc = std::make_shared<libconfig::Config>();
  Spine::ConfigBase cfg(lc, "MemoryCacheTest");
  const auto proxy = ObservationCacheFactory::create(params, cfg);
  REQUIRE(std::dynamic_pointer_cast<MemoryCache>(proxy->getCacheByTableName("flash_data")));

  // The tables not supported yet are refused, not silently left without a cache
  REQUIRE_THROWS(
      MemoryCache("memory_test_cache", make_parameters("", "flash_data,magnetometer_data")));

  const auto info = make_parameters("/some/directory", "flash_data", "snapshotInterval2 = 1;")
                        ->databaseDriverInfo.getAggregateCacheInfo("memory_test_cache");
  REQUIRE(info.params.at("snapshotDirectory") == "/some/directory");
  REQUIRE(info.params.at("snapshotInterval") == "0");
}

TEST_CASE("Fake caches")
{
  const auto params = make_parameters(
      "",
      "flash_data",
      "fake_cache: { flash_data: ( { starttime = \"20260101T0000\"; endtime = \"20260102T0000\"; } "
      "); };");
  MemoryCache cache("memory_test_cache", params);
  cache.initializeConnectionPool();
  REQUIRE(cache.isFakeCache("flash_data"));
  cache.fillFlashDataCache(make_strokes(100, 1, now()));
  cache.cleanFlashDataCache(Fmi::Hours(0), Fmi::Hours(0));  // ignored
  REQUIRE(cache.getCacheStats().at("flash_data").size == 100);
  REQUIRE(cache.flashIntervalIsCached(now() - Fmi::Hours(1), now()));
  REQUIRE(!cache.flashIntervalIsCached(now() - Fmi::Hours(24 * 20), now()));
}

TEST_CASE("Queries during updates and saves")
{
  TempDir dir;
  MemoryCache cache("memory_test_cache", make_parameters(dir.path));
  cache.initializeConnectionPool();
  cache.cleanFlashDataCache(year, year);
  cache.fillFlashDataCache(make_strokes(100, 1, now()));

  std::atomic<bool> stop{false};
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  for (int i = 0; i < 4; i++)
    threads.emplace_back(
        [&]()
        {
          int previous = 0;
          std::uint64_t generation = 0;
          auto settings = make_settings(now() - year + Fmi::Hours(1), now());
          while (!stop)
          {
            const auto next =
                cache.getFlashGeneration(settings.starttime, now(), 0, 0, 90, 90).value_or(0);
            const auto counts = cache.getFlashCount(settings.starttime, now(), {});
            const int n = counts.flashcount + counts.strokecount;
            const auto data = cache.valuesFromCache(settings);
            if (n < previous || n % 100 != 0 || next < generation ||
                data->front().size() < static_cast<std::size_t>(n))
              ++errors;
            previous = n;
            generation = next;
            cache.getCacheStats();
          }
        });
  for (int seed = 2; seed <= 60; seed++)
  {
    cache.fillFlashDataCache(make_strokes(100, seed, now()));
    cache.cleanFlashDataCache(year, year);
  }
  stop = true;
  for (auto& thread : threads)
    thread.join();
  REQUIRE(errors == 0);
  REQUIRE(cache.getCacheStats().at("flash_data").size == 6000);
}

TEST_CASE("Comparison of two caches")
{
  TempDir dir;
  std::ofstream(dir.path + "/cache.sqlite").close();
  const auto params = make_parameters(dir.path + "/snapshot",
                                      "flash_data",
                                      "compareWith = \"spatialite_test_cache\";",
                                      dir.path + "/cache.sqlite");
  auto lc = std::make_shared<libconfig::Config>();
  Spine::ConfigBase cfg(lc, "MemoryCacheTest");
  const auto proxy = ObservationCacheFactory::create(params, cfg);
  const auto cache =
      std::dynamic_pointer_cast<ComparisonCache>(proxy->getCacheByTableName("flash_data"));
  REQUIRE(cache);
  const auto reference = proxy->getCacheByName("spatialite_test_cache");
  const auto candidate = proxy->getCacheByName("memory_test_cache");
  REQUIRE(reference);
  REQUIRE(candidate);
  cache->initializeConnectionPool();
  cache->initializeCaches(0, 0, 0, 0, 8800, 25);

  // Everything must be read from the database also when only one of the caches is empty
  auto strokes = make_strokes(1000, 1, now() - Fmi::Hours(1));
  std::sort(strokes.begin(), strokes.end());
  reference->fillFlashDataCache(strokes);
  REQUIRE(!reference->getLatestFlashModifiedTime().is_not_a_date_time());
  REQUIRE(cache->getLatestFlashModifiedTime().is_not_a_date_time());
  REQUIRE(cache->getLatestFlashTime().is_not_a_date_time());

  // The answers come from the reference
  auto settings = make_settings(now() - Fmi::Hours(9 * 24), now());
  REQUIRE(cache->dataAvailableInCache(settings));
  REQUIRE(!cache->valuesFromCache(settings)->front().empty());
  REQUIRE(cache->statistics().unavailable == 1);

  cache->cleanFlashDataCache(year, Fmi::Hours(25));
  cache->fillFlashDataCache(strokes);
  REQUIRE(cache->getLatestFlashModifiedTime() == now() - Fmi::Hours(1));
  REQUIRE(cache->getCacheStats().empty());  // the real caches have their own

  const auto n = cache->valuesFromCache(settings)->front().size();
  cache->valuesFromCache(settings, TS::TimeSeriesGeneratorOptions());
  settings.boundingBox = {{"minx", 20}, {"miny", 60}, {"maxx", 26}, {"maxy", 64.5}};
  cache->valuesFromCache(settings);
  cache->getFlashCount(settings.starttime, settings.endtime, box("20,60,30,70"));
  REQUIRE(cache->statistics().compared == 4);
  REQUIRE(cache->statistics().different == 0);

  // Differences are noticed, and do not change the answers
  settings.boundingBox.clear();
  candidate->fillFlashDataCache(make_strokes(1, 2, now()));
  REQUIRE(cache->valuesFromCache(settings)->front().size() == n);
  REQUIRE(cache->statistics().different == 1);
  cache->getFlashCount(settings.starttime, settings.endtime, {});
  REQUIRE(cache->statistics().different == 2);

  // The memory cache in SQLite does not check the limits, but the one for longer times does
  settings.requestLimits.maxelements = 10;
  REQUIRE_THROWS(cache->valuesFromCache(settings));
  settings.starttime = now() - Fmi::Hours(24);
  REQUIRE_NOTHROW(cache->valuesFromCache(settings));
  REQUIRE(cache->statistics().different == 3);
  proxy->shutdown();
}

TEST_CASE("Results are compared by their values")
{
  const auto t = Fmi::LocalDateTime(now(), Fmi::TimeZonePtr::utc);
  const auto make = [&](const std::vector<std::vector<TS::Value>>& columns)
  {
    auto ret = std::make_shared<TS::TimeSeriesVector>();
    for (const auto& column : columns)
    {
      ret->emplace_back();
      for (const auto& value : column)
        ret->back().emplace_back(TS::TimedValue(t, value));
    }
    return ret;
  };
  const TS::Value none = TS::None();
  const TS::Value nan = std::nan("");
  const auto a = make({{1, 2, 3}, {1.5, none, nan}, {}});
  REQUIRE(result_difference(a, a).empty());
  REQUIRE(result_difference(a, make({{1, 2, 3}, {1.5, none, nan}, {}})).empty());
  REQUIRE(result_difference(a, make({{2, 1, 3}, {none, 1.5, nan}, {}})).empty());   // order
  REQUIRE(!result_difference(a, make({{2, 1, 3}, {1.5, none, nan}, {}})).empty());  // mixed rows
  REQUIRE(!result_difference(a, make({{1, 2, 4}, {1.5, none, nan}, {}})).empty());
  REQUIRE(!result_difference(a, make({{1, 2, 3}, {1.5, 1.5, nan}, {}})).empty());
  REQUIRE(!result_difference(a, make({{1, 2}, {1.5, none}, {}})).empty());
  REQUIRE(!result_difference(a, make({{1, 2, 3}, {1.5, none, nan}})).empty());
  REQUIRE(!result_difference(a, nullptr).empty());
  REQUIRE(result_difference(nullptr, nullptr).empty());
}

TEST_CASE("Invalid comparisons are refused")
{
  auto lc = std::make_shared<libconfig::Config>();
  Spine::ConfigBase cfg(lc, "MemoryCacheTest");
  TempDir dir;
  const auto file = dir.path + "/cache.sqlite";
  const auto create = [&](const std::string& common, const std::string& tables)
  {
    ObservationCacheFactory::create(make_parameters("", "flash_data", common, file, tables), cfg);
  };
  REQUIRE_NOTHROW(create("", "observation_data"));  // different tables
  REQUIRE_THROWS(create("", "flash_data"));         // the same table without a comparison
  REQUIRE_NOTHROW(create("compareWith = \"spatialite_test_cache\";", "flash_data"));
  REQUIRE_THROWS(create("compareWith = \"spatialite_test_cache\";", "observation_data"));
  REQUIRE_THROWS(create("compareWith = \"spatialite_other_cache\";", "observation_data"));
  REQUIRE_THROWS(create("compareWith = \"memory_test_cache\";", "observation_data"));
}
