#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DatabaseDriverInfo.h"
#include "DatabaseDriverProxy.h"
#include "DummyDatabaseDriver.h"
#include "EngineParameters.h"
#include "Keywords.h"
#include "MeasurandInfo.h"
#include <macgyver/DateTime.h>
#include <spine/ConfigBase.h>
#include <atomic>
#include <climits>
#include <libconfig.h++>
#include <memory>
#include <string>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// A driver that counts the database work the proxy asks of it
class CountingDriver : public DummyDatabaseDriver
{
 public:
  explicit CountingDriver(const EngineParametersPtr& p) : DummyDatabaseDriver("counting", p)
  {
    itsLoadStations = true;  // the driver whose measurand info the proxy uses
  }

  MeasurandInfo getMeasurandInfo() const override
  {
    ++measurandInfoReads;  // the FMI PostgreSQL driver reads four whole tables here
    MeasurandInfo info;
    info["t2m"] = measurand_info();
    return info;
  }

  Fmi::DateTime getLatestDataUpdateTime(const std::string& /* producer */,
                                        const Fmi::DateTime& from,
                                        const MeasurandInfo& measurand_info) const override
  {
    ++updateTimeQueries;
    if (measurand_info.size() != 1)
      ++wrongMeasurandInfo;
    return from + Fmi::Minutes(5);
  }

  mutable std::atomic<int> measurandInfoReads{0};
  mutable std::atomic<int> updateTimeQueries{0};
  mutable std::atomic<int> wrongMeasurandInfo{0};
};

// Puts the counting driver in the proxy for the flash producer, as the configuration would
class DatabaseDriverProxyTestAccess
{
 public:
  static CountingDriver* addCountingDriver(DatabaseDriverProxy& proxy, const EngineParametersPtr& p)
  {
    auto* driver = new CountingDriver(p);
    proxy.itsDatabaseDriverSet.insert(driver);  // owned by the proxy
    proxy.itsDatabaseDriverContainer.addDriver(FLASH_DATA_TABLE, INT_MAX, driver);
    return driver;
  }
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet

namespace
{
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
  Spine::ConfigBase cfg(lc, "DatabaseDriverProxyTest");
  return std::make_shared<EngineParameters>(cfg);
}

// The proxy as the engine sets it up: the drivers are initialized, and the engine reads the
// measurand info once (EngineImpl::initMeasurandInfo)
struct Fixture
{
  Fixture()
      : params(make_parameters()),
        cfg(std::make_shared<libconfig::Config>(), "proxy"),
        proxy(params, cfg)
  {
    driver = DatabaseDriverProxyTestAccess::addCountingDriver(proxy, params);
    proxy.init(nullptr);
    proxy.getMeasurandInfo();
  }

  EngineParametersPtr params;
  Spine::ConfigBase cfg;
  DatabaseDriverProxy proxy;
  CountingDriver* driver = nullptr;
};

const Fmi::DateTime from = Fmi::DateTime::from_iso_string("20260101T000000");
}  // namespace

TEST_CASE("Repeated latest data update time requests make one driver query")
{
  Fixture f;
  REQUIRE(f.driver->measurandInfoReads == 1);

  // The hash of 20 tiles of a WMS map with an observation layer
  for (int i = 0; i < 20; i++)
    REQUIRE(f.proxy.getLatestDataUpdateTime(FLASH_PRODUCER, from) == from + Fmi::Minutes(5));

  CHECK(f.driver->updateTimeQueries == 1);
  CHECK(f.driver->measurandInfoReads == 1);
  CHECK(f.driver->wrongMeasurandInfo == 0);
}

TEST_CASE("Latest data update time requests use the measurand info read at init")
{
  Fixture f;

  // Different start times are queried each, but none reads the measurand tables again
  for (int i = 0; i < 20; i++)
  {
    const auto t = from + Fmi::Minutes(i);
    REQUIRE(f.proxy.getLatestDataUpdateTime(FLASH_PRODUCER, t) == t + Fmi::Minutes(5));
  }

  CHECK(f.driver->updateTimeQueries == 20);
  CHECK(f.driver->measurandInfoReads == 1);
  CHECK(f.driver->wrongMeasurandInfo == 0);
}
