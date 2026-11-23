#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "ExternalAndMobileDBInfo.h"
#include "ExternalAndMobileProducerConfig.h"
#include <macgyver/DateTime.h>
#include <timeseries/DataFilter.h>
#include <string>
#include <vector>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet;

TEST_CASE("The cache update of each producer reads the ext_obsdata table")
{
  const auto data_time = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  const Fmi::DateTime created_time;

  for (const std::string producer : {"roadcloud", "netatmo", "fmi_iot", "tapsi_qc"})
  {
    INFO(producer);
    const auto sql = ExternalAndMobileDBInfo::sqlSelectForCache(producer, data_time, created_time);
    INFO(sql);
    REQUIRE(sql.find(" FROM ext_obsdata obs") != std::string::npos);
  }
}

TEST_CASE("The period of a cache query is given in the time type of the cache")
{
  const auto starttime = Fmi::DateTime::from_string("2026-09-01 09:00:00");
  const auto endtime = Fmi::DateTime::from_string("2026-09-01 12:00:00");
  const TS::DataFilter filter;
  const std::vector<int> measurands{8165};

  ExternalAndMobileProducerConfigItem config(ProducerId(4), Measurands{{"ta", 8165}}, "ext_obsdata");
  ExternalAndMobileDBInfo info(&config);

  SECTION("SpatiaLite stores epoch seconds")
  {
    const auto sql = info.sqlSelectFromCache(measurands, starttime, endtime, "", filter, true);
    INFO(sql);
    REQUIRE(sql.find(" AND obs.data_time>=1788253200 AND obs.data_time<=1788264000 ") !=
            std::string::npos);
  }
  SECTION("PostgreSQL stores timestamps")
  {
    const auto sql = info.sqlSelectFromCache(measurands, starttime, endtime, "", filter, false);
    INFO(sql);
    REQUIRE(sql.find(" AND obs.data_time>='2026-09-01T09:00:00' AND "
                     "obs.data_time<='2026-09-01T12:00:00' ") != std::string::npos);
  }
  SECTION("The observation database stores timestamps")
  {
    const auto sql =
        info.sqlSelect(measurands, starttime, endtime, std::vector<std::string>{}, filter);
    INFO(sql);
    REQUIRE(sql.find(" AND obs.data_time>='2026-09-01T09:00:00' AND "
                     "obs.data_time<='2026-09-01T12:00:00' ") != std::string::npos);
  }
}
