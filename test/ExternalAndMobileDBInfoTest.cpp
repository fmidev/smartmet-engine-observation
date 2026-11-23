#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "ExternalAndMobileDBInfo.h"
#include <macgyver/DateTime.h>
#include <string>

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
