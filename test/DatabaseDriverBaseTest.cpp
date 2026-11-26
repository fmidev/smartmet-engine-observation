#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "DummyDatabaseDriver.h"
#include "Settings.h"
#include <macgyver/DateTime.h>
#include <string>

using namespace SmartMet;
using namespace SmartMet::Engine::Observation;

namespace
{
Settings make_settings(const std::vector<std::string>& names)
{
  Settings settings;
  for (const auto& name : names)
    settings.parameters.emplace_back(name, Spine::Parameter::Type::DataIndependent);
  settings.taggedFMISIDs.emplace_back("Helsinki", 100971);
  settings.starttime = Fmi::DateTime::from_iso_string("20240101T000000");
  settings.endtime = Fmi::DateTime::from_iso_string("20240101T010000");
  settings.timestep = 60;
  settings.timezone = "UTC";
  return settings;
}

std::string value_of(const TS::TimeSeriesVectorPtr& result, std::size_t column)
{
  REQUIRE(result);
  REQUIRE(result->size() > column);
  REQUIRE(!result->at(column).empty());
  const auto& value = result->at(column).front().value;
  if (const auto* text = std::get_if<std::string>(&value))
    return *text;
  if (const auto* number = std::get_if<int>(&value))
    return std::to_string(*number);
  return "?";
}
}  // namespace

TEST_CASE("A request of only station identification parameters")
{
  DummyDatabaseDriver driver("dummy", nullptr);

  SECTION("place alone gives the place")
  {
    auto result = driver.checkForEmptyQuery(make_settings({"place"}));
    REQUIRE(result->size() == 1);
    REQUIRE(value_of(result, 0) == "Helsinki");
  }
  SECTION("fmisid alone gives the fmisid")
  {
    auto result = driver.checkForEmptyQuery(make_settings({"fmisid"}));
    REQUIRE(result->size() == 1);
    REQUIRE(value_of(result, 0) == "100971");
  }
  SECTION("place and fmisid in either order")
  {
    auto result = driver.checkForEmptyQuery(make_settings({"place", "fmisid"}));
    REQUIRE(value_of(result, 0) == "Helsinki");
    REQUIRE(value_of(result, 1) == "100971");
    result = driver.checkForEmptyQuery(make_settings({"fmisid", "place"}));
    REQUIRE(value_of(result, 0) == "100971");
    REQUIRE(value_of(result, 1) == "Helsinki");
  }
}
