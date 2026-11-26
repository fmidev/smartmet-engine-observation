#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "Settings.h"
#include <sstream>

using namespace SmartMet::Engine::Observation;

TEST_CASE("Settings are printed to the given stream")
{
  Settings settings;
  settings.wktArea = "POINT(25 60)";
  std::ostringstream out;
  out << settings;
  REQUIRE(out.str().find("wktArea: POINT(25 60)\n") != std::string::npos);
}
