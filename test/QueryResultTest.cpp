#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "QueryResult.h"
#include <utility>

using namespace SmartMet::Engine::Observation;

TEST_CASE("The extremes of negative values")
{
  SECTION("doubles")
  {
    QueryResult::ValueVectorType values{-5.0, -1.0, -3.0};
    auto minmax = QueryResult::minMax(values.begin(), values.end());
    REQUIRE(minmax.first == -5.0);
    REQUIRE(minmax.second == -1.0);
  }
  SECTION("floats")
  {
    QueryResult::ValueVectorType values{-5.0F, -1.0F, -3.0F};
    auto minmax = QueryResult::minMax(values.begin(), values.end());
    REQUIRE(minmax.first == -5.0);
    REQUIRE(minmax.second == -1.0);
  }
}

TEST_CASE("The extremes of values on both sides of zero")
{
  QueryResult::ValueVectorType values{2.5, -1.0, 7.0};
  auto minmax = QueryResult::minMax(values.begin(), values.end());
  REQUIRE(minmax.first == -1.0);
  REQUIRE(minmax.second == 7.0);
}
