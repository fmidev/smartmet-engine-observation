#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "LatestDataUpdateTimeMemo.h"
#include <macgyver/DateTime.h>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

using namespace SmartMet::Engine::Observation;
using Clock = LatestDataUpdateTimeMemo::Clock;

namespace
{
const Fmi::DateTime from1 = Fmi::DateTime::from_iso_string("20260101T000000");
const Fmi::DateTime from2 = Fmi::DateTime::from_iso_string("20260101T010000");
const Fmi::DateTime latest1 = Fmi::DateTime::from_iso_string("20260101T005500");
const Fmi::DateTime latest2 = Fmi::DateTime::from_iso_string("20260101T010500");
}  // namespace

TEST_CASE("The latest data update time is queried once per producer and time within its lifetime")
{
  LatestDataUpdateTimeMemo memo(std::chrono::seconds(5));
  int queries = 0;
  Fmi::DateTime latest = latest1;
  auto query = [&]()
  {
    ++queries;
    return latest;
  };
  const auto t0 = Clock::now();

  // The hash of 20 tiles of a map with an observation layer
  for (int i = 0; i < 20; i++)
    REQUIRE(memo.get("opendata", from1, query, t0 + std::chrono::milliseconds(100 * i)) == latest1);
  REQUIRE(queries == 1);

  // Other producers and times are queried of their own
  REQUIRE(memo.get("road", from1, query, t0) == latest1);
  REQUIRE(memo.get("opendata", from2, query, t0) == latest1);
  REQUIRE(queries == 3);

  // New data is seen once the time is older than the lifetime
  latest = latest2;
  REQUIRE(memo.get("opendata", from1, query, t0 + std::chrono::milliseconds(4999)) == latest1);
  REQUIRE(queries == 3);
  REQUIRE(memo.get("opendata", from1, query, t0 + std::chrono::seconds(5)) == latest2);
  REQUIRE(queries == 4);

  // A missing time is remembered too
  latest = Fmi::DateTime::NOT_A_DATE_TIME;
  REQUIRE(memo.get("flash", from1, query, t0).is_not_a_date_time());
  REQUIRE(memo.get("flash", from1, query, t0 + std::chrono::seconds(1)).is_not_a_date_time());
  REQUIRE(queries == 5);
}

TEST_CASE("A zero lifetime queries every time")
{
  LatestDataUpdateTimeMemo memo(Clock::duration::zero());
  int queries = 0;
  auto query = [&]()
  {
    ++queries;
    return latest1;
  };
  for (int i = 0; i < 3; i++)
    REQUIRE(memo.get("opendata", from1, query) == latest1);
  REQUIRE(queries == 3);
}

TEST_CASE("A failed query is not remembered")
{
  LatestDataUpdateTimeMemo memo(std::chrono::seconds(5));
  int queries = 0;
  auto failing = [&]() -> Fmi::DateTime
  {
    ++queries;
    throw std::runtime_error("database down");
  };
  REQUIRE_THROWS(memo.get("opendata", from1, failing));
  REQUIRE_THROWS(memo.get("opendata", from1, failing));
  REQUIRE(queries == 2);
}

TEST_CASE("Expired times are forgotten when there are many")
{
  LatestDataUpdateTimeMemo memo(std::chrono::seconds(5));
  auto query = []() { return latest1; };
  const auto t0 = Clock::now();
  for (int i = 0; i < 1500; i++)
    memo.get("opendata", from1 + Fmi::Minutes(i), query, t0);
  // All the earlier ones have expired, the next miss removes them; the times still work
  int queries = 0;
  auto counted = [&]()
  {
    ++queries;
    return latest2;
  };
  REQUIRE(memo.get("opendata", from1, counted, t0 + std::chrono::seconds(10)) == latest2);
  REQUIRE(memo.get("opendata", from1, counted, t0 + std::chrono::seconds(11)) == latest2);
  REQUIRE(queries == 1);
}

TEST_CASE("Concurrent callers get a valid time")
{
  LatestDataUpdateTimeMemo memo(std::chrono::seconds(5));
  std::atomic<int> queries{0};
  auto query = [&]()
  {
    ++queries;
    return latest1;
  };
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 8; t++)
    threads.emplace_back(
        [&]()
        {
          for (int i = 0; i < 1000; i++)
            if (memo.get("opendata", from1, query) != latest1)
              ++errors;
        });
  for (auto& th : threads)
    th.join();
  REQUIRE(errors == 0);
  // Concurrent first misses may each query, but not more than once per thread
  REQUIRE(queries <= 8);
}
