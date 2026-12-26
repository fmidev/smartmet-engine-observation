#define CATCH_CONFIG_MAIN
#include "../observation/FlashDataItem.h"
#include "FlashMemoryCache.h"
#include <macgyver/DateTime.h>
#include <cstdint>
#include <optional>
#include <string>

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

using SmartMet::Engine::Observation::FlashDataItem;
using SmartMet::Engine::Observation::FlashDataItems;
using SmartMet::Engine::Observation::FlashMemoryCache;

namespace
{
const Fmi::DateTime t0 = Fmi::DateTime::from_string("2026-09-01 12:00:00");

FlashDataItem stroke(int minutes, double lon, double lat, unsigned int id)
{
  FlashDataItem item;
  item.stroke_time = t0 + Fmi::Minutes(minutes);
  item.longitude = lon;
  item.latitude = lat;
  item.flash_id = id;
  return item;
}

// Bounding box A covers southern Finland, B is disjoint from it
struct Box
{
  double minlon, minlat, maxlon, maxlat;
};
const Box A{24, 60, 26, 61};
const Box B{10, 50, 12, 51};

std::optional<std::uint64_t> generation(const FlashMemoryCache& cache,
                                        int startminutes,
                                        int endminutes,
                                        const Box& box)
{
  return cache.latestGeneration(t0 + Fmi::Minutes(startminutes),
                                t0 + Fmi::Minutes(endminutes),
                                box.minlon,
                                box.minlat,
                                box.maxlon,
                                box.maxlat);
}
}  // namespace

TEST_CASE("Flash memory cache generations")
{
  SECTION("No answer before the cache start time is known")
  {
    FlashMemoryCache cache;
    REQUIRE(!generation(cache, 0, 10, A));
    cache.fill({stroke(1, 25, 60.5, 1)});
    REQUIRE(!generation(cache, 0, 10, A));  // filled but not cleaned yet
  }

  SECTION("Zero for a window and box which never received strokes")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    REQUIRE(generation(cache, 0, 10, A) == 0U);
    cache.fill({stroke(1, 25, 60.5, 1)});
    REQUIRE(generation(cache, 0, 10, B) == 0U);
    REQUIRE(generation(cache, 20, 30, A) == 0U);
  }

  SECTION("No answer for a window starting before the cache")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(1, 25, 60.5, 1)});
    REQUIRE(!generation(cache, -10, 10, A));
  }

  SECTION("Strokes in A change the generation of A only")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(1, 11, 50.5, 1)});
    auto a1 = generation(cache, 0, 10, A);
    auto b1 = generation(cache, 0, 10, B);
    REQUIRE(a1 == 0U);
    REQUIRE(b1 > 0U);

    cache.fill({stroke(2, 25, 60.5, 2), stroke(3, 25.5, 60.6, 3)});
    auto a2 = generation(cache, 0, 10, A);
    auto b2 = generation(cache, 0, 10, B);
    REQUIRE(a2 > a1);
    REQUIRE(b2 == b1);
  }

  SECTION("A late stroke changes only the windows it falls in")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(2, 25, 60.5, 1), stroke(12, 25, 60.5, 2)});
    auto early = generation(cache, 0, 5, A);
    auto late = generation(cache, 10, 15, A);

    // Stroke time older than the newest strokes in the cache
    cache.fill({stroke(3, 25.2, 60.4, 3)});
    REQUIRE(generation(cache, 0, 5, A) > early);
    REQUIRE(generation(cache, 10, 15, A) == late);
  }

  SECTION("A fill adding only duplicates changes nothing")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(2, 25, 60.5, 1)});
    auto g = generation(cache, 0, 10, A);
    REQUIRE(cache.fill({stroke(2, 25, 60.5, 1)}) == 0U);
    REQUIRE(generation(cache, 0, 10, A) == g);
  }

  SECTION("Bounding box edges and window ends are inclusive")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(10, 26, 61, 1)});  // exactly at the max corner of A and the window end
    REQUIRE(generation(cache, 0, 10, A) > 0U);
    REQUIRE(generation(cache, 10, 20, A) > 0U);
    REQUIRE(generation(cache, 0, 9, A) == 0U);
  }

  SECTION("clean() removes only generations entirely before the new start time")
  {
    FlashMemoryCache cache;
    cache.clean(t0);
    cache.fill({stroke(1, 25, 60.5, 1)});
    cache.fill({stroke(20, 25, 60.5, 2)});
    auto g = generation(cache, 15, 25, A);

    cache.clean(t0 + Fmi::Minutes(10));
    REQUIRE(!generation(cache, 0, 25, A));  // before the new start time
    REQUIRE(generation(cache, 10, 15, A) == 0U);
    REQUIRE(generation(cache, 15, 25, A) == g);
  }
}

TEST_CASE("Flash memory cache keeps the strokes at its start time")
{
  // The cache answers requests starting at its start time, so a stroke at that time must stay
  FlashMemoryCache cache;
  auto old_stroke = stroke(-1, 25, 60.5, 1);
  auto first_stroke = stroke(0, 25, 60.5, 2);
  auto later_stroke = stroke(1, 25, 60.5, 3);
  old_stroke.multiplicity = first_stroke.multiplicity = later_stroke.multiplicity = 1;
  cache.fill({old_stroke, first_stroke, later_stroke});

  cache.clean(t0);
  REQUIRE(cache.getStartTime() == t0);
  REQUIRE(cache.getFlashCount(t0, t0 + Fmi::Hours(1), {}).flashcount == 2);
}

TEST_CASE("Flash memory cache strokes")
{
  const auto count = [](const FlashMemoryCache& cache)
  { return cache.getFlashCount(t0, t0 + Fmi::Minutes(10), {}); };

  // The strokes of a flash have the same flash_id, and only the first one has a multiplicity
  FlashDataItems items{stroke(1, 25, 60.5, 7), stroke(1, 25.1, 60.5, 7), stroke(1, 25.2, 60.5, 7)};
  for (auto& item : items)
    item.modified_last = t0 + Fmi::Minutes(2);
  items[0].multiplicity = 3;
  items[1].stroke_time_fraction = 100;
  items[2].stroke_time_fraction = 200;

  FlashMemoryCache cache;
  cache.fill(items);

  SECTION("All strokes of a flash are kept")
  {
    REQUIRE(count(cache).flashcount == 1);
    REQUIRE(count(cache).strokecount == 2);
  }

  SECTION("A modified stroke replaces the earlier version")
  {
    auto changed = items[1];
    changed.modified_last = t0 + Fmi::Minutes(5);
    changed.multiplicity = 1;
    cache.fill({changed});
    REQUIRE(count(cache).flashcount == 2);
    REQUIRE(count(cache).strokecount == 1);
  }
}
