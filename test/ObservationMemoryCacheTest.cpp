#define CATCH_CONFIG_MAIN
#include "../observation/LocationDataItem.h"
#include "../observation/Settings.h"
#include "DataItem.h"
#include "ObservationMemoryCache.h"
#include "QueryMapping.h"
#include "StationInfo.h"
#include <macgyver/DateTime.h>
#include <spine/Station.h>
#include <atomic>
#include <cstddef>
#include <initializer_list>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

std::string stationFile = "/usr/share/smartmet/test/data/sqlite/stations.txt";
SmartMet::Engine::Observation::StationInfo stationinfo(stationFile);

TEST_CASE("Test modified_last")
{
  SECTION("Mark observation bad")
  {
    Fmi::DateTime t = Fmi::DateTime::from_string("2020-01-01 00:00:00");
    Fmi::DateTime modtime = Fmi::DateTime::from_string("2020-01-01 01:00:00");
    int fmisid = 101004;

    SmartMet::Engine::Observation::ObservationMemoryCache cache;

    SmartMet::Engine::Observation::DataItems items;

    // Original observation
    SmartMet::Engine::Observation::DataItem item;
    item.data_time = t;
    item.modified_last = t;
    item.data_value = 0;
    item.fmisid = fmisid;
    item.data_quality = 1;
    item.producer_id = 1;
    items.push_back(item);
    cache.fill(items);

    items.clear();

    // Modified observation
    item.modified_last = modtime;
    item.data_quality = 9;
    items.push_back(item);
    cache.fill(items);

    // Check contents
    SmartMet::Engine::Observation::Settings settings;
    settings.starttime = t;
    settings.endtime = modtime;
    settings.starttimeGiven = true;
    settings.producer_ids.insert(1);
    SmartMet::Spine::Station station;
    station.fmisid = fmisid;
    SmartMet::Spine::Stations stations{station};

    std::set<std::string> groups;
    SmartMet::Engine::Observation::QueryMapping qmap;
    int measurand_count = 10;
    for (int i = 0; i < measurand_count; i++)
    {
      qmap.sensorNumberToMeasurandIds[i] = std::set<int>{i};
      qmap.measurandIds.push_back(i);
    }

    auto obs = cache.read_observations(stations, settings, stationinfo, groups, qmap);

    REQUIRE(obs.size() == 1);
    REQUIRE(obs[0].data.data_quality == 9);

    // An update to 9999 marks the observation missing, the old value must not remain
    items[0].modified_last = modtime + Fmi::Hours(1);
    items[0].data_value = 9999;
    cache.fill(items);
    REQUIRE(cache.read_observations(stations, settings, stationinfo, groups, qmap).empty());
  }
}

TEST_CASE("Test unordered fill")
{
  SECTION("Observations of interleaved stations in no particular order")
  {
    // A modified_last search of the EXT data is not sorted by station or time
    Fmi::DateTime t = Fmi::DateTime::from_string("2020-01-01 00:00:00");
    const std::vector<int> fmisids = {101004, 100971};
    const int hours = 24;

    SmartMet::Engine::Observation::ObservationMemoryCache cache;
    SmartMet::Engine::Observation::DataItems items;
    for (int h = hours - 1; h >= 0; h -= 2)
      for (int fmisid : fmisids)
        for (int hour : {h, h - 1})
        {
          SmartMet::Engine::Observation::DataItem item;
          item.data_time = t + Fmi::Hours(hour);
          item.modified_last = item.data_time;
          item.data_value = hour;
          item.fmisid = fmisid;
          item.producer_id = 1;
          items.push_back(item);
        }

    REQUIRE(cache.fill(items) == items.size());

    SmartMet::Engine::Observation::Settings settings;
    settings.starttime = t;
    settings.endtime = t + Fmi::Hours(hours);
    settings.starttimeGiven = true;
    settings.producer_ids.insert(1);

    SmartMet::Engine::Observation::QueryMapping qmap;
    for (int i = 0; i < 10; i++)
    {
      qmap.sensorNumberToMeasurandIds[i] = std::set<int>{i};
      qmap.measurandIds.push_back(i);
    }

    std::set<std::string> groups;
    for (int fmisid : fmisids)
    {
      SmartMet::Spine::Station station;
      station.fmisid = fmisid;
      SmartMet::Spine::Stations stations{station};

      auto obs = cache.read_observations(stations, settings, stationinfo, groups, qmap);
      REQUIRE(obs.size() == static_cast<std::size_t>(hours));
      for (std::size_t i = 0; i < obs.size(); i++)
      {
        REQUIRE(obs[i].data.fmisid == fmisid);
        REQUIRE(obs[i].data.data_time == t + Fmi::Hours(static_cast<int>(i)));
      }
    }
  }
}

TEST_CASE("Test observation memory cache in parallel (TSAN)")
{
  SECTION("Insert and find in parallel")
  {
    SmartMet::Engine::Observation::ObservationMemoryCache cache;

    // First establish stations to be used
    double lon = 25;
    double lat = 65;
    int numberofstations = 1000;
    double maxdistance = 500 * 1000;  // meters
    std::set<std::string> groups;
    Fmi::DateTime starttime = Fmi::DateTime::from_string("2020-01-01 00:00:00");
    Fmi::DateTime endtime = Fmi::DateTime::from_string("2020-02-01 00:00:00");
    auto stations = stationinfo.findNearestStations(
        lon, lat, maxdistance, numberofstations, groups, starttime, endtime);

    int measurand_count = 10;
    std::atomic_bool read_finished{false};

    bool verbose = false;

    std::thread fill_thread(
        [&]()
        {
          if (verbose)
            std::cout << "Inserting data\n";
          for (const auto& station : stations)
          {
            if (read_finished)
              break;

            auto datatime = starttime;
            auto modifiedlast = datatime;

            SmartMet::Engine::Observation::DataItems items;
            while (datatime < endtime)
            {
              for (int measurand_id = 0; measurand_id < measurand_count; ++measurand_id)
              {
                float value = measurand_id;
                SmartMet::Engine::Observation::DataItem item;
                item.data_time = datatime;
                item.modified_last = modifiedlast;
                item.data_value = value;
                item.fmisid = station.fmisid;
                item.producer_id = 1;
                items.push_back(item);
              }
              datatime += Fmi::Hours(6);
            }
            cache.fill(items);
          }
          if (verbose)
            std::cout << "Cache filled\n";
        });

    sleep(1);

    std::thread read_thread(
        [&]()
        {
          if (verbose)
            std::cout << "Reading data\n";
          SmartMet::Engine::Observation::Settings settings;
          settings.starttime = starttime;
          settings.endtime = endtime;
          settings.starttimeGiven = true;
          settings.producer_ids.insert(1);

          SmartMet::Engine::Observation::QueryMapping qmap;
          for (int i = 0; i < measurand_count; i++)
          {
            qmap.sensorNumberToMeasurandIds[i] = std::set<int>{i};
            qmap.measurandIds.push_back(i);
          }

          auto obs = cache.read_observations(stations, settings, stationinfo, groups, qmap);

          read_finished = true;
          REQUIRE(obs.size() > 1000);
          if (verbose)
            std::cout << "Cache read finished\n";
        });

    fill_thread.join();
    read_thread.join();
  }
}
