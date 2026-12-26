#include "ObservationMemoryCache.h"
#include "QueryMapping.h"
#include "Settings.h"
#include "StationInfo.h"
#include <macgyver/AsyncTask.h>
#include <macgyver/Exception.h>
#include <timeseries/DataFilter.h>
#include <algorithm>
#include <memory>
#include <utility>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{

void addStationItems(DataItems &newobs,
                     const DataItems &cacheData,
                     const std::vector<std::size_t> &new_items,
                     std::size_t i, std::size_t j)
{
  for (std::size_t k = i; k < j; k++)
    newobs.push_back(cacheData[new_items[k]]);
}

bool isSensorOK(const DataItem &obs, const std::set<int> &valid_sensors)
{
  if (obs.measurand_no == 0 || obs.measurand_no == 1)
    return valid_sensors.empty() || valid_sensors.count(-1) ||
           valid_sensors.count(obs.sensor_no);
  return valid_sensors.count(obs.sensor_no) > 0;
}

bool shouldIncludeObservation(const DataItem &obs,
                               const Settings &settings,
                               const QueryMapping &qmap,
                               const std::set<int> &valid_sensors)
{
  if (std::find(qmap.measurandIds.begin(), qmap.measurandIds.end(), obs.measurand_id) ==
      qmap.measurandIds.end())
    return false;
  if (!isSensorOK(obs, valid_sensors))
    return false;
  if (!settings.dataFilter.valueOK("data_quality", obs.data_quality))
    return false;
  if (!settings.producer_ids.empty() &&
      settings.producer_ids.find(obs.producer_id) == settings.producer_ids.end())
    return false;
  return true;
}

}  // anonymous namespace

ObservationMemoryCache::~ObservationMemoryCache()
{
  for (const auto& item : *itsObservations.load())
  {
    delete item.second;
  }
}

// After the cache has been initialized, we store the time of the
// latest deleted observations instead of the actual last
// observation.

Fmi::DateTime ObservationMemoryCache::getStartTime() const
{
  try
  {
    auto t = itsStartTime.load();
    if (t)
      return *t;

    return {Fmi::DateTime::NOT_A_DATE_TIME};
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "ObservationMemoryCache::getStartTime failed");
  }
}

// Add new observations to the cache.
//
// In principle, if a new station appears, we must update the master shared_ptr to all the
// observations. Otherwise we need only update one station at a time and keep the master
// shared_ptr valid.
//
// However, the logic needed to keep track if there are any new stations is overly complex
// when compared to simply copying the std::map of station numbers to shared pointers of
// data (usually of the order of 1000). Copying the map is safe, since no other writer
// is assumed to be active.
//
// Hence we always copy the initial map with its shared pointers. If some station
// is updated, we do not need to update the shared pointer atomically, it is a
// new shared pointer whose update does not update the older observations.
// Updating the shared pointer to all observations finally updates all reader
// views of the data which are not then active. The views active at the moment
// of the update will still see the old data in the previous shared_ptr, since
// they loaded it atomically. We do not modify the shared data either, so it
// stays valid for all the readers.

std::size_t ObservationMemoryCache::fill(const DataItems& cacheData) const
{
  try
  {
    // The update is normally sorted by fmisid and time, but can contain duplicates.
    // We discard all observations currently in the cache based on the hash value.
    // If some observation has changed, its hash value has changed, and it will
    // pass into the modification phase.
    // Collect all observations not currently in the cache.

    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;

    for (std::size_t i = 0; i < cacheData.size(); i++)
    {
      const auto& item = cacheData[i];

      auto hash = item.hash_value();

      if (itsHashValues.find(hash) == itsHashValues.end())
      {
        new_items.push_back(i);
        new_hashes.push_back(hash);
      }
    }

    // Create a new cache only if there are updates

    if (!new_items.empty())
    {
      // Each station is copied and sorted once per group of its observations, so unordered
      // observations must be grouped by station first. Otherwise nearly every observation of a
      // large update would copy and sort all the data of its station, which takes hours.
      const auto by_station = [&cacheData](std::size_t a, std::size_t b)
      { return cacheData[a].fmisid < cacheData[b].fmisid; };
      if (!std::is_sorted(new_items.begin(), new_items.end(), by_station))
        std::stable_sort(new_items.begin(), new_items.end(), by_station);

      // Make a new cache
      auto new_cache = std::make_shared<Observations>();

      // Copy pointers to existing observations if there are any
      auto old_cache = itsObservations.load();
      if (old_cache)
        *new_cache = *old_cache;

      // The shared_ptrs now point to the original observations. If we reset
      // the data, we do not disturb readers reading the original data, since these
      // shared_ptrs are our own, and we a free to reset them.

      // Add the new data to our own copy
      auto& observations = *new_cache;

      for (std::size_t i = 0; i < new_items.size();)
      {
        Fmi::AsyncTask::interruption_point();

        const auto& data = cacheData[new_items[i]];

        // Seek the end of the update for this station
        auto fmisid = data.fmisid;

        std::size_t j = i + 1;
        for (; j < new_items.size(); j++)
          if (fmisid != cacheData[new_items[j]].fmisid)
            break;

        // Copy old station observations, or create a new shared empty vector

        auto pos = observations.find(fmisid);
        if (pos == observations.end())
        {
          auto items = std::make_shared<DataItems>();
          pos = observations
                    .insert(std::make_pair(fmisid, new Fmi::AtomicSharedPtr<DataItems>(items)))
                    .first;
        }

        // Shorthand alias for the shared station observations to make code more readable
        auto shared_obs = pos->second->load();

        // Copy all old observations
        auto newobs = std::make_shared<DataItems>(*shared_obs);

#if 0        
        auto newdata_start = newobs->end();
#endif

        // Indices i...j-1 have the same fmisid
        addStationItems(*newobs, cacheData, new_items, i, j);

        // Sort the data based on time

        // The two segments are already sorted. However, on RHEL7 the inplace_merge does not
        // produce a sorted container. Could not find a bug by searching the net, but most
        // definitely it does not work as expected.

#if 0
        std::inplace_merge(newobs->begin(), newdata_start, newobs->end(), cmp);
#else
        std::sort(newobs->begin(), newobs->end());
#endif
        // Remove modified observations
        auto last = std::unique(newobs->begin(), newobs->end());
        newobs->erase(last, newobs->end());

        // Values updated to 9999 have been marked missing, and are removed as in the SpatiaLite
        // cache. This must be done only after they have replaced the old values.
        newobs->erase(std::remove_if(newobs->begin(),
                                     newobs->end(),
                                     [](const DataItem &obs) { return obs.data_value == 9999; }),
                      newobs->end());

        // And store the new station data back to the atomic_shared_ptr
        pos->second->store(newobs);

        // Move on to the next station
        i = j;
      }

      // Mark them inserted based on hash value
      for (const auto& hash : new_hashes)
        itsHashValues.insert(hash);

      // Replace old contents

      itsObservations.store(new_cache);
    }

    // Indicate fill has been called once

    auto starttime = itsStartTime.load();
    if (!starttime)
    {
      // We intentionally store a not_a_date_time, and let the cache cleaner determine
      // what the oldest observation in the cache is.
      starttime = std::make_shared<Fmi::DateTime>(Fmi::DateTime::NOT_A_DATE_TIME);
      itsStartTime.store(starttime);
    }

    return new_items.size();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "ObservationMemoryCache::fill failed");
  }
}

// Clean the cache from old observations. Only atomics can be used, no locks.
// No new stations are inserted into the shared map, we only need to update
// each station data atomically, not the master map of stations. We do not
// bother removing stations from the map which have stopped observations,
// this is only a RAM cache which will be created afresh at restart anyway.

void ObservationMemoryCache::clean(const Fmi::DateTime& newstarttime) const
{
  try
  {
    auto old_cache = itsObservations.load();
    if (!old_cache)
      return;

    // Update new start time for the cache first so no-one can request data before it
    // while the data is being cleaned
    auto starttime = std::make_shared<Fmi::DateTime>(newstarttime);
    itsStartTime.store(starttime);

    // Make a new cache
    auto new_cache = std::make_shared<Observations>();

    // Copy pointers to existing observations if there are any
    *new_cache = *old_cache;

    for (auto& fmisid_obsdata : *new_cache)
    {
      auto obsdata_ptr = fmisid_obsdata.second->load();
      auto& obsdata = *obsdata_ptr;

      // Erase from hash tables all too old observations for this station
      auto it = obsdata.begin();
      for (; it != obsdata.end(); ++it)
      {
        if (it->data_time >= newstarttime)
          break;
        itsHashValues.erase(it->hash_value());
      }
      // Then make a new copy of the remaining data if any deletions were made

      if (it != obsdata.begin())
      {
        // Make a new copy of the data
        auto new_obsdata = std::make_shared<DataItems>(it, obsdata.end());

        fmisid_obsdata.second->store(new_obsdata);
      }
    }

    itsObservations.store(new_cache);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "ObservationMemoryCache::clean failed");
  }
}

// Read observations from the cache. Each shared part must be loaded atomically
// to be safe in case write/clean is in progress.

LocationDataItems ObservationMemoryCache::read_observations(
    const Spine::Stations& stations,
    const Settings& settings,
    const StationInfo& stationInfo,
    const std::set<std::string>& stationgroup_codes,
    const QueryMapping& qmap) const
{
  try
  {
    LocationDataItems ret;

    auto cache = itsObservations.load();

    if (!cache)
      return ret;

    // 1. loop over stations
    // 2. find desired time interval
    // 3. extract wanted measurand_id's
    // 4. attach latitude, longitude and elevation for each fmisid

    // Valid_sensors, -1 is marker of default sensor
    std::set<int> valid_sensors;
    for (const auto& item : qmap.sensorNumberToMeasurandIds)
      valid_sensors.insert(item.first);

    for (const auto& station : stations)
    {
      // Accept station only if group condition is satisfied
      if (!stationInfo.belongsToGroup(station.fmisid, stationgroup_codes))
        continue;

      // Find station specific data
      const auto& pos = cache->find(station.fmisid);
      if (pos == cache->end())
        continue;

      // Safe shared copy of the station observations right at this moment
      auto obsdata = pos->second->load();

      // Find first position >= than the given start time

      auto cmp = [](const DataItem& obs, const Fmi::DateTime& t) -> bool
      { return (obs.data_time < t); };

      auto obs = std::lower_bound(obsdata->begin(), obsdata->end(), settings.starttime, cmp);

      // Skip station if there is no data in the interval starttime...endtime
      if (obs == obsdata->end())
        continue;

      // Establish station coordinates

      const auto longitude = station.longitude;  // not requestedLon!
      const auto latitude = station.latitude;    // not requestedLat!
      const auto elevation = station.elevation;
      const auto stationtype = station.type;

      // Extract wanted parameters.

      for (; obs < obsdata->end(); ++obs)
      {
        // Done if reached desired endtime
        if (obs->data_time > settings.endtime)
          break;

        // Skip unwanted parameters similarly to SpatiaLite.cpp read_observations
        // Check sensor number and data_quality condition. The checks should be
        // ordered based on which skips unwanted data the fastest

        if (!shouldIncludeObservation(*obs, settings, qmap, valid_sensors))
          continue;

        // Construct LocationDataItem from the DataItem

        ret.emplace_back(LocationDataItem{*obs, longitude, latitude, elevation, stationtype});
      }
    }

    return ret;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
