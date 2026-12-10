#include "FlashMemoryCache.h"
#include "Keywords.h"
#include "Settings.h"
#include "Utils.h"
#include <boost/algorithm/string/case_conv.hpp>
#include <macgyver/Exception.h>
#include <macgyver/Geometry.h>
#include <macgyver/LocalDateTime.h>
#include <macgyver/TimeZones.h>
#include <spine/Parameter.h>
#include <spine/Value.h>
#include <algorithm>
#include <list>
#include <locale>
#include <map>
#include <memory>
#include <chrono>
#include <optional>
#include <string>
#include <utility>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
auto lcmp = [](const FlashDataItem& flash, const Fmi::DateTime& t) -> bool
{ return (flash.stroke_time < t); };

auto ucmp = [](const Fmi::DateTime& t, const FlashDataItem& flash) -> bool
{ return (flash.stroke_time > t); };

// For speeding up data retrieval we want to use enum switch instead of string comparisons
enum class FlashParam
{
  None,
  FlashId,
  Longitude,
  Latitude,
  Multiplicity,
  PeakCurrent,
  CloudIndicator,
  AngleIndicator,
  SignalIndicator,
  TimingIndicator,
  StrokeStatus,
  DataSource,
  Sensors,
  FreedomDegree,
  EllipseAngle,
  EllipseMajor,
  EllipseMinor,
  ChiSquare,
  RiseTime,
  PtzTime
};

FlashParam parse_flash_param(const std::string& name)
{
  if (name == "flash_id")
    return FlashParam::FlashId;
  if (name == "longitude")
    return FlashParam::Longitude;
  if (name == "latitude")
    return FlashParam::Latitude;
  if (name == "multiplicity")
    return FlashParam::Multiplicity;
  if (name == "peak_current")
    return FlashParam::PeakCurrent;
  if (name == "cloud_indicator")
    return FlashParam::CloudIndicator;
  if (name == "angle_indicator")
    return FlashParam::AngleIndicator;
  if (name == "signal_indicator")
    return FlashParam::SignalIndicator;
  if (name == "timing_indicator")
    return FlashParam::TimingIndicator;
  if (name == "stroke_status")
    return FlashParam::StrokeStatus;
  if (name == "data_source")
    return FlashParam::DataSource;
  if (name == "sensors")
    return FlashParam::Sensors;
  if (name == "freedom_degree")
    return FlashParam::FreedomDegree;
  if (name == "ellipse_angle")
    return FlashParam::EllipseAngle;
  if (name == "ellipse_major")
    return FlashParam::EllipseMajor;
  if (name == "ellipse_minor")
    return FlashParam::EllipseMinor;
  if (name == "chi_square")
    return FlashParam::ChiSquare;
  if (name == "rise_time")
    return FlashParam::RiseTime;
  if (name == "ptz_time")
    return FlashParam::PtzTime;
  return FlashParam::None;
}

// TODO: we really should convert the strings to an enum for better speed in case where fetching
// thousands of flashes from memory. A single day may have > 100k flashes.

TS::Value get_flash_value(const FlashDataItem& flash, FlashParam param)
{
  switch (param)
  {
    case FlashParam::FlashId:
      return static_cast<int>(flash.flash_id);
    case FlashParam::Longitude:
      return flash.longitude;
    case FlashParam::Latitude:
      return flash.latitude;
    case FlashParam::Multiplicity:
      return flash.multiplicity;
    case FlashParam::PeakCurrent:
      return flash.peak_current;
    case FlashParam::CloudIndicator:
      return flash.cloud_indicator;
    case FlashParam::AngleIndicator:
      return flash.angle_indicator;
    case FlashParam::SignalIndicator:
      return flash.signal_indicator;
    case FlashParam::TimingIndicator:
      return flash.timing_indicator;
    case FlashParam::StrokeStatus:
      return flash.stroke_status;
    case FlashParam::DataSource:
      return flash.data_source;
    case FlashParam::Sensors:
      return flash.sensors;
    case FlashParam::FreedomDegree:
      return flash.freedom_degree;
    case FlashParam::EllipseAngle:
      return flash.ellipse_angle;
    case FlashParam::EllipseMajor:
      return flash.ellipse_major;
    case FlashParam::EllipseMinor:
      return flash.ellipse_minor;
    case FlashParam::ChiSquare:
      return flash.chi_square;
    case FlashParam::RiseTime:
      return flash.rise_time;
    case FlashParam::PtzTime:
      return flash.ptz_time;
    default:
      return {};  // missing value
  }
}

// If there are tagged locations, we must filter flash data based on
// 1) a radius from a point
// 2) a bounding box

using BBoxes = std::list<std::optional<Spine::BoundingBox>>;

bool is_within_search_limits(const FlashDataItem& flash,
                             const Spine::TaggedLocationList& tlocs,
                             const BBoxes& bboxes)
{
  auto bbox_iter = bboxes.begin();

  for (const auto& tloc : tlocs)
  {
    if (tloc.loc->type == Spine::Location::CoordinatePoint)
    {
      if (Fmi::Geometry::GeoDistance(
              tloc.loc->longitude, tloc.loc->latitude, flash.longitude, flash.latitude) >
          tloc.loc->radius * 1000)
        return false;
    }
    else if (tloc.loc->type == Spine::Location::BoundingBox)
    {
      const auto& bbox = **bbox_iter;

      if (flash.longitude < bbox.xMin || flash.longitude > bbox.xMax ||
          flash.latitude < bbox.yMin || flash.latitude > bbox.yMax)
        return false;
    }
    ++bbox_iter;
  }
  return true;
}

// Parse all tagged location bounding boxes once for repeated use in is_within_search_limits loops
BBoxes parse_bboxes(const Spine::TaggedLocationList& tlocs)
{
  BBoxes bboxes;
  for (const auto& tloc : tlocs)
  {
    if (tloc.loc->type == Spine::Location::BoundingBox)
      bboxes.emplace_back(Spine::BoundingBox(tloc.loc->name));
    else
      bboxes.emplace_back(std::nullopt);
  }
  return bboxes;
}

// Settings::boundingBox is a minx/miny/maxx/maxy map. The disk cache filters with it in SQL, so
// the memory cache must do the same or the two caches would return different sets of strokes.

struct SearchBox
{
  double minx = 0;
  double miny = 0;
  double maxx = 0;
  double maxy = 0;

  bool contains(const FlashDataItem& flash) const
  {
    return (flash.longitude >= minx && flash.longitude <= maxx && flash.latitude >= miny &&
            flash.latitude <= maxy);
  }
};

std::optional<SearchBox> parse_bounding_box(const std::map<std::string, double>& bbox)
{
  if (bbox.empty())
    return std::nullopt;

  auto minx = bbox.find("minx");
  auto miny = bbox.find("miny");
  auto maxx = bbox.find("maxx");
  auto maxy = bbox.find("maxy");

  if (minx == bbox.end() || miny == bbox.end() || maxx == bbox.end() || maxy == bbox.end())
    return std::nullopt;

  SearchBox box;
  box.minx = minx->second;
  box.miny = miny->second;
  box.maxx = maxx->second;
  box.maxy = maxy->second;
  return box;
}
}  // namespace

// ----------------------------------------------------------------------
/*!
 * \brief The first generation id of the process
 *
 * Microseconds since the epoch at startup. Generation ids end up in the cache keys and
 * ETags of the callers, which survive restarts (disk caches, browsers) and are shared by
 * backends, so the ids must not restart from 1.
 */
// ----------------------------------------------------------------------

std::uint64_t FlashMemoryCache::initialGeneration()
{
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}

// After the cache has been initialized, we store the time of the
// latest deleted observations instead of the actual last
// observation. For example, there may not be lightning for several days,
// yet the cache should know that the empty state is correct.

Fmi::DateTime FlashMemoryCache::getStartTime() const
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
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::getStartTime failed");
  }
}

std::size_t FlashMemoryCache::fill(const FlashDataItems& flashCacheData) const
{
  try
  {
    // The update is sorted by stroke_time, but be contain duplicates.
    // First we discard the ones whose stroke_time is less than the latest stroke
    // time in the cache, then we skip the ones which are already in the cache

    // Collect new items

    std::vector<std::size_t> new_items;
    std::vector<std::size_t> new_hashes;

    for (std::size_t i = 0; i < flashCacheData.size(); i++)
    {
      const auto& item = flashCacheData[i];

      auto hash = item.hash_value();

      if (itsHashValues.find(hash) == itsHashValues.end())
      {
        new_items.push_back(i);
        new_hashes.push_back(hash);
      }
    }

    if (!new_items.empty())
    {
      // Copy the old data
      auto new_cache = std::make_shared<FlashDataVector>();

      auto old_cache = itsFlashData.load();
      if (old_cache)
        *new_cache = *old_cache;

      auto& flashvector = *new_cache;
#if 0
      // This could be slow if there are originally thousands of flashes even if there is only one update
      
      // Append new data
      for (auto new_item : new_items)
        flashvector.push_back(flashCacheData[new_item]);

      // Sort by stroke_time and flash_id, and remove duplicates
      std::sort(flashvector.begin(), flashvector.end());
      auto last = std::unique(flashvector.begin(), flashvector.end());
      flashvector.erase(last, flashvector.end());
#else
      // This is fast if the updates are smallish, since the full vector is not sorted

      // We must reserve enough capacity first, otherwise push_back may invalidate iterators
      flashvector.reserve(flashvector.size() + new_items.size());

      // Find first position with the smallest updated stroke_time
      const auto& min_time = flashCacheData[new_items[0]];
      auto lower_pos = std::lower_bound(flashvector.begin(), flashvector.end(), min_time);

      // Append new data
      for (auto new_item : new_items)
        flashvector.push_back(flashCacheData[new_item]);

      // Sort only the affected portion with possibly overlapping times
      std::sort(lower_pos, flashvector.end());

      // Remove duplicates only from the affected portion
      auto last = std::unique(lower_pos, flashvector.end());
      flashvector.erase(last, flashvector.end());
#endif

      // Mark them inserted based on hash value
      for (const auto& hash : new_hashes)
        itsHashValues.insert(hash);

      // Record the time range and the bounding box of the new strokes. The log is
      // published after the data: callers take the fingerprint before reading the data
      // (it is part of their cache keys), so the data they read is never older than the
      // fingerprint. The other order would let a reader cache old strokes under the new
      // fingerprint.

      Generation generation;
      generation.id = ++itsLatestGeneration;
      bool first = true;
      for (auto new_item : new_items)
      {
        const auto& flash = flashCacheData[new_item];
        if (first)
        {
          generation.mintime = generation.maxtime = flash.stroke_time;
          generation.minlon = generation.maxlon = flash.longitude;
          generation.minlat = generation.maxlat = flash.latitude;
          first = false;
        }
        else
        {
          generation.mintime = std::min(generation.mintime, flash.stroke_time);
          generation.maxtime = std::max(generation.maxtime, flash.stroke_time);
          generation.minlon = std::min(generation.minlon, flash.longitude);
          generation.maxlon = std::max(generation.maxlon, flash.longitude);
          generation.minlat = std::min(generation.minlat, flash.latitude);
          generation.maxlat = std::max(generation.maxlat, flash.latitude);
        }
      }

      auto new_generations = std::make_shared<Generations>();
      auto old_generations = itsGenerations.load();
      if (old_generations)
        *new_generations = *old_generations;
      new_generations->push_back(generation);

      // Replace old contents, then publish the fingerprint
      itsFlashData.store(new_cache);
      itsGenerations.store(new_generations);
    }

    // Indicate fill has been called once

    auto starttime = itsStartTime.load();
    if (!starttime)
    {
      starttime = std::make_shared<Fmi::DateTime>(Fmi::DateTime::NOT_A_DATE_TIME);
      itsStartTime.store(starttime);
    }

    return new_items.size();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::fill failed");
  }
}

void FlashMemoryCache::clean(const Fmi::DateTime& newstarttime) const
{
  try
  {
    bool must_clean = false;

    auto cache = itsFlashData.load();

    if (cache)
    {
      // Find first position at or after the given start time. The strokes at the start time
      // are kept since the cache is used for requests starting from it.

      auto pos = std::lower_bound(cache->begin(), cache->end(), newstarttime, lcmp);

      must_clean = (pos != cache->begin());

      // Remove elements from the cache by making a new copy of the elements to be kept
      if (must_clean)
      {
        for (auto it = cache->begin(); it != pos; ++it)
          itsHashValues.erase(it->hash_value());

        auto new_cache = std::make_shared<FlashDataVector>(pos, cache->end());
        cache = new_cache;
      }
    }

    // Update new start time for the cache first so no-one can request data before it
    // before the data has been cleaned
    auto starttime = std::make_shared<Fmi::DateTime>(newstarttime);
    itsStartTime.store(starttime);

    // And now a quick atomic update to the data too, if we deleted anything
    if (must_clean)
      itsFlashData.store(cache);

    // Forget the generations whose strokes are all older than the new start time
    auto generations = itsGenerations.load();
    if (generations && !generations->empty() && generations->front().maxtime < newstarttime)
    {
      auto new_generations = std::make_shared<Generations>();
      for (const auto& generation : *generations)
        if (generation.maxtime >= newstarttime)
          new_generations->push_back(generation);
      itsGenerations.store(new_generations);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::clean failed");
  }
}

/**
 * @brief Retrieve flash data
 * @param settings Time interval, bbox etc
 * @parameterMap Parameters to retrieve
 * @timezones Global timezone information
 */

TS::TimeSeriesVectorPtr FlashMemoryCache::getData(const Settings& settings,
                                                  const ParameterMapPtr& parameterMap,
                                                  const Fmi::TimeZones& timezones) const
{
  try
  {
    auto result = Utils::initializeResultVector(settings);

    auto cache = itsFlashData.load();

    // Safety check
    if (!cache)
      return result;

    // Find time interval from the cache data

    auto pos1 = std::lower_bound(cache->begin(), cache->end(), settings.starttime, lcmp);

    // Nothing to do if there is nothing at or after the starttime. Note: pos1 must not be
    // advanced, doing so would silently drop the first stroke of the requested interval.
    if (pos1 == cache->end())
      return result;

    auto pos2 = std::upper_bound(cache->begin(), cache->end(), settings.endtime, ucmp);

    // pos1...pos2 is now the inclusive range to be checked against other search conditions

    // Collect normalized parameter names
    std::vector<std::string> column_names;
    for (const Spine::Parameter& p : settings.parameters)
    {
      std::string name = p.name();
      boost::to_lower(name, std::locale::classic());
      if (!Utils::not_special(p))
        column_names.push_back(name);
      else
      {
        std::string pname = parameterMap->getParameter(name, FLASH_PRODUCER);
        if (!pname.empty())
        {
          boost::to_lower(pname, std::locale::classic());
          column_names.push_back(pname);
        }
      }
    }

    // Collect parameter enums
    std::vector<FlashParam> column_params;
    column_params.reserve(column_names.size());
    for (const auto& name : column_names)
      column_params.push_back(parse_flash_param(name));

    // Collect the results
    auto localtz = timezones.time_zone_from_string(settings.timezone);

    // Parse the bboxes only once instead of inside the below loop for every flash
    const auto bboxes = parse_bboxes(settings.taggedLocations);

    // The bounding box is used by the disk cache SQL, so it must be honoured here too
    const auto searchbox = parse_bounding_box(settings.boundingBox);

    // Consecutive strokes usually share the stroke time, so cache the conversion
    Fmi::DateTime last_stroke_time{Fmi::DateTime::NOT_A_DATE_TIME};
    Fmi::LocalDateTime localtime;

    for (auto pos = pos1; pos < pos2; ++pos)
    {
      const auto& flash = *pos;

      if (searchbox && !searchbox->contains(flash))
        continue;

      if (!is_within_search_limits(flash, settings.taggedLocations, bboxes))
        continue;

      // Append to output

      if (flash.stroke_time != last_stroke_time)
      {
        last_stroke_time = flash.stroke_time;
        localtime = Fmi::LocalDateTime(flash.stroke_time, localtz);
      }

      for (std::size_t i = 0; i < column_params.size(); i++)
      {
        auto val = get_flash_value(flash, column_params[i]);

        result->at(i).emplace_back(TS::TimedValue(localtime, val));
      }
    }

    return result;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::getData failed");
  }
}

FlashCounts FlashMemoryCache::getFlashCount(const Fmi::DateTime& starttime,
                                            const Fmi::DateTime& endtime,
                                            const Spine::TaggedLocationList& locations) const
{
  try
  {
    FlashCounts result;

    auto cache = itsFlashData.load();

    // Safety check
    if (!cache)
      return result;

    // Find time interval from the cache data

    auto pos1 = std::lower_bound(cache->begin(), cache->end(), starttime, lcmp);

    // Nothing to do if there is nothing at or after the starttime. Note: pos1 must not be
    // advanced, doing so would silently drop the first stroke of the requested interval.
    if (pos1 == cache->end())
      return result;

    auto pos2 = std::upper_bound(cache->begin(), cache->end(), endtime, ucmp);

    // pos1...pos2 is now the inclusive range to be checked against other search conditions

    // Parse the bboxes only once instead of inside the below loop for every flash
    const auto bboxes = parse_bboxes(locations);

    for (auto pos = pos1; pos < pos2; ++pos)
    {
      const auto& flash = *pos;

      if (!is_within_search_limits(flash, locations, bboxes))
        continue;

      if (flash.multiplicity > 0)
        result.flashcount++;
      else if (flash.multiplicity == 0)
        result.strokecount++;
      if (flash.cloud_indicator == 1)
        result.iccount++;
    }

    return result;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::getFlashCount failed");
  }
}

std::optional<std::uint64_t> FlashMemoryCache::latestGeneration(const Fmi::DateTime& starttime,
                                                              const Fmi::DateTime& endtime,
                                                              double minlon,
                                                              double minlat,
                                                              double maxlon,
                                                              double maxlat) const
{
  try
  {
    // The cache cannot answer for a window starting before it
    auto cachestart = itsStartTime.load();
    if (!cachestart || cachestart->is_not_a_date_time() || starttime < *cachestart)
      return std::nullopt;

    auto generations = itsGenerations.load();
    if (!generations)
      return 0;

    // Newest first. Closed interval overlap and inclusive bbox edges, like the data queries.
    for (auto it = generations->rbegin(); it != generations->rend(); ++it)
    {
      if (it->mintime <= endtime && it->maxtime >= starttime && it->minlon <= maxlon &&
          it->maxlon >= minlon && it->minlat <= maxlat && it->maxlat >= minlat)
        return it->id;
    }
    return 0;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "FlashMemoryCache::latestGeneration failed");
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
