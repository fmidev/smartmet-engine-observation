#include "FlashChunkCache.h"
#include "FlashParam.h"
#include "Keywords.h"
#include "Settings.h"
#include <boost/algorithm/string/case_conv.hpp>
#include <macgyver/Exception.h>
#include <macgyver/Geometry.h>
#include <macgyver/LocalDateTime.h>
#include <macgyver/StringConversion.h>
#include <macgyver/TimeZones.h>
#include <spine/Parameter.h>
#include <spine/Value.h>
#include <timeseries/RequestLimits.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <locale>
#include <map>
#include <set>
#include <utility>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace
{
constexpr std::uint32_t chunk_length = 24 * 3600;
const std::vector<std::int32_t> all_strokes{0};  // there is only one partition

PackedFlash pack(const FlashDataItem& item)
{
  PackedFlash f{};
  f.longitude = item.longitude;
  f.latitude = item.latitude;
  f.ellipse_angle = item.ellipse_angle;
  f.ellipse_major = item.ellipse_major;
  f.ellipse_minor = item.ellipse_minor;
  f.chi_square = item.chi_square;
  f.rise_time = item.rise_time;
  f.ptz_time = item.ptz_time;
  f.data_time = to_store_time(item.stroke_time);
  f.modified_last = to_store_time(item.modified_last);
  f.created = to_store_time(item.created);
  f.stroke_time_fraction = item.stroke_time_fraction;
  f.flash_id = item.flash_id;
  f.multiplicity = to_int16(item.multiplicity);
  f.peak_current = to_int16(item.peak_current);
  f.sensors = to_int16(item.sensors);
  f.freedom_degree = to_int16(item.freedom_degree);
  f.cloud_indicator = to_int16(item.cloud_indicator);
  f.angle_indicator = to_int16(item.angle_indicator);
  f.signal_indicator = to_int16(item.signal_indicator);
  f.timing_indicator = to_int16(item.timing_indicator);
  f.stroke_status = to_int16(item.stroke_status);
  f.data_source = to_int16(item.data_source);
  f.modified_by = to_int16(item.modified_by);
  return f;
}

TS::Value get_value(const PackedFlash& flash, FlashParam param)
{
  switch (param)
  {
    // As in the database caches: epoch seconds
    case FlashParam::StrokeTime:
      return static_cast<int>(flash.data_time);
    case FlashParam::StrokeTimeFraction:
      return flash.stroke_time_fraction;
    case FlashParam::Created:
      return static_cast<int>(flash.created);
    case FlashParam::ModifiedLast:
      return static_cast<int>(flash.modified_last);
    default:
      return get_flash_value(flash, param);
  }
}

// The location conditions of a query. A stroke must satisfy all of them.
class SearchArea
{
 public:
  explicit SearchArea(const Spine::TaggedLocationList& locations, bool use_boxes = true)
  {
    for (const auto& tloc : locations)
    {
      if (tloc.loc->type == Spine::Location::CoordinatePoint)
        addCircle(tloc.loc->longitude, tloc.loc->latitude, tloc.loc->radius);
      else if (tloc.loc->type == Spine::Location::BoundingBox && use_boxes)
      {
        const Spine::BoundingBox bbox(tloc.loc->name);
        itsBoxes.push_back({bbox.xMin, bbox.yMin, bbox.xMax, bbox.yMax});
      }
    }
  }

  void addBox(double minlon, double minlat, double maxlon, double maxlat)
  {
    itsBoxes.push_back({minlon, minlat, maxlon, maxlat});
  }

  // Can a chunk have strokes in the area?
  bool overlaps(const FlashTraits::Summary& chunk) const
  {
    return std::all_of(itsBoxes.begin(),
                       itsBoxes.end(),
                       [&](const Box& b)
                       { return chunk.overlaps(b.minlon, b.minlat, b.maxlon, b.maxlat); });
  }

  bool contains(const PackedFlash& f) const
  {
    for (const auto& b : itsBoxes)
      if (f.longitude < b.minlon || f.longitude > b.maxlon || f.latitude < b.minlat ||
          f.latitude > b.maxlat)
        return false;
    for (const auto& c : itsCircles)
      if (Fmi::Geometry::GeoDistance(c.lon, c.lat, f.longitude, f.latitude) > c.radius * 1000)
        return false;
    return true;
  }

 private:
  struct Box
  {
    double minlon;
    double minlat;
    double maxlon;
    double maxlat;
  };
  struct Circle
  {
    double lon;
    double lat;
    double radius;  // km
  };

  void addCircle(double lon, double lat, double radius)
  {
    itsCircles.push_back({lon, lat, radius});

    // The distances are slow to calculate, so use also a box which is surely large enough,
    // unless the circle is near a pole or the 180th meridian. One degree is over 111 km.
    const double dlat = radius / 110;
    const double maxlat = std::abs(lat) + dlat;
    if (!(maxlat < 89))
      return;
    const double dlon = dlat / std::cos(maxlat * M_PI / 180);
    if (lon - dlon > -180 && lon + dlon < 180)
      addBox(lon - dlon, lat - dlat, lon + dlon, lat + dlat);
  }

  std::vector<Box> itsBoxes;
  std::vector<Circle> itsCircles;
};

// The same rule as in the SQL queries: the bounding box setting replaces the box locations
SearchArea search_area(const Settings& settings)
{
  const auto& bbox = settings.boundingBox;
  SearchArea area(settings.taggedLocations, bbox.empty());
  if (!bbox.empty())
    area.addBox(bbox.at("minx"), bbox.at("miny"), bbox.at("maxx"), bbox.at("maxy"));
  return area;
}

// Requested parameters with their positions in the result. Unknown parameters are left without
// data.
std::vector<std::pair<std::size_t, FlashParam>> result_columns(const Settings& settings,
                                                               const ParameterMap& parameterMap)
{
  std::vector<std::pair<std::size_t, FlashParam>> columns;
  for (std::size_t i = 0; i < settings.parameters.size(); i++)
  {
    std::string name = settings.parameters[i].name();
    boost::to_lower(name, std::locale::classic());
    if (Utils::not_special(settings.parameters[i]))
    {
      name = parameterMap.getParameter(name, FLASH_PRODUCER);
      if (name.empty())
        continue;
      boost::to_lower(name, std::locale::classic());
    }
    columns.emplace_back(i, parse_flash_param(name));
  }
  return columns;
}

// Counts what the request limits need. The sets are slow with tens of thousands of strokes, so
// they are used only if the limits are.
class LimitChecker
{
 public:
  LimitChecker(const TS::RequestLimits& limits, std::size_t columns)
      : itsLimits(limits), itsColumns(columns)
  {
  }

  void add(const PackedFlash& flash)
  {
    if (itsLimits.maxelements > 0)
    {
      itsElements += itsColumns;
      check_request_limit(itsLimits, itsElements, TS::RequestLimitMember::ELEMENTS);
    }
    if (itsLimits.maxlocations > 0)
    {
      itsLocations.emplace(flash.longitude, flash.latitude);
      check_request_limit(itsLimits, itsLocations.size(), TS::RequestLimitMember::LOCATIONS);
    }
    if (itsLimits.maxtimes > 0)
    {
      itsTimes.insert(flash.data_time);
      check_request_limit(itsLimits, itsTimes.size(), TS::RequestLimitMember::TIMESTEPS);
    }
  }

 private:
  const TS::RequestLimits& itsLimits;
  std::size_t itsColumns;
  std::size_t itsElements = 0;
  std::set<std::pair<double, double>> itsLocations;
  std::set<std::uint32_t> itsTimes;
};

// Generation ids end up in the cache keys and ETags of the callers, which survive restarts and are
// shared by backends, so the ids must not start from the same value again
std::uint64_t initial_generation()
{
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}
}  // namespace

void FlashChunkCache::Generation::add(const PackedFlash& stroke)
{
  mintime = std::min(mintime, stroke.data_time);
  maxtime = std::max(maxtime, stroke.data_time);
  box.add(stroke);
}

void FlashChunkCache::Generation::add(const Generation& other)
{
  id = std::max(id, other.id);
  mintime = std::min(mintime, other.mintime);
  maxtime = std::max(maxtime, other.maxtime);
  box.minlon = std::min(box.minlon, other.box.minlon);
  box.minlat = std::min(box.minlat, other.box.minlat);
  box.maxlon = std::max(box.maxlon, other.box.maxlon);
  box.maxlat = std::max(box.maxlat, other.box.maxlat);
}

FlashChunkCache::FlashChunkCache()
    : itsStore(chunk_length, "flash_data"), itsLatestGeneration(initial_generation())
{
}

void FlashChunkCache::openSnapshot(const std::string& directory, bool quiet)
{
  itsStore.openSnapshot(directory, quiet);

  Generations generations;
  const auto state = itsStore.state();
  for (const auto& partition : state->partitions)
    for (const auto& chunk : *partition.second)
      if (!chunk->rows.empty())
        generations.push_back({itsLatestGeneration,
                               chunk->bucket,
                               chunk->rows.front().data_time,
                               chunk->rows.back().data_time,
                               chunk->summary});
  itsGenerations.store(std::make_shared<Generations>(std::move(generations)));
}

std::size_t FlashChunkCache::fill(const FlashDataItems& strokes)
{
  try
  {
    std::lock_guard<std::mutex> lock(itsWriteMutex);

    std::vector<FlashStore::Item> items;
    items.reserve(strokes.size());
    std::optional<std::uint32_t> mark;
    for (const auto& stroke : strokes)
    {
      mark = std::max(mark.value_or(0), to_store_time(stroke.modified_last));
      try
      {
        items.push_back({0, pack(stroke)});
      }
      catch (const std::range_error& e)
      {
        // One bad stroke must not stop the updates
        itsStore.log(
            "stroke ignored, flash_id " + Fmi::to_string(stroke.flash_id) + ": " + e.what(), false);
      }
    }

    // Everything was read if some data was missing, see PersistentStore::latestModifiedTime
    const bool complete = mark && !itsStore.missing().empty();

    std::map<std::uint32_t, Generation> changes;
    const auto id = itsLatestGeneration + 1;
    const auto add_change = [&](const PackedFlash& stroke)
    {
      const auto bucket = stroke.data_time / chunk_length;
      const Generation empty{id, bucket, stroke.data_time, stroke.data_time, {}};
      changes.insert({bucket, empty}).first->second.add(stroke);
    };
    const auto stats = itsStore.fill(std::move(items), mark, add_change);
    if (complete)
      itsStore.complete(0, max_store_time);

    // Published after the data: the callers take the generation before reading the data, so the
    // data they get is never older than the generation. The other order would let them cache old
    // strokes with the new generation.
    if (!changes.empty())
    {
      itsLatestGeneration = id;
      Generations list;
      for (const auto& change : changes)
        list.push_back(change.second);
      addGenerations(list);
    }
    return stats.changed_rows;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Filling the lightning cache failed!");
  }
}

void FlashChunkCache::clean(const Fmi::DateTime& newstarttime)
{
  try
  {
    std::lock_guard<std::mutex> lock(itsWriteMutex);
    const auto limit = to_store_time(newstarttime);
    itsStore.clean(limit);
    cleanGenerations(limit);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Cleaning the lightning cache failed!");
  }
}

void FlashChunkCache::addGenerations(const Generations& changes)
{
  auto next = std::make_shared<Generations>();
  const auto current = itsGenerations.load();
  if (current)
    *next = *current;
  next->insert(next->end(), changes.begin(), changes.end());
  itsGenerations.store(next);
}

// Forget the expired generations. Only the latest two days have an entry for each update, the older
// ones have one for each day, or a year of updates would be too long a list to search. Combining
// may change the generation of an area once without a reason, but never hides a change.
void FlashChunkCache::cleanGenerations(std::uint32_t limit)
{
  const auto current = itsGenerations.load();
  if (!current || current->empty())
    return;

  std::uint32_t latest = 0;
  for (const auto& generation : *current)
    latest = std::max(latest, generation.bucket);

  auto next = std::make_shared<Generations>();
  std::map<std::uint32_t, Generation> days;
  for (const auto& generation : *current)
  {
    if (generation.maxtime < limit)
      continue;
    if (generation.bucket + 1 >= latest)
      next->push_back(generation);
    else
    {
      const auto pos = days.insert({generation.bucket, generation});
      if (!pos.second)
        pos.first->second.add(generation);
    }
  }
  for (const auto& day : days)
    next->push_back(day.second);
  if (next->size() != current->size())
    itsGenerations.store(next);
}

TS::TimeSeriesVectorPtr FlashChunkCache::getData(const Settings& settings,
                                                 const ParameterMapPtr& parameterMap,
                                                 const Fmi::TimeZones& timezones) const
{
  try
  {
    auto result = Utils::initializeResultVector(settings);
    const auto columns = result_columns(settings, *parameterMap);
    const auto area = search_area(settings);
    const auto localtz = timezones.time_zone_from_string(settings.timezone);
    LimitChecker limits(settings.requestLimits, result->size());

    // Consecutive strokes usually have the same time
    std::optional<std::uint32_t> last_time;
    Fmi::LocalDateTime localtime;

    itsStore.read(
        all_strokes,
        to_store_time(settings.starttime),
        to_store_time(settings.endtime),
        [&](std::int32_t /* partition */, const PackedFlash& flash)
        {
          if (!area.contains(flash))
            return;
          if (last_time != flash.data_time)
          {
            last_time = flash.data_time;
            localtime = Fmi::LocalDateTime(from_store_time(flash.data_time), localtz);
          }
          for (const auto& column : columns)
            (*result)[column.first].emplace_back(
                TS::TimedValue(localtime, get_value(flash, column.second)));
          limits.add(flash);
        },
        [&](const FlashTraits::Summary& chunk) { return area.overlaps(chunk); });

    return result;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting data from the lightning cache failed!");
  }
}

FlashCounts FlashChunkCache::getFlashCount(const Fmi::DateTime& starttime,
                                           const Fmi::DateTime& endtime,
                                           const Spine::TaggedLocationList& locations) const
{
  try
  {
    FlashCounts counts;
    const SearchArea area(locations);
    itsStore.read(
        all_strokes,
        to_store_time(starttime),
        to_store_time(endtime),
        [&](std::int32_t /* partition */, const PackedFlash& flash)
        {
          if (!area.contains(flash))
            return;
          if (flash.multiplicity > 0)
            counts.flashcount++;
          else if (flash.multiplicity == 0)
            counts.strokecount++;
          if (flash.cloud_indicator == 1)
            counts.iccount++;
        },
        [&](const FlashTraits::Summary& chunk) { return area.overlaps(chunk); });
    return counts;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting flash counts from the lightning cache failed!");
  }
}

std::optional<std::uint64_t> FlashChunkCache::latestGeneration(const Fmi::DateTime& starttime,
                                                               const Fmi::DateTime& endtime,
                                                               double minlon,
                                                               double minlat,
                                                               double maxlon,
                                                               double maxlat) const
{
  try
  {
    if (!available(starttime, endtime))
      return std::nullopt;

    std::uint64_t latest = 0;
    const auto t1 = to_store_time(starttime);
    const auto t2 = to_store_time(endtime);
    const auto generations = itsGenerations.load();
    if (generations)
      for (const auto& generation : *generations)
        if (generation.id > latest && generation.mintime <= t2 && generation.maxtime >= t1 &&
            generation.box.overlaps(minlon, minlat, maxlon, maxlat))
          latest = generation.id;
    return latest;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting the generation of the lightning cache failed!");
  }
}

int FlashChunkCache::maxFlashId() const
{
  std::uint32_t id = 0;
  itsStore.read(all_strokes,
                0,
                max_store_time,
                [&id](std::int32_t /* partition */, const PackedFlash& flash)
                { id = std::max(id, flash.flash_id); });
  return static_cast<int>(id);
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
