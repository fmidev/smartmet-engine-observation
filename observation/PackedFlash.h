// Compact lightning strokes for ChunkStore and its snapshots

#pragma once

#include "ChunkStore.h"
#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <tuple>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// Narrowing conversion which never truncates silently
inline std::int16_t to_int16(std::int64_t value)
{
  if (value < std::numeric_limits<std::int16_t>::min() ||
      value > std::numeric_limits<std::int16_t>::max())
    throw std::range_error("Value does not fit a cache row: " + std::to_string(value));
  return static_cast<std::int16_t>(value);
}

struct PackedFlash
{
  double longitude;
  double latitude;
  double ellipse_angle;
  double ellipse_major;
  double ellipse_minor;
  double chi_square;
  double rise_time;
  double ptz_time;
  std::uint32_t data_time;  // stroke_time
  std::uint32_t modified_last;
  std::uint32_t created;
  std::int32_t stroke_time_fraction;
  std::uint32_t flash_id;
  std::int16_t multiplicity;  // these are smallint in the database
  std::int16_t peak_current;
  std::int16_t sensors;
  std::int16_t freedom_degree;
  std::int16_t cloud_indicator;
  std::int16_t angle_indicator;
  std::int16_t signal_indicator;
  std::int16_t timing_indicator;
  std::int16_t stroke_status;
  std::int16_t data_source;  // -1 = NULL
  std::int16_t modified_by;
  std::int16_t reserved[3];  // no hidden padding: rows are compared and saved as bytes
};
static_assert(sizeof(PackedFlash) == 112);

// All strokes are in partition 0
struct FlashTraits
{
  using Row = PackedFlash;
  static constexpr std::uint32_t type_id = 2;

  struct Summary  // bounding box
  {
    double minlon = std::numeric_limits<double>::infinity();
    double minlat = std::numeric_limits<double>::infinity();
    double maxlon = -std::numeric_limits<double>::infinity();
    double maxlat = -std::numeric_limits<double>::infinity();

    void add(const Row& r)
    {
      minlon = std::min(minlon, r.longitude);
      minlat = std::min(minlat, r.latitude);
      maxlon = std::max(maxlon, r.longitude);
      maxlat = std::max(maxlat, r.latitude);
    }
    bool overlaps(double lon1, double lat1, double lon2, double lat2) const
    {
      return minlon <= lon2 && lon1 <= maxlon && minlat <= lat2 && lat1 <= maxlat;
    }
  };

  static auto key(const Row& r)
  {
    return std::make_tuple(r.data_time, r.stroke_time_fraction, r.flash_id);
  }
  static bool removed(const Row& /* row */) { return false; }
};

using FlashStore = ChunkStore<FlashTraits>;

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
