// Compact observations for ChunkStore and its snapshots

#pragma once

#include "ChunkStore.h"
#include <cstdint>
#include <tuple>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// The databases use this value when a value is to be removed
constexpr double removed_value = 9999;

struct PackedObservation
{
  double value;  // NaN = NULL
  std::uint32_t data_time;
  std::uint32_t modified_last;
  std::int32_t measurand_id;
  std::int32_t producer_id;
  std::int16_t sensor_no;
  std::int16_t measurand_no;
  std::int16_t data_quality;
  std::int16_t data_source;  // -1 = NULL
};
static_assert(sizeof(PackedObservation) == 32);

// The partitions are the stations (fmisid)
struct ObservationTraits
{
  using Row = PackedObservation;
  static constexpr std::uint32_t type_id = 1;

  struct Summary
  {
    void add(const Row& /* row */) {}
  };

  // As the primary key of the SQLite tables
  static auto key(const Row& r)
  {
    return std::make_tuple(r.data_time, r.measurand_id, r.producer_id, r.measurand_no, r.sensor_no);
  }
  static bool removed(const Row& r) { return r.value == removed_value; }
};

using ObservationStore = ChunkStore<ObservationTraits>;

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
