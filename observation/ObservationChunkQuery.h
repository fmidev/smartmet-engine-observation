#pragma once

#include "DBQueryUtils.h"
#include "PackedObservation.h"
#include <functional>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// Answers requests from the memory cache with the same rules as SpatiaLite

class ObservationChunkQuery : public DBQueryUtils
{
 public:
  ObservationChunkQuery(const ParameterMapPtr& parameterMap, AdditionalTimestepOption option);

  // observation_data
  TS::TimeSeriesVectorPtr getObservationData(
      const ObservationStore& store,
      const Spine::Stations& stations,
      const Settings& settings,
      const StationInfo& stationInfo,
      const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
      const Fmi::TimeZones& timezones) const;

  // weather_data_qc
  TS::TimeSeriesVectorPtr getWeatherDataQCData(
      const ObservationStore& store,
      const Spine::Stations& stations,
      const Settings& settings,
      const StationInfo& stationInfo,
      const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
      const Fmi::TimeZones& timezones) const;

 private:
  using RowFilter = std::function<bool(const PackedObservation&)>;

  static LocationDataItems read(const ObservationStore& store,
                                const std::vector<std::int32_t>& fmisids,
                                const Settings& settings,
                                const StationInfo& stationInfo,
                                const std::vector<int>& measurands,
                                const RowFilter& accept);
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
