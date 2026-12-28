#pragma once

#include "LocationDataItem.h"
#include "ParameterMap.h"
#include "QueryMapping.h"
#include <macgyver/LocalDateTime.h>
#include <spine/Station.h>
#include <timeseries/TimeSeries.h>
#include <timeseries/TimeSeriesGeneratorOptions.h>
#include <timeseries/TimeSeriesInclude.h>
#include <map>
#include <set>
#include <string>

namespace Fmi
{
class TimeZones;
}  // namespace Fmi
namespace SmartMet::Engine::Observation
{
class Settings;
class StationInfo;
}  // namespace SmartMet::Engine::Observation
namespace SmartMet::Spine
{
class Parameter;
}  // namespace SmartMet::Spine
namespace SmartMet::TimeSeries
{
struct RequestLimits;
}  // namespace SmartMet::TimeSeries

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
using StationMap = std::map<int, Spine::Station>;
using TimestepsByFMISID = std::map<int, std::set<Fmi::LocalDateTime>>;
enum class AdditionalTimestepOption
{
  JustRequestedTimesteps,    // wms,wfs
  RequestedAndDataTimesteps  // timeseries
};

class DBQueryUtils
{
 public:
  virtual ~DBQueryUtils() = default;
  explicit DBQueryUtils(const ParameterMapPtr &pm) : itsParameterMap(pm) {}

  // If timesteps requested, timeseries must have all requested and data timesteps (because of
  // aggregation) but wms, wfs must have only requested timesteps
  void setAdditionalTimestepOption(AdditionalTimestepOption opt);

  const ParameterMapPtr &getParameterMap() const { return itsParameterMap; }

  void setDebug(bool state) { itsDebug = state; }
  bool getDebug() const { return itsDebug; }

 protected:
  virtual QueryMapping buildQueryMapping(const Settings &settings,
                                         const std::string &stationtype,
                                         bool isWeatherDataQCTable) const;

  virtual TimestepsByFMISID getValidTimeSteps(
      const Settings &settings,
      const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
      const Fmi::TimeZones &timezones,
      std::map<int, TS::TimeSeriesVectorPtr> &fmisid_results) const;

  virtual StationMap mapQueryStations(const Spine::Stations &stations,
                                      const std::set<int> &observed_fmisids) const;

  // Build list of allowed stations
  virtual std::set<int> buildStationList(const Spine::Stations &stations,
                                         const std::set<std::string> &stationgroup_codes,
                                         const StationInfo &stationInfo,
                                         const TS::RequestLimits &requestLimits) const;

  // Optimized path: builds the time series directly from LocationDataItems without
  // constructing intermediate StationTimedMeasurandData maps (avoids expensive
  // std::map<Fmi::LocalDateTime,...> insertions and per-observation string map lookups).
  // Set isWeatherDataQCTable=true for the QC data path (different default-sensor logic,
  // data_quality stored as None when 0, data_source always None, no lon/lat/elev in group).
  TS::TimeSeriesVectorPtr buildTimeSeriesFromObservations(
      const LocationDataItems &observations,
      const Settings &settings,
      const std::string &stationtype,
      const StationMap &fmisid_to_station,
      const QueryMapping &qmap,
      const TS::TimeSeriesGeneratorOptions &timeSeriesOptions,
      const Fmi::TimeZones &timezones,
      bool isWeatherDataQCTable = false) const;

  std::set<std::string> getWeatherDataQCParameterNames(const Settings &settings,
                                                       const std::string &stationtype) const;

  static std::string getSensorQueryCondition(
      const std::map<int, std::set<int>> &sensorNumberToMeasurandIds);

  const ParameterMapPtr &itsParameterMap;
  bool itsDebug{false};

 private:
  AdditionalTimestepOption itsGetRequestedAndDataTimesteps{
      AdditionalTimestepOption::RequestedAndDataTimesteps};

  // Adds the measurand IDs that computed special parameters (feelslike, windcompass, etc.)
  // depend on, so they are fetched from the database.
  void addDependentMeasurandIds(QueryMapping &ret,
                                const std::string &name,
                                const std::string &stationtype) const;

  // Same for QC tables, where the IDs are converted from the parameter names
  void addDependentQCMeasurandIds(QueryMapping &ret,
                                  const std::string &name,
                                  const std::string &stationtype) const;

  // Processes a single regular (non-special) parameter in buildQueryMapping.
  void processRegularParam(const Spine::Parameter &p,
                           std::string name,  // by value: removePrefix mutates it
                           const std::string &stationtype,
                           bool isWeatherDataQCTable,
                           unsigned pos,
                           QueryMapping &ret,
                           std::set<int> &mids) const;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
