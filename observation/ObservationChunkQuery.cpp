#include "ObservationChunkQuery.h"
#include "MeasurandPeriods.h"
#include "PersistentStore.h"
#include "QueryMapping.h"
#include "Settings.h"
#include "StationInfo.h"
#include "Utils.h"
#include <macgyver/Exception.h>
#include <timeseries/RequestLimits.h>
#include <algorithm>
#include <cmath>
#include <map>
#include <optional>
#include <set>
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
// The data_quality condition of the request. Consecutive rows usually have the same quality.
class QualityFilter
{
 public:
  explicit QualityFilter(const TS::DataFilter& filter) : itsFilter(filter) {}

  bool operator()(int quality)
  {
    if (itsQuality != quality)
    {
      itsQuality = quality;
      itsResult = itsFilter.valueOK("data_quality", quality);
    }
    return itsResult;
  }

 private:
  const TS::DataFilter& itsFilter;
  std::optional<int> itsQuality;
  bool itsResult = false;
};

// The same condition as DBQueryUtils::getSensorQueryCondition
class SensorFilter
{
 public:
  explicit SensorFilter(const std::map<int, std::set<int>>& sensorNumberToMeasurandIds)
  {
    for (const auto& item : sensorNumberToMeasurandIds)
    {
      if (item.first == -1)
        itsDefaultSensor = true;
      else
        for (const auto measurand : item.second)
          itsSensors.emplace_back(item.first, measurand);
    }
    if (itsSensors.empty())
      itsDefaultSensor = true;
  }

  bool operator()(const PackedObservation& row) const
  {
    if (itsDefaultSensor && row.measurand_no == 1)
      return true;
    return std::any_of(
        itsSensors.begin(),
        itsSensors.end(),
        [&row](const std::pair<int, int>& sensor)
        { return row.sensor_no == sensor.first && row.measurand_id == sensor.second; });
  }

 private:
  bool itsDefaultSensor = false;
  std::vector<std::pair<int, int>> itsSensors;  // sensor number, measurand
};

// Counts what the request limits need, but only if there are limits
class LimitChecker
{
 public:
  explicit LimitChecker(const TS::RequestLimits& limits) : itsLimits(limits) {}

  void add(std::int32_t fmisid, std::uint32_t data_time)
  {
    if (itsLimits.maxlocations > 0 && itsStation != fmisid)
    {
      itsStation = fmisid;
      check_request_limit(itsLimits, ++itsStations, TS::RequestLimitMember::LOCATIONS);
    }
    if (itsLimits.maxtimes > 0 && itsTime != data_time)
    {
      itsTime = data_time;
      itsTimes.insert(data_time);
      check_request_limit(itsLimits, itsTimes.size(), TS::RequestLimitMember::TIMESTEPS);
    }
    if (itsLimits.maxelements > 0)
      check_request_limit(itsLimits, ++itsElements, TS::RequestLimitMember::ELEMENTS);
  }

 private:
  const TS::RequestLimits& itsLimits;
  std::optional<std::int32_t> itsStation;
  std::optional<std::uint32_t> itsTime;
  std::size_t itsStations = 0;
  std::size_t itsElements = 0;
  std::set<std::uint32_t> itsTimes;
};

DataItem unpack(std::int32_t fmisid, const PackedObservation& row, const Fmi::DateTime& data_time)
{
  DataItem item;
  item.data_time = data_time;
  item.modified_last = data_time;  // not used in the results
  if (!std::isnan(row.value))
    item.data_value = row.value;
  item.fmisid = fmisid;
  item.sensor_no = row.sensor_no;
  item.measurand_id = row.measurand_id;
  item.producer_id = row.producer_id;
  item.measurand_no = row.measurand_no;
  item.data_quality = row.data_quality;
  item.data_source = row.data_source;
  return item;
}
}  // namespace

ObservationChunkQuery::ObservationChunkQuery(const ParameterMapPtr& parameterMap,
                                             AdditionalTimestepOption option)
    : DBQueryUtils(parameterMap)
{
  setAdditionalTimestepOption(option);
}

LocationDataItems ObservationChunkQuery::read(const ObservationStore& store,
                                              const std::vector<std::int32_t>& fmisids,
                                              const Settings& settings,
                                              const StationInfo& stationInfo,
                                              const std::vector<int>& measurands,
                                              const RowFilter& accept)
{
  LocationDataItems ret;
  LimitChecker limits(settings.requestLimits);

  std::optional<std::int32_t> last_fmisid;
  std::optional<std::uint32_t> last_time;
  std::vector<const Spine::Station*> versions;  // of the current station
  const Spine::Station* station = nullptr;
  Fmi::DateTime data_time;

  store.read(
      fmisids,
      to_store_time(settings.starttime),
      to_store_time(settings.endtime),
      [&](std::int32_t fmisid, const PackedObservation& row)
      {
        if (std::find(measurands.begin(), measurands.end(), row.measurand_id) == measurands.end() ||
            !accept(row))
          return;

        const bool new_station = (last_fmisid != fmisid);
        if (new_station)
        {
          last_fmisid = fmisid;
          versions = stationInfo.getStationVersions(fmisid, settings.stationgroups);
        }
        if (new_station || last_time != row.data_time)
        {
          last_time = row.data_time;
          data_time = from_store_time(row.data_time);
          const auto pos = std::find_if(
              versions.begin(),
              versions.end(),
              [&data_time](const Spine::Station* s)
              { return data_time >= s->station_start && data_time <= s->station_end; });
          station = (pos == versions.end() ? nullptr : *pos);
        }

        // There may be observations outside the validity of the station. They have no location.
        LocationDataItem item;
        item.data = unpack(fmisid, row, data_time);
        if (station != nullptr)
        {
          item.longitude = station->longitude;
          item.latitude = station->latitude;
          item.elevation = station->elevation;
          item.stationtype = station->type;
        }
        ret.push_back(std::move(item));
        limits.add(fmisid, row.data_time);
      });
  return ret;
}

TS::TimeSeriesVectorPtr ObservationChunkQuery::getObservationData(
    const ObservationStore& store,
    const Spine::Stations& stations,
    const Settings& settings,
    const StationInfo& stationInfo,
    const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
    const Fmi::TimeZones& timezones) const
{
  try
  {
    const auto qmap = buildQueryMapping(settings, settings.stationtype, false);

    LocationDataItems observations;
    std::set<int> observed_fmisids;
    if (!qmap.measurandIds.empty())
    {
      const auto fmisids =
          buildStationList(stations, settings.stationgroups, stationInfo, settings.requestLimits);

      // Reject too large requests before reading the data
      if (!fmisids.empty())
        MeasurandPeriods::check_request_limits(settings, qmap.measurandIds, fmisids.size());

      const SensorFilter sensor_ok(qmap.sensorNumberToMeasurandIds);
      QualityFilter quality_ok(settings.dataFilter);
      const auto& producers = settings.producer_ids;
      const auto accept = [&](const PackedObservation& row)
      {
        return sensor_ok(row) && quality_ok(row.data_quality) &&
               (producers.empty() || producers.count(row.producer_id) > 0);
      };
      observations = read(store,
                          {fmisids.begin(), fmisids.end()},
                          settings,
                          stationInfo,
                          qmap.measurandIds,
                          accept);
      for (const auto& item : observations)
        observed_fmisids.insert(observed_fmisids.end(), item.data.fmisid);
    }

    return buildTimeSeriesFromObservations(observations,
                                           settings,
                                           settings.stationtype,
                                           mapQueryStations(stations, observed_fmisids),
                                           qmap,
                                           timeSeriesOptions,
                                           timezones);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting observations from the memory cache failed!");
  }
}

TS::TimeSeriesVectorPtr ObservationChunkQuery::getWeatherDataQCData(
    const ObservationStore& store,
    const Spine::Stations& stations,
    const Settings& settings,
    const StationInfo& stationInfo,
    const TS::TimeSeriesGeneratorOptions& timeSeriesOptions,
    const Fmi::TimeZones& timezones) const
{
  try
  {
    const auto& stationtype = settings.stationtype;

    StationMap fmisid_to_station;
    for (const auto& station : stations)
      if (stationInfo.belongsToGroup(station.fmisid, settings.stationgroups))
        fmisid_to_station.insert({station.fmisid, station});
    if (fmisid_to_station.empty())
      throw Fmi::Exception(BCP, "Requested stations do not belong to the correct station type");

    // All requested parameters may be unavailable for the station type
    std::vector<int> measurands;
    for (const auto& name : getWeatherDataQCParameterNames(settings, stationtype))
      measurands.push_back(itsParameterMap->getRoadAndForeignIds().stringToInteger(name));
    if (measurands.empty())
      return Utils::initializeResultVector(settings);

    const auto qmap = buildQueryMapping(settings, stationtype, true);

    // The sensors are selected when the time series are built
    std::vector<std::int32_t> fmisids;
    for (const auto& item : fmisid_to_station)
      fmisids.push_back(item.first);
    QualityFilter quality_ok(settings.dataFilter);
    const auto observations =
        read(store,
             fmisids,
             settings,
             stationInfo,
             measurands,
             [&quality_ok](const PackedObservation& row) { return quality_ok(row.data_quality); });

    return buildTimeSeriesFromObservations(observations,
                                           settings,
                                           stationtype,
                                           fmisid_to_station,
                                           qmap,
                                           timeSeriesOptions,
                                           timezones,
                                           true);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting weather data qc data from the memory cache failed!");
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
