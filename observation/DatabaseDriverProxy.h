#pragma once

#include "DatabaseDriverContainer.h"
#include "DatabaseDriverInterface.h"
#include "EngineParameters.h"
#include "LatestDataUpdateTimeMemo.h"
#include "MeasurandInfo.h"
#include "Sensors.h"
#include <macgyver/AsyncTaskGroup.h>
#include <macgyver/CacheStats.h>
#include <macgyver/DateTime.h>
#include <spine/Location.h>
#include <spine/Station.h>
#include <timeseries/TimeSeries.h>
#include <timeseries/TimeSeriesInclude.h>
#include <memory>
#include <mutex>
#include <set>
#include <string>

namespace SmartMet::Engine::Observation
{
class DatabaseDriverBase;
class Settings;
class StationtypeConfig;
}  // namespace SmartMet::Engine::Observation
namespace SmartMet::Spine
{
class ConfigBase;
}  // namespace SmartMet::Spine

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
class PostgreSQLDatabaseDriverForMobileData;

class DatabaseDriverProxy : public DatabaseDriverInterface
{
 public:
  DatabaseDriverProxy(const EngineParametersPtr &p, Spine::ConfigBase &cfg);
  ~DatabaseDriverProxy() override;
  DatabaseDriverProxy(const DatabaseDriverProxy&) = delete;
  DatabaseDriverProxy& operator=(const DatabaseDriverProxy&) = delete;

  void init(Engine *obsengine) override;
  TS::TimeSeriesVectorPtr values(Settings &settings) override;
  TS::TimeSeriesVectorPtr values(Settings &settings,
                                 const TS::TimeSeriesGeneratorOptions &timeSeriesOptions) override;
  Spine::TaggedFMISIDList translateToFMISID(const Settings &settings,
                                            const StationSettings &stationSettings) const override;
  void makeQuery(QueryBase *qb) override;
  FlashCounts getFlashCount(const Fmi::DateTime &starttime,
                            const Fmi::DateTime &endtime,
                            const Spine::TaggedLocationList &locations) const override;
  std::shared_ptr<std::vector<ObservableProperty>> observablePropertyQuery(
      std::vector<std::string> &parameters, const std::string &language) override;

  void reloadStations() override;
  void getStations(Spine::Stations &stations, const Settings &settings) const override;
  void getStationsByArea(Spine::Stations &stations,
                         const Settings &settings,
                         const std::string &wkt) const override;
  void getStationsByBoundingBox(Spine::Stations &stations, const Settings &settings) const override;

  DatabaseDriverBase *resolveDatabaseDriver(const Settings &settings) const;

  // The sensors of a producer (Engine::getSensors) from the driver of the producer: the
  // measurand ids of the parameters asked (all when empty) and the producer ids of the station
  // type. Not virtual: the drivers that can list sensors are known here.
  SensorResult getSensors(const SensorOptions &options,
                          const std::set<int> &measurands,
                          const std::set<int> &producers) const;
  DatabaseDriverBase *resolveDatabaseDriverByProducer(const std::string &producer) const;
  DatabaseDriverBase *resolveDatabaseDriverByTable(const std::string &table) const;

  void shutdown() override;
  MetaData metaData(const std::string &producer, const Settings &settings) const override;
  std::string id() const override;
  std::string name() const override;

  Fmi::Cache::CacheStatistics getCacheStats() const override;
  void getStationGroups(StationGroups &sg) const override;
  void getProducerGroups(ProducerGroups &pg) const override;
  MeasurandInfo getMeasurandInfo() const override;
  Fmi::DateTime getLatestDataUpdateTime(const std::string &producer,
                                        const Fmi::DateTime &from) const override;

 private:
  // Lets the tests put a fake driver in place of the configured ones
  friend class DatabaseDriverProxyTestAccess;

  const StationtypeConfig &itsStationtypeConfig;
  DatabaseDriverContainer itsDatabaseDriverContainer;
  std::set<DatabaseDriverBase *> itsDatabaseDriverSet;
  PostgreSQLDatabaseDriverForMobileData *itsPostgreSQLMobileDataDriver{nullptr};
  DatabaseDriverBase *itsOracleDriver{nullptr};
  DatabaseDriverBase *itsStationsDriver{nullptr};
  DatabaseDriverBase *itsTranslateToFMISIDDriver{nullptr};
  static DatabaseDriverBase *createOracleDriver(const std::string &driver_id,
                                                const EngineParametersPtr &p,
                                                Spine::ConfigBase &cfg);
  Fmi::AsyncTaskGroup init_tasks;

  std::shared_ptr<const MeasurandInfo> getInitialMeasurandInfo() const;
  // The latest result of getMeasurandInfo()
  mutable std::mutex itsMeasurandInfoMutex;
  mutable std::shared_ptr<const MeasurandInfo> itsMeasurandInfo;

  mutable LatestDataUpdateTimeMemo itsLatestDataUpdateTimes;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
