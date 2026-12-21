#include "PostgreSQLDatabaseDriver.h"
#include "DatabaseDriverInfo.h"
#include "DatabaseStations.h"
#include "Engine.h"
#include "ObservationCacheAdminPostgreSQL.h"
#include "Utils.h"
#include <macgyver/Exception.h>
#include <macgyver/PostgreSQLConnection.h>
#include <macgyver/StringConversion.h>
#include <spine/Reactor.h>
#include <atomic>
#include <map>
#include <utility>
#include <vector>

namespace SmartMet::Engine::Geonames
{
class Engine;
}  // namespace SmartMet::Engine::Geonames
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
using namespace Utils;

PostgreSQLDatabaseDriver::PostgreSQLDatabaseDriver(const std::string &name,
                                                   const EngineParametersPtr &p,
                                                   const Spine::ConfigBase& /* cfg */)
    : DatabaseDriverBase(name), itsParameters(name, p)
{
}

void PostgreSQLDatabaseDriver::initializeConnectionPool()
{
  try
  {
    itsPostgreSQLConnectionPool = std::make_unique<PostgreSQLObsDBConnectionPool>();

    if (itsPostgreSQLConnectionPool->initializePool(itsParameters))
    {
      itsConnectionsOK = true;
      logMessage(
          "[PostgreSQLDatabaseDriver] PostgreSQL connection pool initialization successful for " +
              itsDriverName,
          itsParameters.quiet);
    }
    else if (!Spine::Reactor::isShuttingDown())
    {
      logMessage(
          "[PostgreSQLDatabaseDriver] PostgreSQL connection pool initialization unsuccessful for " +
              itsDriverName,
          itsParameters.quiet);
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(
        BCP, "PostgreSQL connection pool initialization failed for " + itsDriverName);
  }
}

void PostgreSQLDatabaseDriver::readConfig(Spine::ConfigBase &cfg)
{
  try
  {
    const DatabaseDriverInfoItem &driverInfo =
        itsParameters.params->databaseDriverInfo.getDatabaseDriverInfo(itsDriverName);

    Fmi::Database::PostgreSQLConnectionOptions connectionOptions;
    connectionOptions.host = driverInfo.params.at("host");
    connectionOptions.port = Fmi::stoi(driverInfo.params.at("port"));
    connectionOptions.database = driverInfo.params.at("database");
    connectionOptions.username = driverInfo.params.at("username");
    connectionOptions.password = driverInfo.params.at("password");
    connectionOptions.encoding = driverInfo.params.at("encoding");
    connectionOptions.connect_timeout = Fmi::stoi(driverInfo.params.at("connect_timeout"));

    auto pos = driverInfo.params.find("slow_query_limit");
    if (pos != driverInfo.params.end())
      connectionOptions.slow_query_limit = Fmi::stoi(pos->second);

    setTcpOptions(driverInfo.params, connectionOptions);

    itsParameters.connectionOptions.push_back(connectionOptions);
    itsParameters.connectionPoolSize.push_back(Fmi::stoi(driverInfo.params.at("poolSize")));

    DatabaseDriverBase::readConfig(cfg, itsParameters);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Reading PostgreSQL configuration failed!");
  }
}

void PostgreSQLDatabaseDriver::shutdown()
{
  try
  {
    // Shutting down cache connections
    auto cache_admin = itsObservationCacheAdmin.load();
    if (cache_admin)
      cache_admin->shutdown();

    // Shutting down PostgreSQL connections
    if (itsPostgreSQLConnectionPool != nullptr)
      itsPostgreSQLConnectionPool->shutdown();
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Shutting down PostgreSQLDatabaseDriver failed !");
  }
}

void PostgreSQLDatabaseDriver::init(Engine *obsengine)
{
  try
  {
    logMessage(
        "[PostgreSQLDatabaseDriver] Initializing connection pool for " + itsDriverName + "...",
        itsParameters.quiet);
    itsObsEngine = obsengine;
    initializeConnectionPool();
    if (Spine::Reactor::isShuttingDown())
      return;

    // Caches
    std::shared_ptr<ObservationCacheAdminPostgreSQL> cacheAdmin(new ObservationCacheAdminPostgreSQL(
        itsParameters, itsPostgreSQLConnectionPool, getGeonames(), itsConnectionsOK, itsTimer));

    if (!Spine::Reactor::isShuttingDown())
    {
      itsObservationCacheAdmin.store(cacheAdmin);
      cacheAdmin->init();

      itsDatabaseStations.reset(
          new DatabaseStations(itsParameters.params, obsengine->getGeonames()));
    }

    logMessage("[PostgreSQLDatabaseDriver] Connection pool ready for " + itsDriverName,
               itsParameters.quiet);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Geonames::Engine *PostgreSQLDatabaseDriver::getGeonames() const
{
  return itsObsEngine->getGeonames();
}

void PostgreSQLDatabaseDriver::reloadStations()
{
  if (!Spine::Reactor::isShuttingDown() && responsibleForLoadingStations())
  {
    auto cache_admin = itsObservationCacheAdmin.load();
    if (cache_admin)
    {
      cache_admin->reloadStations();
    }
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
