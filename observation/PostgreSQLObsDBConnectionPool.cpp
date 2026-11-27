#include "PostgreSQLObsDBConnectionPool.h"
#include "EngineParameters.h"
#include "PostgreSQLDriverParameters.h"
#include <boost/thread.hpp>
#include <fmt/format.h>
#include <macgyver/Cancellation.h>
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <sys/types.h>
#include <exception>
#include <iostream>
#include <string>

namespace SmartMet::Engine::Observation
{
class StationtypeConfig;
}  // namespace SmartMet::Engine::Observation

using namespace std;

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
bool PostgreSQLObsDBConnectionPool::addService(
    const Fmi::Database::PostgreSQLConnectionOptions& connectionOptions, int poolSize)
{
  try
  {
    itsConnectionOptions.push_back(connectionOptions);

    itsServicePool.push_back(static_cast<unsigned>(poolSize));
    itsPoolSize += static_cast<unsigned>(poolSize);
    itsWorkingList.resize(itsPoolSize, -1);
    itsWorkerList.resize(itsPoolSize);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
  return true;
}

bool PostgreSQLObsDBConnectionPool::initializePool(const PostgreSQLDriverParameters& itsParameters)
try
{
  for (uint i = 0; i < itsParameters.connectionOptions.size(); ++i)
  {
    addService(itsParameters.connectionOptions[i], itsParameters.connectionPoolSize[i]);
  }
  setGetConnectionTimeOutSeconds(itsParameters.connectionTimeoutSeconds);

  return initializePool(itsParameters.params->stationtypeConfig,
                        itsParameters.params->parameterMap);
}
catch (...)
{
  throw Fmi::Exception::Trace(BCP, "Operation failed!");
}

bool PostgreSQLObsDBConnectionPool::initializePool(const StationtypeConfig& stc,
                                                   const ParameterMapPtr& pm)
{
  try
  {
    unsigned int filled = 0;
    unsigned long tofill = itsServicePool[filled];
    for (unsigned int i = 0; i < itsWorkingList.size(); i++)
    {
      try
      {
        // Logon here

        itsWorkerList[i] = std::make_shared<PostgreSQLObsDB>(itsConnectionOptions[filled], stc, pm);
        itsWorkingList[i] = 0;
        itsWorkerList[i]->setConnectionId(static_cast<signed>(i));
        if (i == tofill)
        {
          filled++;
          if (filled < itsServicePool.size())
          {
            tofill += itsServicePool[filled];
          }
        }
      }
      catch (std::exception& err)
      {
        cerr << "PostgreSQLObsDBConnectionPool::initializePool: " << err.what() << '\n';
        return false;
      }
      catch (...)
      {
        cerr << "PostgreSQLObsDBConnectionPool::initializePool: Unknown error.\n";
        return false;
      }
    }

    // Everything is OK
    return true;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

std::shared_ptr<PostgreSQLObsDB> PostgreSQLObsDBConnectionPool::getConnection(
    bool debug /*= false*/)
{
  try
  {
    /*
     *  1 --> active
     *  0 --> inactive
     *
     * Logic of returning connections:
     *
     * 1. Check if worker is idle, if so return that worker.
     * 2. Sleep and start over
     */
    size_t countTimeOut = 0;
    auto failures = 0;
    while (true)
    {
      // Local scope to minimize lock life time
      {
        Spine::WriteLock lock(itsGetMutex);
        for (std::size_t i = 0; i < itsWorkingList.size(); i++)
        {
          // We try the connections after the last taken one to go through all the members more
          // efficiently to keep the connections alive
          auto pos = (i + itsLastConnectionID + 1) % itsWorkingList.size();

          if (itsWorkingList[pos] == 0)
          {
            itsWorkingList[pos] = 1;
            itsWorkerList[pos]->setConnectionId(pos);
            itsWorkerList[pos]->setDebug(debug);
            itsLastConnectionID = pos;
            if (failures > 0)
              std::cerr << fmt::format(
                  "Success: after {} failure(s) got a free connection from the PostgreSQL "
                  "connection pool\n",
                  failures);

            return {itsWorkerList[pos].get(),
                    [this](PostgreSQLObsDB* t) -> void
                    { this->releaseConnection(t->connectionId()); }};
          }
        }
      }

      // Fail after timeout seconds is reached.
      if (++countTimeOut > itsGetConnectionTimeOutSeconds)
      {
        throw Fmi::Exception(
            BCP, "Could not get a database connection. All the database connections are in use!");
      }

      if (failures++ == 0)
        std::cerr << "Warning: failed to get a connection from the PostgreSQL connection pool\n";

      // The timeout counter above assumes the sleep time here is one second. Should be rewritten.
      // A cancelled request stops waiting, also where the sleep is not interrupted.
      Fmi::check_cancelled();
      boost::this_thread::sleep_for(boost::chrono::milliseconds(1000));
    }

    // NEVER EXECUTED:
    // throw Fmi::Exception(BCP,"[Observation] Could not get a connection in
    // PostgreSQLObsDBConnectionPool::getConnection()");
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Getting PostgreSQL connection failed!");
  }
}

// ----------------------------------------------------------------------
/*!
 * \brief Shutdown connections
 */
// ----------------------------------------------------------------------

void PostgreSQLObsDBConnectionPool::shutdown()
{
  try
  {
    std::cout << fmt::format(
        "  -- Shutdown requested for PostgreSQLObsDBConnectionPool with {} workers\n",
        itsWorkerList.size());

    for (auto& worker : itsWorkerList)
    {
      auto* sl = worker.get();
      if (sl != nullptr)
        sl->shutdown();
    }
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

void PostgreSQLObsDBConnectionPool::releaseConnection(int connectionId)
{
  try
  {
    // This mutex is not needed since writing the int is atomic. In fact, if there is a queue to
    // get connections, releasing a PostgreSQL back to the pool would have to compete against the
    // threads which are trying to get a connection. The more requests are coming, the less
    // chances we have of releasing the connection back to the pool, which may escalate the
    // problem - Mika

    // boost::mutex::scoped_lock lock(itsGetMutex);

    // Do "destructor" stuff here, because PostgreSQL instances are never destructed

    // Release the worker to the pool
    itsWorkingList.at(static_cast<unsigned>(connectionId)) = 0;
  }
  catch (...)
  {
    auto error = Fmi::Exception::Trace(BCP, "Operation failed!");
    error.addParameter("connectionId", Fmi::to_string(connectionId));
    error.addParameter("itsWorkingList.size()", Fmi::to_string(itsWorkingList.size()));
    throw error;
  }
}

void PostgreSQLObsDBConnectionPool::setGetConnectionTimeOutSeconds(std::size_t seconds)
{
  itsGetConnectionTimeOutSeconds = seconds;
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
