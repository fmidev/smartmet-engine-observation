#include "ObservationCacheFactory.h"
#include "CacheInfoItem.h"
#include "DatabaseDriverInfo.h"
#include "ComparisonCache.h"
#include "DummyCache.h"
#include "MemoryCache.h"
#include "PostgreSQLCache.h"
#include "SpatiaLiteCache.h"
#include <boost/algorithm/string/predicate.hpp>
#include <macgyver/Exception.h>
#include <map>
#include <set>
#include <string>
#include <utility>

namespace SmartMet::Engine::Observation
{
class ObservationCache;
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
namespace
{
// A memory cache may share its tables only with the cache it is compared with. That one then answers
// the requests.
void checkMemoryCache(const CacheInfoItem& memory,
                      const std::map<std::string, CacheInfoItem>& caches,
                      ObservationCacheProxy& proxy,
                      const EngineParametersPtr& p)
{
  const auto& compareWith = memory.params.at("compareWith");

  for (const auto& table : memory.tables)
    for (const auto& item : caches)
      if (item.second.active && item.first != memory.name && item.first != compareWith &&
          item.second.tables.count(table) > 0)
        throw Fmi::Exception(BCP, "The table of a memory cache is also in another cache")
            .addParameter("Table", table)
            .addParameter("Memory cache", memory.name)
            .addParameter("Other cache", item.first);

  if (compareWith.empty())
    return;

  const auto reference = proxy.getCacheByName(compareWith);
  const auto candidate = proxy.getCacheByName(memory.name);
  if (!reference || reference == candidate)
    throw Fmi::Exception(BCP, "Unknown cache in compareWith")
        .addParameter("Memory cache", memory.name)
        .addParameter("compareWith", compareWith);

  const auto comparison = std::make_shared<ComparisonCache>(reference, candidate, p);
  for (const auto& table : memory.tables)
  {
    if (caches.at(compareWith).tables.count(table) == 0)
      throw Fmi::Exception(BCP, "The cache in compareWith does not have the table")
          .addParameter("Table", table)
          .addParameter("compareWith", compareWith);
    if (reference->isFakeCache(table) || candidate->isFakeCache(table))
      throw Fmi::Exception(BCP, "Fake caches cannot be compared").addParameter("Table", table);
    proxy.setTableCache(table, comparison);
  }
}
}  // namespace

std::shared_ptr<ObservationCacheProxy> ObservationCacheFactory::create(const EngineParametersPtr& p,
                                                                       const Spine::ConfigBase& cfg)
{
  std::shared_ptr<ObservationCacheProxy> cacheProxy(new ObservationCacheProxy());

  const std::map<std::string, CacheInfoItem>& cacheInfoItems =
      p->databaseDriverInfo.getAggregateCacheInfo();

  for (const auto& item : cacheInfoItems)
  {
    if (!item.second.active)
      continue;

    std::shared_ptr<ObservationCache> cache;
    const std::string& cacheName = item.first;

    if (boost::algorithm::starts_with(cacheName, "postgresql_"))
      cache = std::make_shared<PostgreSQLCache>(cacheName, p, cfg);
    else if (boost::algorithm::starts_with(cacheName, "spatialite_"))
      cache = std::make_shared<SpatiaLiteCache>(cacheName, p, cfg);
    else if (boost::algorithm::starts_with(cacheName, "memory_"))
      cache = std::make_shared<MemoryCache>(cacheName, p);
    else if (boost::algorithm::starts_with(cacheName, "dummy_"))
      cache = std::make_shared<DummyCache>(cacheName, p);

    if (cache)
    {
      for (const auto& tablename : item.second.tables)
      {
        // Map table name to cache
        cacheProxy->addCache(tablename, cache);
      }
    }
  }

  for (const auto& item : cacheInfoItems)
    if (item.second.active && boost::algorithm::starts_with(item.first, "memory_"))
      checkMemoryCache(item.second, cacheInfoItems, *cacheProxy, p);

  return cacheProxy;
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
