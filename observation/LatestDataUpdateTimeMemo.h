#pragma once

#include <macgyver/DateTime.h>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <utility>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// Remembers the latest data update time of a producer since a time for a short while.
//
// The WMS plugin asks for the time for the hash of every observation layer request, including
// image cache hits and ETag checks, and each answer costs database queries. New data then
// shows up at most the lifetime later. The query runs outside the lock, so concurrent misses of
// the same key may both query; the later answer wins.

class LatestDataUpdateTimeMemo
{
 public:
  using Clock = std::chrono::steady_clock;
  using Query = std::function<Fmi::DateTime()>;

  explicit LatestDataUpdateTimeMemo(Clock::duration theLifetime = std::chrono::seconds(5))
      : itsLifetime(theLifetime)
  {
  }

  Fmi::DateTime get(const std::string& producer,
                    const Fmi::DateTime& from,
                    const Query& query,
                    Clock::time_point now = Clock::now())
  {
    if (itsLifetime <= Clock::duration::zero())
      return query();

    Key key(producer, from);
    {
      std::lock_guard<std::mutex> lock(itsMutex);
      auto pos = itsTimes.find(key);
      if (pos != itsTimes.end() && now < pos->second.expires)
        return pos->second.time;
    }

    auto time = query();

    std::lock_guard<std::mutex> lock(itsMutex);
    // Forget the expired times once in a while, there is a key per layer time asked
    if (itsTimes.size() >= 1000)
    {
      for (auto it = itsTimes.begin(); it != itsTimes.end();)
      {
        if (now >= it->second.expires)
          it = itsTimes.erase(it);
        else
          ++it;
      }
    }
    itsTimes[key] = Entry{time, now + itsLifetime};
    return time;
  }

 private:
  using Key = std::pair<std::string, Fmi::DateTime>;
  struct Entry
  {
    Fmi::DateTime time;
    Clock::time_point expires;
  };

  Clock::duration itsLifetime;
  std::mutex itsMutex;
  std::map<Key, Entry> itsTimes;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
