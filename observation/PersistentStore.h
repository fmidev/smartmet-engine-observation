// A ChunkStore with optional snapshots on the disk, and with the times as Fmi::DateTime

#pragma once

#include "ChunkSnapshot.h"
#include "ChunkStore.h"
#include "Utils.h"
#include <macgyver/DateTime.h>
#include <macgyver/Exception.h>
#include <macgyver/StringConversion.h>
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
constexpr std::uint32_t max_store_time = std::numeric_limits<std::uint32_t>::max();

// Times outside the range of the cache rows are moved to its ends
inline std::uint32_t to_store_time(const Fmi::DateTime& t)
{
  static const Fmi::DateTime epoch = Fmi::date_time::from_time_t(0);
  if (t.is_pos_infinity())
    return max_store_time;
  if (t.is_special() || t < epoch)
    return 0;
  const auto seconds = (t - epoch).total_seconds();
  return static_cast<std::uint32_t>(std::min<std::int64_t>(seconds, max_store_time));
}

inline std::uint32_t store_time_now()
{
  return to_store_time(Fmi::SecondClock::universal_time());
}

inline Fmi::DateTime from_store_time(std::uint32_t seconds)
{
  return Fmi::date_time::from_time_t(seconds);
}

template <typename Traits>
class PersistentStore : public ChunkStore<Traits>
{
 public:
  using Store = ChunkStore<Traits>;

  // The label is for the log messages
  PersistentStore(std::uint32_t chunk_seconds, std::string label)
      : Store(chunk_seconds), itsLabel(std::move(label))
  {
  }

  // Use snapshots in the directory, and load the present one. Call before anything else. An empty
  // cache is not an error, the caller will then read everything from the database.
  void openSnapshot(const std::string& directory, bool quiet)
  {
    try
    {
      std::lock_guard<std::mutex> lock(itsMutex);
      std::filesystem::create_directories(directory);
      itsDirectory = directory;
      openDirectory();
      if (!itsSnapshot)
      {
        log("another process is using " + directory + ", the cache starts empty", false);
        return;
      }
      const auto result = itsSnapshot->restore(*this);
      for (const auto& problem : result.problems)
        log(problem, quiet);
      checkStartTime();
      limitMark();
      log("restored " + Fmi::to_string(this->size()) + " rows from " + directory, quiet);
    }
    catch (...)
    {
      throw Fmi::Exception::Trace(BCP, "Opening the cache snapshot failed!")
          .addParameter("Directory", directory);
    }
  }

  // A modification time in the future does not advance the mark past the present time. Otherwise
  // one bad row would hide the changes made while the server is down.
  typename Store::FillStats fill(std::vector<typename Store::Item> items,
                                 std::optional<std::uint32_t> mark = {},
                                 const typename Store::ChangeCallback& changed = {})
  {
    if (mark)
      mark = std::min(*mark, store_time_now());
    return Store::fill(std::move(items), mark, changed);
  }

  void clean(std::uint32_t limit)
  {
    checkStartTime();
    Store::clean(limit);
  }

  // Save the changes since the previous save. Failures are only logged: the previous snapshot is
  // still valid, and the next save tries again.
  void saveSnapshot()
  {
    std::lock_guard<std::mutex> lock(itsMutex);

    // Without a mark the cache has not been filled yet
    if (itsDirectory.empty() || !this->state()->mark)
      return;
    try
    {
      if (!itsSnapshot)
        openDirectory();
      if (itsSnapshot)
        itsSnapshot->save(*this);
    }
    catch (const std::exception& e)
    {
      log(std::string("saving the snapshot failed: ") + e.what(), false);
    }
  }

  // Let other processes use the directory. There are no more saves after this.
  void closeSnapshot()
  {
    std::lock_guard<std::mutex> lock(itsMutex);
    itsSnapshot.reset();
    itsDirectory.clear();
  }

  // Can the closed interval be answered from here? Before the first cleaning it is not known what
  // the cache should contain. Fake caches are never cleaned, and contain what they contain.
  bool isAvailable(const Fmi::DateTime& starttime,
                   const Fmi::DateTime& endtime,
                   bool fake_cache) const
  {
    if (starttime.is_special() || endtime.is_not_a_date_time())
      return false;
    if (fake_cache)
    {
      const auto oldest = oldestTime();
      return !oldest.is_not_a_date_time() && starttime >= oldest;
    }
    return this->state()->start_time > 0 &&
           this->available(to_store_time(starttime), to_store_time(endtime));
  }

  // The updates read what has changed since this. If a file of the snapshot was damaged, everything
  // must be read again since the missing rows may have been modified at any time.
  Fmi::DateTime latestModifiedTime() const
  {
    const auto state = this->state();
    if (!state->mark || !state->missing.empty())
      return Fmi::DateTime::NOT_A_DATE_TIME;
    return from_store_time(*state->mark);
  }

  Fmi::DateTime latestTime() const
  {
    const auto state = this->state();
    std::uint32_t latest = 0;
    if (state->missing.empty())
      for (const auto& partition : state->partitions)
        if (!partition.second->empty() && !partition.second->back()->rows.empty())
          latest = std::max(latest, partition.second->back()->rows.back().data_time);
    return latest == 0 ? Fmi::DateTime(Fmi::DateTime::NOT_A_DATE_TIME) : from_store_time(latest);
  }

  Fmi::DateTime oldestTime() const
  {
    const auto state = this->state();
    std::uint32_t oldest = max_store_time;
    for (const auto& partition : state->partitions)
      if (!partition.second->empty() && !partition.second->front()->rows.empty())
        oldest = std::min(oldest, partition.second->front()->rows.front().data_time);
    return oldest == max_store_time ? Fmi::DateTime(Fmi::DateTime::NOT_A_DATE_TIME)
                                    : from_store_time(oldest);
  }

  void log(const std::string& message, bool quiet) const
  {
    Utils::logMessage("[Observation Engine] " + itsLabel + ": " + message, quiet);
  }

 private:
  // The start time is in the future only if the clock was ahead during an earlier cleaning. That
  // removed all data, and nothing would be accepted or available before that time. Start again as
  // an empty cache, the next update reads everything.
  void checkStartTime()
  {
    const auto state = this->state();
    if (state->start_time <= store_time_now())
      return;
    log("the cache was cleaned until " + Fmi::to_iso_string(from_store_time(state->start_time)) +
            ", which is in the future. The system clock has been wrong, the cache starts empty.",
        false);
    auto empty = std::make_shared<typename Store::State>();
    empty->version = state->version;  // the versions identify the files of the snapshot
    this->state(empty);
  }

  // The mark of a snapshot may also be from a time when the clock was ahead
  void limitMark()
  {
    const auto state = this->state();
    const auto now = store_time_now();
    if (!state->mark || *state->mark <= now)
      return;
    auto next = std::make_shared<typename Store::State>(*state);
    next->mark = now;
    this->state(next);
  }

  // Throws if the directory cannot be used, except when another process is using it. That is normal
  // for a while when the server is restarted.
  void openDirectory()
  {
    try
    {
      itsSnapshot = std::make_unique<ChunkSnapshot<Traits>>(itsDirectory);
    }
    catch (const std::system_error& e)
    {
      if (e.code().value() != EWOULDBLOCK)
        throw;
    }
  }

  std::string itsLabel;
  std::mutex itsMutex;       // for the rest
  std::string itsDirectory;  // empty if not used
  std::unique_ptr<ChunkSnapshot<Traits>> itsSnapshot;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
