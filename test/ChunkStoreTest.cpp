// Tests of ChunkStore and ChunkSnapshot. The "database" is a deterministic series of updates, and
// the expected contents are calculated with a trivial std::map model.

#define CATCH_CONFIG_MAIN
#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "ChunkSnapshot.h"
#include "ChunkStore.h"
#include "PackedFlash.h"
#include <sys/resource.h>
#include <sys/wait.h>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>

// Not Catch's own CHECK: the first failure ends a test, and && is allowed
#define VERIFY(...) REQUIRE((__VA_ARGS__))

using namespace SmartMet::Engine::Observation;
namespace fs = std::filesystem;

namespace
{
// Observations of many stations. The engine has only the lightning rows so far.

constexpr double missing_value = 9999;

struct PackedObs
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
static_assert(sizeof(PackedObs) == 32);

// Partition = fmisid
struct ObsTraits
{
  using Row = PackedObs;
  static constexpr std::uint32_t type_id = 1;

  struct Summary
  {
    void add(const Row& /* row */) {}
  };

  static auto key(const Row& r)  // as the primary key of the SQLite tables
  {
    return std::make_tuple(r.data_time, r.measurand_id, r.producer_id, r.measurand_no, r.sensor_no);
  }
  static bool removed(const Row& r) { return r.value == missing_value; }
};

using ObsStore = ChunkStore<ObsTraits>;

constexpr std::uint32_t chunk = 100;
constexpr std::uint32_t t0 = 10000;
constexpr std::uint32_t forever = 4000000000U;
const std::vector<std::int32_t> all_partitions{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};

struct TempDir
{
  TempDir()
  {
    auto name = (fs::temp_directory_path() / "chunktestXXXXXX").string();
    if (::mkdtemp(name.data()) == nullptr)
      throw std::runtime_error("mkdtemp failed");
    path = name;
  }
  ~TempDir() { fs::remove_all(path); }
  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;
  std::string path;
};

PackedObs make_row(std::mt19937& rng, std::uint32_t t, std::uint32_t modified, PackedObs* /* tag */)
{
  const double values[] = {1, 2, 3, missing_value, std::nan("")};
  return {values[rng() % 5],
          t,
          modified,
          int(rng() % 4),
          1,
          std::int16_t(rng() % 2),
          1,
          std::int16_t(rng() % 3),
          -1};
}

PackedFlash make_row(std::mt19937& rng,
                     std::uint32_t t,
                     std::uint32_t modified,
                     PackedFlash* /* tag */)
{
  PackedFlash f{};
  f.longitude = 20 + rng() % 10;
  f.latitude = 60 + rng() % 10;
  f.data_time = t;
  f.modified_last = modified;
  f.stroke_time_fraction = rng() % 2;
  f.flash_id = rng() % 3;
  f.multiplicity = rng() % 3;
  return f;
}

// Changes made at the given step: mostly new data, some late data and corrections
template <typename Traits>
std::vector<typename ChunkStore<Traits>::Item> update(int step)
{
  std::mt19937 rng(step);
  std::vector<typename ChunkStore<Traits>::Item> items;
  for (int i = rng() % 60; i > 0; i--)
  {
    const auto back = (rng() % 10 == 0 ? rng() % 900 : rng() % 60);
    const std::int32_t partition = (Traits::type_id == 1 ? rng() % 10 : 0);
    items.push_back(
        {partition,
         make_row(
             rng, t0 + step * 10 - back, t0 + step, static_cast<typename Traits::Row*>(nullptr))});
  }
  return items;
}

std::uint32_t limit(int step)
{
  return t0 + step * 10 - 600;
}

template <typename Traits>
struct Model
{
  using Key = std::pair<std::int32_t, decltype(Traits::key(typename Traits::Row{}))>;
  std::map<Key, typename Traits::Row> rows;

  void add(const std::vector<typename ChunkStore<Traits>::Item>& items)
  {
    for (const auto& item : items)
    {
      const Key key{item.partition, Traits::key(item.row)};
      if (Traits::removed(item.row))
        rows.erase(key);
      else
        rows[key] = item.row;
    }
  }
};

// Compare the data from the start time of the store onwards
template <typename Traits>
bool same(const ChunkStore<Traits>& store,
          const Model<Traits>& model,
          std::uint32_t t1,
          std::uint32_t t2)
{
  t1 = std::max(t1, store.state()->start_time);
  auto pos = model.rows.begin();
  bool ok = true;
  auto skip = [&]()
  {
    while (pos != model.rows.end() && (pos->second.data_time < t1 || pos->second.data_time > t2))
      ++pos;
  };
  store.read(all_partitions,
             t1,
             t2,
             [&](std::int32_t partition, const typename Traits::Row& row)
             {
               skip();
               ok = ok && pos != model.rows.end() && pos->first.first == partition &&
                    std::memcmp(&row, &pos->second, sizeof(row)) == 0;
               if (pos != model.rows.end())
                 ++pos;
             });
  skip();
  return ok && pos == model.rows.end();
}

template <typename Traits>
Model<Traits> model_until(int last)
{
  Model<Traits> model;
  for (int step = 1; step <= last; step++)
    model.add(update<Traits>(step));
  return model;
}

template <typename Traits>
void apply(ChunkStore<Traits>& store, int first, int last)
{
  for (int step = first; step <= last; step++)
  {
    store.fill(update<Traits>(step), t0 + step);
    store.clean(limit(step));
  }
}

// What the engine does after a restart: read everything modified since the mark, in one update
template <typename Traits>
void catch_up(ChunkStore<Traits>& store, int last)
{
  const auto state = store.state();
  const int first = (state->mark ? int(*state->mark - t0) : 1);
  std::vector<typename ChunkStore<Traits>::Item> items;
  for (int step = std::max(first, 1); step <= last; step++)
  {
    const auto rows = update<Traits>(step);
    items.insert(items.end(), rows.begin(), rows.end());
  }
  store.fill(std::move(items), t0 + last);
  store.clean(limit(last));
}

template <typename Traits>
void test_model()
{
  ChunkStore<Traits> store(chunk);
  Model<Traits> model;
  std::mt19937 rng(1);
  for (int step = 1; step <= 300; step++)
  {
    const auto items = update<Traits>(step);
    store.fill(items, t0 + step);
    model.add(items);
    store.clean(limit(step));
    VERIFY(same(store, model, 0, forever));
    const auto t = t0 + step * 10 - rng() % 700;
    VERIFY(same(store, model, t, t + rng() % 300));
    VERIFY(same(store, model, t, t));
    // Reading the same changes again changes nothing
    VERIFY(store.fill(items, t0 + step).new_chunks == 0);
  }
  VERIFY(store.size() > 0);
  VERIFY(store.state()->mark == t0 + 300);
}

void test_rules()
{
  ObsStore store(chunk);
  const PackedObs row{5, 1010, 20, 1, 1, 1, 1, 1, -1};
  auto changed = [&](double value, std::uint32_t modified)
  {
    auto r = row;
    r.value = value;
    r.modified_last = modified;
    return r;
  };
  auto value = [&]()
  {
    std::optional<double> ret;
    store.read({1}, 0, forever, [&](int, const PackedObs& r) { ret = r.value; });
    return ret;
  };
  VERIFY(!store.available(1000, 1100));  // no mark
  store.fill({{1, row}}, 20);
  VERIFY(store.available(1000, 1100));
  store.fill({{1, changed(4, 19)}});  // an older version does not replace a newer one
  VERIFY(value() == 5);
  store.fill({{1, changed(7, 21)}, {1, changed(6, 20)}});  // the order does not matter
  VERIFY(value() == 7);
  store.fill({{1, changed(8, 21)}});  // same modification time: the last one read
  VERIFY(value() == 8);
  VERIFY(store.state()->mark == 20U);  // not advanced without permission
  store.fill({}, 15);
  VERIFY(store.state()->mark == 20U);  // never moves backwards
  store.fill({{1, changed(missing_value, 22)}});
  VERIFY(!value());

  // A reader keeps the state it started with
  store.fill({{1, changed(1, 30)}});
  const auto old = store.state();
  store.fill({{1, changed(2, 31)}});
  VERIFY(old->partitions.at(1)->front()->rows.front().value == 1);
  VERIFY(value() == 2);

  store.clean(1150);
  VERIFY(store.size() == 0 && !store.available(1149, 1200) && store.available(1150, 1200));
  VERIFY(store.fill({{1, row}}).too_old == 1 && store.size() == 0);
  store.clean(1000);
  VERIFY(store.state()->start_time == 1150);

  for (auto bad : {40000, -40000})
  {
    bool thrown = false;
    try
    {
      to_int16(bad);
    }
    catch (const std::range_error&)
    {
      thrown = true;
    }
    VERIFY(thrown);
  }
}

void test_flash_boxes()
{
  FlashStore store(chunk);
  for (int step = 1; step <= 100; step++)
    store.fill(update<FlashTraits>(step), t0 + step);
  std::size_t all = 0;
  std::size_t skipping = 0;
  std::size_t chunks = 0;
  auto inside = [](const PackedFlash& f) { return f.longitude <= 20 && f.latitude <= 60; };
  store.read({0}, 0, forever, [&](int, const PackedFlash& f) { all += inside(f); });
  store.read(
      {0},
      0,
      forever,
      [&](int, const PackedFlash& f) { skipping += inside(f); },
      [&](const FlashTraits::Summary& s)
      {
        const bool ok = s.overlaps(0, 0, 20, 60);
        chunks += ok;
        return ok;
      });
  VERIFY(all > 0 && all == skipping);
  std::size_t none = 0;
  store.read(
      {0},
      0,
      forever,
      [&](int, const PackedFlash&) { none++; },
      [](const FlashTraits::Summary& s) { return s.overlaps(0, 0, 19, 59); });
  VERIFY(none == 0 && chunks > 0);
}

template <typename Traits>
void test_restore()
{
  TempDir dir;
  ChunkStore<Traits> store(chunk);
  {
    ChunkSnapshot<Traits> snapshot(dir.path);
    VERIFY(!snapshot.restore(store).restored);  // empty directory
    for (int step = 1; step <= 150; step++)
    {
      apply(store, step, step);
      if (step % 7 == 0)
        snapshot.save(store);
    }
    VERIFY(snapshot.save(store).files > 0);
    VERIFY(snapshot.save(store).files == 0);

    bool locked = false;
    try
    {
      ChunkSnapshot<Traits> other(dir.path);
    }
    catch (const std::system_error&)
    {
      locked = true;
    }
    VERIFY(locked);
  }
  ChunkSnapshot<Traits> snapshot(dir.path);
  ChunkStore<Traits> copy(chunk);
  const auto result = snapshot.restore(copy);
  VERIFY(result.restored && result.problems.empty());
  VERIFY(same(copy, model_until<Traits>(150), 0, forever));
  VERIFY(copy.state()->mark == store.state()->mark);
  VERIFY(copy.state()->start_time == store.state()->start_time);
  VERIFY(copy.state()->versions == store.state()->versions);
  VERIFY(copy.size() == store.size() && copy.chunks() == store.chunks());

  // Expired files have been removed: chunks, manifest and lock are left
  VERIFY(std::size_t(std::distance(fs::directory_iterator(dir.path), {})) ==
         copy.state()->versions.size() + 2);

  apply(copy, 151, 200);
  snapshot.save(copy);
  ChunkStore<Traits> third(chunk);
  VERIFY(snapshot.restore(third).problems.empty());
  VERIFY(same(third, model_until<Traits>(200), 0, forever));

  ChunkStore<Traits> other_length(chunk * 2);
  VERIFY(!snapshot.restore(other_length).restored);
  VERIFY(other_length.size() == 0 && !other_length.state()->mark);
}

// Damage one file in different ways: only its interval becomes missing, and stays so until refilled
void test_damage()
{
  const int last = 100;
  const auto model = model_until<ObsTraits>(last);
  for (const std::string kind : {"flip", "header", "truncate", "extend", "empty", "delete", "old"})
  {
    TempDir dir;
    std::uint32_t bucket = 0;
    std::string name;
    {
      ObsStore store(chunk);
      ChunkSnapshot<ObsTraits> snapshot(dir.path);
      apply(store, 1, last - 1);
      snapshot.save(store);
      bucket = store.state()->versions.rbegin()->first;
      name = dir.path + "/" + std::to_string(bucket) + ".chunk";
      fs::copy(name, dir.path + "/copy");
      const auto version = store.state()->versions.at(bucket);
      apply(store, last, last);
      VERIFY(store.state()->versions.at(bucket) > version);  // the copy is now outdated
      snapshot.save(store);
    }
    const auto size = fs::file_size(name);
    if (kind == "flip" || kind == "header")
    {
      std::fstream f(name, std::ios::in | std::ios::out | std::ios::binary);
      const auto pos = (kind == "flip" ? size - 20 : 33);  // 33 is in the version number
      f.seekg(pos);
      const char c = f.get();
      f.seekp(pos);
      f.put(c ^ 1);
    }
    else if (kind == "truncate")
      fs::resize_file(name, size - 32);
    else if (kind == "extend")
      fs::resize_file(name, size + 32);
    else if (kind == "empty")
      fs::resize_file(name, 0);
    else if (kind == "delete")
      fs::remove(name);
    else
      fs::rename(dir.path + "/copy", name);

    ObsStore store(chunk);
    {
      ChunkSnapshot<ObsTraits> snapshot(dir.path);
      const auto result = snapshot.restore(store);
      INFO("damage type: " << kind);
      VERIFY(result.restored && result.problems.size() == 1);
      // The interval is still missing after new data, a new save and another restart
      apply(store, last, last);
      snapshot.save(store);
    }
    ChunkSnapshot<ObsTraits> snapshot(dir.path);
    ObsStore again(chunk);
    VERIFY(snapshot.restore(again).problems.empty());
    const auto missing = again.missing();
    VERIFY(missing.size() == 1);
    const auto t1 = missing[0].first;
    const auto t2 = missing[0].second;
    VERIFY(t1 == bucket * chunk && t2 == t1 + chunk - 1);
    VERIFY(!again.available(t1, t2) && !again.available(t1 - 50, t1) &&
           !again.available(t2, forever));
    VERIFY(again.available(t1 - 50, t1 - 1));

    std::vector<ObsStore::Item> rows;
    for (const auto& item : model.rows)
      if (item.second.data_time >= t1 && item.second.data_time <= t2)
        rows.push_back({item.first.first, item.second});
    again.fill(rows);
    again.complete(t1 + 1, t2);
    VERIFY(!again.available(t1, t2));  // not the whole interval
    again.complete(t1, t2);
    VERIFY(again.available(t1, t2) && again.missing().empty());
    VERIFY(same(again, model, 0, forever));
    snapshot.save(again);
    ObsStore final_store(chunk);
    VERIFY(snapshot.restore(final_store).problems.empty());
    VERIFY(final_store.missing().empty() && same(final_store, model, 0, forever));
  }

  // Any damage to the manifest means starting from nothing
  TempDir dir;
  ObsStore store(chunk);
  ChunkSnapshot<ObsTraits> snapshot(dir.path);
  apply(store, 1, 30);
  snapshot.save(store);
  const auto name = dir.path + "/manifest";
  const auto size = fs::file_size(name);
  for (std::uintmax_t pos = 0; pos < size; pos++)
  {
    char c = 0;
    {
      std::fstream f(name, std::ios::in | std::ios::out | std::ios::binary);
      f.seekg(pos);
      c = f.get();
      f.seekp(pos);
      f.put(c ^ 4);
    }
    ObsStore copy(chunk);
    VERIFY(!snapshot.restore(copy).restored && !copy.state()->mark && copy.size() == 0);
    std::fstream f(name, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(pos);
    f.put(c);
  }
  ObsStore copy(chunk);
  VERIFY(snapshot.restore(copy).restored);
}

// Stop a save before each of its changes in the directory
template <typename Traits>
void test_interrupted_save()
{
  struct Stop : public std::exception
  {
  };
  const int saved = 90;
  const int unsaved = 120;
  const int last = 130;
  const auto model = model_until<Traits>(last);
  int points = 0;
  for (bool finished = false; !finished; points++)
  {
    TempDir dir;
    {
      ChunkStore<Traits> store(chunk);
      ChunkSnapshot<Traits> snapshot(dir.path);
      apply(store, 1, saved);
      snapshot.save(store);
      apply(store, saved + 1, unsaved);
      int count = 0;
      snapshot.test_hook = [&]()
      {
        if (count++ == points)
          throw Stop();
      };
      try
      {
        snapshot.save(store);
        finished = true;
      }
      catch (const Stop&)
      {
      }
      // The same as a crash for the files on disk
      fs::copy(dir.path, dir.path + "/crashed");
      // Without a crash the next save must repair everything
      snapshot.test_hook = {};
      apply(store, unsaved + 1, last);
      snapshot.save(store);
      ChunkStore<Traits> copy(chunk);
      VERIFY(snapshot.restore(copy).problems.empty());
      VERIFY(copy.state()->mark == t0 + last && same(copy, model, 0, forever));
    }
    ChunkSnapshot<Traits> snapshot(dir.path + "/crashed");
    ChunkStore<Traits> store(chunk);
    const auto result = snapshot.restore(store);
    VERIFY(result.restored && result.problems.empty());
    VERIFY(store.state()->mark == t0 + saved || store.state()->mark == t0 + unsaved);
    catch_up(store, last);
    VERIFY(same(store, model, 0, forever));
    snapshot.save(store);
    ChunkStore<Traits> copy(chunk);
    VERIFY(snapshot.restore(copy).problems.empty() && same(copy, model, 0, forever));
  }
  VERIFY(points > 20);
}

// Really failing writes: the file size limit stops them in the middle
void test_failing_writes()
{
  TempDir dir;
  ObsStore store(chunk);
  ChunkSnapshot<ObsTraits> snapshot(dir.path);
  apply(store, 1, 50);
  snapshot.save(store);
  apply(store, 51, 60);

  std::signal(SIGXFSZ, SIG_IGN);
  rlimit original = {};
  VERIFY(::getrlimit(RLIMIT_FSIZE, &original) == 0);
  rlimit small = original;
  small.rlim_cur = 1000;
  VERIFY(::setrlimit(RLIMIT_FSIZE, &small) == 0);
  bool failed = false;
  try
  {
    snapshot.save(store);
  }
  catch (const std::system_error&)
  {
    failed = true;
  }
  VERIFY(::setrlimit(RLIMIT_FSIZE, &original) == 0);
  VERIFY(failed);

  ObsStore copy(chunk);
  VERIFY(snapshot.restore(copy).problems.empty());
  VERIFY(copy.state()->mark == t0 + 50 && same(copy, model_until<ObsTraits>(50), 0, forever));
  snapshot.save(store);
  ObsStore copy2(chunk);
  VERIFY(snapshot.restore(copy2).problems.empty());
  VERIFY(same(copy2, model_until<ObsTraits>(60), 0, forever));
}

// A child process updates and saves continuously, and is killed at a random moment. Its successor
// continues from what it left on the disk.
void test_kill()
{
  TempDir dir;
  std::mt19937 rng(std::random_device{}());
  const int rounds = 60;
  std::set<std::uint32_t> marks;
  for (int round = 0; round < rounds; round++)
  {
    const auto pid = ::fork();
    VERIFY(pid >= 0);
    if (pid == 0)
    {
      try
      {
        ObsStore store(chunk);
        ChunkSnapshot<ObsTraits> snapshot(dir.path);
        if (!snapshot.restore(store).problems.empty() && round > 5)
          ::_exit(2);
        for (int step = (store.state()->mark ? *store.state()->mark - t0 : 1);; step++)
        {
          apply(store, step, step);
          snapshot.save(store);
        }
      }
      catch (...)
      {
        ::_exit(3);
      }
    }
    std::this_thread::sleep_for(std::chrono::microseconds(20000 + rng() % 60000));
    ::kill(pid, SIGKILL);
    int status = 0;
    VERIFY(::waitpid(pid, &status, 0) == pid);
    VERIFY(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

    ChunkSnapshot<ObsTraits> snapshot(dir.path);
    ObsStore store(chunk);
    const auto result = snapshot.restore(store);
    if (!result.restored)
      continue;  // killed before the first save
    VERIFY(result.problems.empty() && store.missing().empty());
    const int saved = *store.state()->mark - t0;
    marks.insert(saved);
    catch_up(store, saved + 5);
    VERIFY(same(store, model_until<ObsTraits>(saved + 5), 0, forever));
  }
  VERIFY(marks.size() > 10);
}

// For ThreadSanitizer, and all readers must see complete updates only
void test_threads()
{
  TempDir dir;
  ObsStore store(chunk);
  ChunkSnapshot<ObsTraits> snapshot(dir.path);
  std::atomic<bool> stop{false};
  std::atomic<int> errors{0};
  std::atomic<int> reads{0};

  // Every update sets the same value for all partitions in three buckets
  auto write = [&](int step)
  {
    std::vector<ObsStore::Item> items;
    for (std::int32_t p = 0; p < 10; p++)
      for (std::uint32_t t : {1050, 1150, 1250})
        items.push_back({p, {double(step), t, std::uint32_t(step), 1, 1, 1, 1, 1, -1}});
    store.fill(std::move(items), step);
  };
  write(1);

  std::vector<std::thread> threads;
  for (int i = 0; i < 4; i++)
    threads.emplace_back(
        [&]()
        {
          while (!stop)
          {
            std::set<double> values;
            int n = 0;
            store.read(all_partitions,
                       0,
                       forever,
                       [&](int, const PackedObs& r)
                       {
                         values.insert(r.value);
                         n++;
                       });
            errors += (values.size() != 1 || n != 30);
            errors += (store.size() != 30 || store.chunks() != 30 || !store.missing().empty());
            reads++;
          }
        });
  threads.emplace_back(
      [&]()
      {
        while (!stop)
          snapshot.save(store);
      });
  for (int step = 2; step < 3000 || reads < 1000; step++)
    write(step);
  stop = true;
  for (auto& thread : threads)
    thread.join();
  VERIFY(errors == 0);
  snapshot.save(store);
  ObsStore copy(chunk);
  VERIFY(snapshot.restore(copy).problems.empty() && copy.state()->mark == store.state()->mark);
}
}  // namespace

TEST_CASE("Store against a simple model, observations")
{
  test_model<ObsTraits>();
}

TEST_CASE("Store against a simple model, lightning")
{
  test_model<FlashTraits>();
}

TEST_CASE("Rules for versions, marks and start times")
{
  test_rules();
}

TEST_CASE("Chunks are skipped by their bounding boxes")
{
  test_flash_boxes();
}

TEST_CASE("Snapshots are restored, observations")
{
  test_restore<ObsTraits>();
}

TEST_CASE("Snapshots are restored, lightning")
{
  test_restore<FlashTraits>();
}

TEST_CASE("Damaged snapshot files")
{
  test_damage();
}

TEST_CASE("Interrupted saves, observations")
{
  test_interrupted_save<ObsTraits>();
}

TEST_CASE("Interrupted saves, lightning")
{
  test_interrupted_save<FlashTraits>();
}

TEST_CASE("Failing writes")
{
  test_failing_writes();
}

TEST_CASE("Killed processes")
{
  test_kill();
}

TEST_CASE("Concurrent readers, updates and saves")
{
  test_threads();
}

TEST_CASE("The callback gets the old and new versions of the changed rows")
{
  ObsStore store(chunk);
  std::vector<double> values;
  const auto changed = [&](const PackedObs& row) { values.push_back(row.value); };
  PackedObs row{5, 1010, 20, 1, 1, 1, 1, 1, -1};
  store.fill({{1, row}}, 20, changed);
  VERIFY(values == std::vector<double>{5});
  store.fill({{1, row}}, 20, changed);
  VERIFY(values.size() == 1);
  row.value = 6;
  row.modified_last = 21;
  store.fill({{1, row}}, 21, changed);
  VERIFY(values == std::vector<double>{5, 5, 6});
  row.value = missing_value;
  row.modified_last = 22;
  store.fill({{1, row}}, 22, changed);
  VERIFY(values == std::vector<double>{5, 5, 6, 6, missing_value});
  store.fill({{1, row}}, 22, changed);  // already removed
  VERIFY(values.size() == 5);
}
