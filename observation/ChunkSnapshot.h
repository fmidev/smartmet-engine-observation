// Disk snapshots of a ChunkStore.
//
//   <bucket>.chunk   all rows of one time bucket
//   manifest         the expected bucket files and their versions, the missing buckets, the start
//                    time and the modification time up to which all changes are included
//   lock             locked while a process uses the directory
//
// All files are replaced atomically: written to a temporary file, synced, renamed, and the
// directory is synced. The manifest is written last, hence it never promises more than the files
// contain. If a save is interrupted, some files are newer than the manifest, and the changes in
// them will only be read again from the database.

#pragma once

#include "ChunkStore.h"
#include <sys/file.h>
#include <sys/stat.h>
#include <array>
#include <cerrno>
#include <dirent.h>
#include <fcntl.h>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>
#include <zlib.h>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
template <typename Traits>
class ChunkSnapshot
{
 public:
  using Store = ChunkStore<Traits>;
  using Row = typename Traits::Row;

  struct SaveStats
  {
    std::size_t files = 0;
    std::size_t bytes = 0;
  };

  struct RestoreStats
  {
    bool restored = false;              // false: start from an empty cache
    std::vector<std::string> problems;  // for logging
  };

  // The directory must exist. Throws std::system_error with the code EWOULDBLOCK if another
  // process is using it.
  explicit ChunkSnapshot(std::string dir)
      : itsDir(std::move(dir)), itsLock(itsDir + "/lock", O_RDWR | O_CREAT)
  {
    if (::flock(itsLock.fd(), LOCK_EX | LOCK_NB) != 0)
      fail("Snapshot directory is already in use", itsDir);
  }

  // Save the changes since the previous save. Can be run while the store is being updated.
  // If this throws, the previous snapshot is still valid and the next save tries again.
  SaveStats save(const Store& store)
  {
    SaveStats stats;
    const auto state = store.state();
    if (state == itsSavedState)
      return stats;

    std::map<std::uint32_t, std::uint64_t> written;
    for (const auto& item : state->versions)
    {
      const auto saved = itsSavedVersions.find(item.first);
      if (saved != itsSavedVersions.end() && saved->second == item.second)
        continue;
      stats.bytes += write_bucket(*state, store.chunkSeconds(), item.first, item.second);
      ++stats.files;
      written.insert(item);
    }
    sync_directory();
    for (const auto& item : written)
      itsSavedVersions[item.first] = item.second;

    write_manifest(*state, store.chunkSeconds());
    sync_directory();
    itsSavedState = state;
    remove_unused(*state);
    return stats;
  }

  // Load the snapshot into an empty store before it is used. After this the caller must
  //  1. read the changes since state()->mark from the database
  //  2. read the missing() intervals from the database and mark them complete()
  RestoreStats restore(Store& store)
  {
    RestoreStats stats;
    auto state = std::make_shared<typename Store::State>();
    std::map<std::uint32_t, std::uint64_t> expected;
    if (!read_manifest(store.chunkSeconds(), *state, expected))
    {
      stats.problems.push_back("No valid manifest in " + itsDir);
      return stats;
    }

    // Buckets created by a save which did not get as far as the manifest are included
    const auto first = state->start_time / store.chunkSeconds();
    std::set<std::uint32_t> buckets;
    for (const auto& item : expected)
      buckets.insert(item.first);
    for (const auto& name : list_files())
    {
      const auto bucket = parse_bucket(name);
      if (bucket && *bucket >= first)
        buckets.insert(*bucket);
    }

    std::map<std::int32_t, std::shared_ptr<typename Store::Partition>> partitions;
    for (const auto bucket : buckets)
    {
      const auto pos = expected.find(bucket);
      const std::uint64_t min_version = (pos == expected.end() ? 0 : pos->second);
      std::vector<std::pair<std::int32_t, typename Store::ChunkPtr>> chunks;
      const auto version = read_bucket(bucket, store.chunkSeconds(), min_version, chunks);
      if (!version)
      {
        stats.problems.push_back("Damaged, missing or outdated file " + bucket_file(bucket));
        state->missing.insert(bucket);
        continue;
      }
      state->versions[bucket] = *version;
      state->version = std::max(state->version, *version);
      for (auto& chunk : chunks)
      {
        auto& partition = partitions[chunk.first];
        if (!partition)
          partition = std::make_shared<typename Store::Partition>();
        partition->push_back(std::move(chunk.second));
      }
    }
    state->partitions.insert(partitions.begin(), partitions.end());

    itsSavedVersions = state->versions;
    store.state(state);
    stats.restored = true;
    return stats;
  }

  // For tests: called before each change in the directory, may throw
  std::function<void()> test_hook;

 private:
  struct Header
  {
    std::array<char, 8> magic{{'O', 'B', 'S', 'C', 'H', 'N', 'K', '1'}};
    std::uint32_t crc = 0;  // of the header with zero here, and of the rest of the file
    std::uint32_t type_id = Traits::type_id;
    std::uint32_t row_size = sizeof(Row);
    std::uint32_t chunk_seconds = 0;
    std::uint32_t bucket = 0;
    std::uint32_t partitions = 0;
    std::uint64_t version = 0;
    std::uint64_t rows = 0;
  };
  static_assert(sizeof(Header) == 48);

  struct IndexEntry
  {
    std::int32_t partition;
    std::uint32_t rows;
  };

  struct Manifest
  {
    std::array<char, 8> magic{{'O', 'B', 'S', 'M', 'A', 'N', 'I', '1'}};
    std::uint32_t crc = 0;
    std::uint32_t type_id = Traits::type_id;
    std::uint32_t row_size = sizeof(Row);
    std::uint32_t chunk_seconds = 0;
    std::uint32_t start_time = 0;
    std::uint32_t mark = 0;
    std::uint32_t has_mark = 0;
    std::uint32_t entries = 0;
    std::uint64_t version = 0;
  };
  static_assert(sizeof(Manifest) == 48);

  struct ManifestEntry
  {
    std::uint32_t bucket;
    std::uint32_t missing;
    std::uint64_t version;  // zero if there is no file
  };
  static_assert(sizeof(ManifestEntry) == 16);

  [[noreturn]] static void fail(const std::string& message, const std::string& name)
  {
    throw std::system_error(errno, std::generic_category(), message + ": " + name);
  }

  class File
  {
   public:
    File(std::string name, int flags) : itsName(std::move(name))
    {
      itsFd = ::open(itsName.c_str(), flags | O_CLOEXEC, 0644);
      if (itsFd < 0)
        fail("Failed to open", itsName);
    }
    ~File() { ::close(itsFd); }
    File(const File&) = delete;
    File(File&&) = delete;
    File& operator=(const File&) = delete;
    File& operator=(File&&) = delete;

    int fd() const { return itsFd; }

    std::uint64_t size() const
    {
      struct stat info = {};
      if (::fstat(itsFd, &info) != 0)
        fail("Failed to stat", itsName);
      return info.st_size;
    }
    void write(const void* data, std::size_t size)
    {
      const auto* pos = static_cast<const char*>(data);
      while (size > 0)
      {
        const auto n = ::write(itsFd, pos, size);
        if (n < 0 && errno == EINTR)
          continue;
        if (n <= 0)
          fail("Failed to write", itsName);
        pos += n;
        size -= n;
      }
    }
    bool read(void* data, std::size_t size)
    {
      auto* pos = static_cast<char*>(data);
      while (size > 0)
      {
        const auto n = ::read(itsFd, pos, size);
        if (n < 0 && errno == EINTR)
          continue;
        if (n <= 0)
          return false;
        pos += n;
        size -= n;
      }
      return true;
    }
    void sync()
    {
      if (::fsync(itsFd) != 0)
        fail("Failed to sync", itsName);
    }

   private:
    std::string itsName;
    int itsFd = -1;
  };

  static std::uint32_t crc(std::uint32_t sum, const void* data, std::size_t size)
  {
    // zlib would return the initial value for a null pointer
    return size == 0 ? sum : ::crc32_z(sum, static_cast<const Bytef*>(data), size);
  }

  std::string bucket_file(std::uint32_t bucket) const
  {
    return itsDir + "/" + std::to_string(bucket) + ".chunk";
  }

  // Only names written by this class are accepted
  static std::optional<std::uint32_t> parse_bucket(const std::string& name)
  {
    const auto pos = name.find(".chunk");
    if (pos == 0 || pos > 10 || pos + 6 != name.size() ||
        name.find_first_not_of("0123456789") != pos)
      return {};
    const auto value = std::stoull(name.substr(0, pos));
    if (value > std::numeric_limits<std::uint32_t>::max() ||
        std::to_string(value) != name.substr(0, pos))
      return {};
    return static_cast<std::uint32_t>(value);
  }

  std::vector<std::string> list_files() const
  {
    std::unique_ptr<DIR, int (*)(DIR*)> dir(::opendir(itsDir.c_str()), ::closedir);
    if (!dir)
      fail("Failed to read directory", itsDir);
    std::vector<std::string> names;
    while (const auto* entry = ::readdir(dir.get()))
      names.emplace_back(entry->d_name);
    return names;
  }

  void hook() const
  {
    if (test_hook)
      test_hook();
  }

  void sync_directory()
  {
    hook();
    File(itsDir, O_RDONLY | O_DIRECTORY).sync();
  }

  template <typename Writer>
  void replace_file(const std::string& name, const Writer& writer)
  {
    const auto tmp = name + ".tmp";
    hook();
    {
      File file(tmp, O_WRONLY | O_CREAT | O_TRUNC);
      writer(file);
      hook();
      file.sync();
    }
    hook();
    if (::rename(tmp.c_str(), name.c_str()) != 0)
      fail("Failed to rename", tmp);
  }

  std::size_t write_bucket(const typename Store::State& state,
                           std::uint32_t chunk_seconds,
                           std::uint32_t bucket,
                           std::uint64_t version)
  {
    Header header;
    header.chunk_seconds = chunk_seconds;
    header.bucket = bucket;
    header.version = version;
    std::vector<IndexEntry> index;
    std::vector<typename Store::ChunkPtr> chunks;
    for (const auto& partition : state.partitions)
    {
      const auto pos = Store::lower_bound(*partition.second, bucket);
      if (pos == partition.second->end() || (*pos)->bucket != bucket || (*pos)->rows.empty())
        continue;
      index.push_back({partition.first, static_cast<std::uint32_t>((*pos)->rows.size())});
      chunks.push_back(*pos);
      header.rows += (*pos)->rows.size();
    }
    header.partitions = index.size();

    auto sum = crc(0, &header, sizeof(header));
    sum = crc(sum, index.data(), index.size() * sizeof(IndexEntry));
    for (const auto& chunk : chunks)
      sum = crc(sum, chunk->rows.data(), chunk->rows.size() * sizeof(Row));
    header.crc = sum;

    replace_file(bucket_file(bucket),
                 [&](File& file)
                 {
                   file.write(&header, sizeof(header));
                   file.write(index.data(), index.size() * sizeof(IndexEntry));
                   for (const auto& chunk : chunks)
                     file.write(chunk->rows.data(), chunk->rows.size() * sizeof(Row));
                 });
    return sizeof(header) + index.size() * sizeof(IndexEntry) + header.rows * sizeof(Row);
  }

  // Returns the version of the file, or nothing if the file cannot be used
  std::optional<std::uint64_t> read_bucket(
      std::uint32_t bucket,
      std::uint32_t chunk_seconds,
      std::uint64_t min_version,
      std::vector<std::pair<std::int32_t, typename Store::ChunkPtr>>& chunks) const
  {
    const auto name = bucket_file(bucket);
    if (::access(name.c_str(), R_OK) != 0)
      return {};
    File file(name, O_RDONLY);
    const auto size = file.size();

    const Header wanted;
    Header header;
    if (!file.read(&header, sizeof(header)) || header.magic != wanted.magic ||
        header.type_id != wanted.type_id || header.row_size != wanted.row_size ||
        header.chunk_seconds != chunk_seconds || header.bucket != bucket ||
        header.version < min_version)
      return {};

    // The sizes are not used for allocations before they are known to match the file
    if (header.rows > size / sizeof(Row) ||
        size != sizeof(header) + header.partitions * sizeof(IndexEntry) + header.rows * sizeof(Row))
      return {};

    const auto expected_crc = header.crc;
    header.crc = 0;
    auto sum = crc(0, &header, sizeof(header));

    std::vector<IndexEntry> index(header.partitions);
    if (!file.read(index.data(), index.size() * sizeof(IndexEntry)))
      return {};
    sum = crc(sum, index.data(), index.size() * sizeof(IndexEntry));

    std::uint64_t rows_left = header.rows;
    for (const auto& entry : index)
    {
      if (entry.rows > rows_left)
        return {};
      rows_left -= entry.rows;
      std::vector<Row> rows(entry.rows);
      if (!file.read(rows.data(), rows.size() * sizeof(Row)))
        return {};
      sum = crc(sum, rows.data(), rows.size() * sizeof(Row));
      chunks.emplace_back(entry.partition, Store::make_chunk(bucket, std::move(rows)));
    }
    if (rows_left != 0 || sum != expected_crc)
      return {};
    return header.version;
  }

  void write_manifest(const typename Store::State& state, std::uint32_t chunk_seconds)
  {
    std::map<std::uint32_t, ManifestEntry> entries;
    for (const auto& item : state.versions)
      entries[item.first] = {item.first, 0, item.second};
    for (const auto bucket : state.missing)
    {
      auto& entry = entries[bucket];
      entry.bucket = bucket;
      entry.missing = 1;
    }
    std::vector<ManifestEntry> list;
    for (const auto& item : entries)
      list.push_back(item.second);

    Manifest manifest;
    manifest.chunk_seconds = chunk_seconds;
    manifest.start_time = state.start_time;
    manifest.mark = state.mark.value_or(0);
    manifest.has_mark = (state.mark ? 1 : 0);
    manifest.entries = list.size();
    manifest.version = state.version;
    manifest.crc =
        crc(crc(0, &manifest, sizeof(manifest)), list.data(), list.size() * sizeof(ManifestEntry));

    replace_file(itsDir + "/manifest",
                 [&](File& file)
                 {
                   file.write(&manifest, sizeof(manifest));
                   file.write(list.data(), list.size() * sizeof(ManifestEntry));
                 });
  }

  bool read_manifest(std::uint32_t chunk_seconds,
                     typename Store::State& state,
                     std::map<std::uint32_t, std::uint64_t>& expected) const
  {
    const auto name = itsDir + "/manifest";
    if (::access(name.c_str(), R_OK) != 0)
      return false;
    File file(name, O_RDONLY);
    const Manifest wanted;
    Manifest manifest;
    if (!file.read(&manifest, sizeof(manifest)) || manifest.magic != wanted.magic ||
        manifest.type_id != wanted.type_id || manifest.row_size != wanted.row_size ||
        manifest.chunk_seconds != chunk_seconds ||
        file.size() != sizeof(manifest) + manifest.entries * sizeof(ManifestEntry))
      return false;
    std::vector<ManifestEntry> list(manifest.entries);
    if (!file.read(list.data(), list.size() * sizeof(ManifestEntry)))
      return false;
    const auto expected_crc = manifest.crc;
    manifest.crc = 0;
    if (crc(crc(0, &manifest, sizeof(manifest)),
            list.data(),
            list.size() * sizeof(ManifestEntry)) != expected_crc)
      return false;

    state.start_time = manifest.start_time;
    state.version = manifest.version;
    if (manifest.has_mark != 0)
      state.mark = manifest.mark;
    for (const auto& entry : list)
    {
      if (entry.version != 0)
        expected[entry.bucket] = entry.version;
      if (entry.missing != 0)
        state.missing.insert(entry.bucket);
    }
    return true;
  }

  // Expired buckets, and temporary files of interrupted saves. The snapshot is already valid, hence
  // failures do not matter: the files are ignored in a restore, and removed later.
  void remove_unused(const typename Store::State& state)
  {
    for (const auto& name : list_files())
    {
      const auto bucket = parse_bucket(name);
      const bool unused = (bucket && state.versions.count(*bucket) == 0);
      const bool temporary =
          (name.size() > 4 && name.compare(name.size() - 4, 4, ".tmp") == 0 &&
           (name == "manifest.tmp" || parse_bucket(name.substr(0, name.size() - 4))));
      if (unused || temporary)
      {
        hook();
        ::unlink((itsDir + "/" + name).c_str());
      }
      if (unused)
        itsSavedVersions.erase(*bucket);
    }
  }

  std::string itsDir;
  File itsLock;
  std::map<std::uint32_t, std::uint64_t> itsSavedVersions;
  typename Store::StatePtr itsSavedState;
};

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
