# Observation engine developer guide

This guide is for developers who change `smartmet-engine-observation`, or write plugins
that use it. It explains how a request travels from `values(settings)` to a database or a
cache, how tables are routed to database drivers, how the caches are filled and trimmed,
how stations are chosen, and the rules for keeping the plugin interface compatible.

Related documents:

* [CLAUDE.md](../CLAUDE.md): architecture summary and source groups.
* [FEATURES.md](../FEATURES.md): the feature inventory.
* [Configuring-Observation-Engine.md](Configuring-Observation-Engine.md),
  [Configuring-Observation-Parameters.md](Configuring-Observation-Parameters.md),
  [How-To-Add-Weather-Stations.md](How-To-Add-Weather-Stations.md): the configuration
  reference.
* The spine [developer guide](https://github.com/fmidev/smartmet-library-spine/blob/master/docs/developer-guide.md)
  (engine lifecycle, binary compatibility).

## Contents

1. [What the engine does](#1-what-the-engine-does)
2. [Building and testing](#2-building-and-testing)
3. [Layers](#3-layers)
4. [A request](#4-a-request)
5. [Database drivers and table routing](#5-database-drivers-and-table-routing)
6. [Caches](#6-caches)
7. [Stations](#7-stations)
8. [Station types, parameters and the DB registry](#8-station-types-parameters-and-the-db-registry)
9. [The plugin API](#9-the-plugin-api)
10. [Binary compatibility](#10-binary-compatibility)
11. [Known pitfalls](#11-known-pitfalls)

---

## 1. What the engine does

The engine answers "give me these parameters for these stations between these times" for
station observations, lightning, mobile and external observations (NetAtmo, RoadCloud,
FMI IoT, TAPSI), magnetometer data, radiosoundings and more. It:

* resolves places, coordinates, bounding boxes and station identifiers into stations;
* maps parameter names to database measurands per station type;
* routes each query to a **database driver** (PostgreSQL, SpatiaLite, Oracle through
  delfoi, or a dummy);
* serves recent data from **caches** (SpatiaLite or PostgreSQL on disk, plus in-memory
  caches), which background threads keep filled from the databases;
* returns `TS::TimeSeriesVectorPtr` for the timeseries-style plugins, and implements
  `makeQuery()` for the WFS stored queries.

Its main users are the timeseries, wfs, edr and wms plugins.

## 2. Building and testing

```bash
make                 # observation.so
make test            # Catch2 tests in test/
make test-headers    # every header compiles on its own
cd test && make ObservationMemoryCacheTest && ./ObservationMemoryCacheTest
```

The unit tests need `../observation.so` and an installed geonames engine
(`/usr/share/smartmet/engines/geonames.so`). The engine's behaviour against real data is
tested by the timeseries, wfs and edr plugin suites, which run against SQLite, a local
PostgreSQL test database, or (at FMI) Oracle. `cnf/db_registry/` and `cnf/stations.*` are
the test registry and station files.

The station file used by the tests comes from the `smartmet-test-data` package. If
observation tests fail oddly, first check that the packaged `stations.txt` is intact
(`rpm -V smartmet-test-data`).

## 3. Layers

```
Engine (pure virtual API)              DisabledEngine (empty answers when not configured)
  └─ EngineImpl
       ├─ EngineParameters             configuration, station types, parameter map,
       │                               StationInfo (shared, AtomicSharedPtr), shared caches
       └─ DatabaseDriverProxy          routes each call to a driver by table and time
            └─ DatabaseDriverContainer
                 ├─ PostgreSQLDatabaseDriverForFmiData / ForMobileData
                 ├─ SpatiaLiteDatabaseDriver
                 ├─ Oracle drivers (loaded from delfoi via DatabaseDriverFactory)
                 └─ DummyDatabaseDriver
                 each with ObservationCacheAdmin* → caches:
                      SpatiaLiteCache / PostgreSQLCache (disk)
                      MemoryCache (memory with snapshots on disk)
                      ObservationMemoryCache, FlashMemoryCache (memory)
                      DummyCache, ObservationCacheProxy
```

## 4. A request

`EngineImpl::values(settings)`:

1. **Adjust the settings** (`beforeQuery()`): a parameter which is not configured for any
   station type is an error; one configured only for other station types is dropped
   (remembering its position, so the result keeps the requested column order with a
   missing column), and
   limit `stationgroups` to the groups the station type allows (a caller cannot add
   groups).
2. **Choose the driver** (§5) by the station type's table and the requested period.
3. **The driver**:
   * checks that every parameter is known for the station type (`parameterSanityCheck`);
   * applies the station type's default `data_quality` filter unless the request has
     one;
   * **cache or database**: if the station type is cached and the cache covers the
     **whole** requested interval (`dataAvailableInCache()`), the answer comes from the
     cache (`valuesFromCache()`); otherwise from the database;
   * resolves the stations (§7), runs the query, and builds the time series in the
     requested time zone with the requested time step.
4. The result is a `TS::TimeSeriesVectorPtr`, one series per parameter.

`Settings` (see `Settings.h`) carries the locations (`taggedLocations`, `taggedFMISIDs`,
WKT area, bounding box), `parameters`, `stationtype` and `stationgroups`, `starttime` /
`endtime` (default: the last 24 hours), `timestep`, `wantedtime`, `hours` / `weekdays`,
`numberofstations` (1) and `maxdistance` (50 km), `dataFilter`, `timezone`,
`useDataCache` (true), `preventDatabaseQuery`, and the request limits.

The request limits are checked while the rows are read: `maxlocations`, `maxtimes` and
`maxelements` against the distinct stations, distinct observation times and rows read
from the database. For `observation_data` the number of rows is also estimated before the
query (`MeasurandPeriods`): the period from `starttime` to `endtime`, which the plugins
widen by the aggregation intervals, divided by the nominal interval of each measurand
(`aggregate_period` in `measurands_v1`, for example PT1M for TA_PT1M_AVG), times the
number of stations. A request whose estimate exceeds `maxelements` is rejected without
running the query. The SQL does not filter by the time step, so aggregated and subsampled
requests read every raw value. PostgreSQL results estimated larger than 100000 rows, or
of unknown size, are streamed so that an exceeded limit cancels the query.

## 5. Database drivers and table routing

Drivers are declared in `database_driver_info`:

```
database_driver_info:
(
  { name = "postgresql_replica_fmi_observations";
    tables = ["observation_data:28", "weather_data_qc:28", "flash_data:28"];
    caches = ["spatialite_common_cache:observation_data,weather_data_qc,flash_data"];
    active = true; },
  { name = "postgresql_master_fmi_observations";
    tables = ["weather_data_qc:800", "observation_data", "flash_data", "measurand"];
    caches = [];
    active = true; },
  { name = "oracle_fmi_observations";
    tables = ["weather_data_qc", "radiosounding", "stuk_radionuclide", "aviobs"];
    caches = [];
    active = true; }
);
```

* The **name** selects the implementation (`postgresql_…`, `spatialite_…`, `oracle_…`,
  and the FMI-data, mobile and magnetometer variants); `active = false` skips it.
* **`tables`** lists what the driver serves. `table:N` limits it to data from the last `N`
  days.
* **`caches`** lists the caches this driver owns and fills, as
  `cache-name:table,table,…`; empty means no cache.
* The settings of each driver and cache are not in these groups but in
  `database_info.connect_info.<name>` (the database connection, or the `spatialiteFile`
  of a SpatiaLite cache) and `database_info.common_info.<name>` (update intervals, cache
  durations, pool sizes, SQLite settings), read by `DatabaseDriverInfo`. The top-level
  `quiet` is the default of each driver's `quiet`. See
  [Configuring-Observation-Engine.md](Configuring-Observation-Engine.md).

**Routing** (`DatabaseDriverContainer::resolveDriver(table, start, end)`): the drivers for
the table are sorted by their day limit, and the first one whose window
`[now − N days, now]` contains the request's **start time** takes the **whole** request. A
driver without a limit is the fallback. Without a start or end time, the first driver is
used. In the example, a query for the last week of `observation_data` goes to the replica
(and its cache), and a query that starts two months ago goes to the master database, even
for the part that is recent. If no driver is active at all, a dummy driver serves every
table.

## 6. Caches

Each cache-owning driver runs **update threads** (`ObservationCacheAdminBase`), one per
data kind, every `finCacheUpdateInterval` seconds (FMI observations),
`extCacheUpdateInterval` (road and foreign stations), `flashCacheUpdateInterval`
(lightning), the `roadCloud`, `netAtmo`, `fmiIoT` and `tapsiQc` intervals of the mobile
driver, and `magnetometerCacheUpdateInterval` and `stationsCacheUpdateInterval`. An
interval of 0 disables the updates of that kind. These are driver settings in
`database_info.common_info.<driver>`. An update:

1. asks the cache for its latest data time and modification time, and subtracts
   `updateExtraInterval` to catch rows that arrived late. Once every
   `updateReconciliationInterval` minutes (`updateModifiedSince()`) it starts instead from the
   beginning of the last interval, since rows are stamped with the start time of their
   transaction but become visible only at commit;
2. reads the newer rows from the database, in chunks of `finCacheUpdateSize` hours when the
   gap is large (after a restart);
3. inserts them (`fillDataCache()`, `fillMovingLocationsCache()`);
4. trims the disk cache to `finCacheDuration` hours and the memory cache to
   `finMemoryCacheDuration` hours (`cleanDataCache()`), and likewise for the other kinds.

At start, the driver's `init()` runs one update of every cache in parallel
(`startInitialCacheUpdates()`), loads the stations from the database if the stations file
was missing, **waits for all of it**, and only then starts the periodic update threads. The
engine's `init()`, and so every plugin waiting in `getEngine()`, waits with it.
`disableAllCacheUpdates` (a driver setting) stops the updates, which is useful with a
prepared test cache. A cache file that is read-only while updates are enabled is
refused at start. "Fake cache" settings let a cache emulate data periods for
tests.

**`MemoryCache`** (cache name prefix `memory_`) is an alternative to the SpatiaLite cache which
has no database: all data is in memory, and is saved to snapshot files. It supports
`observation_data` and `weather_data_qc` (`ObservationChunkCache`, queries in
`ObservationChunkQuery`) and lightning (`FlashChunkCache`). They share these parts:

* `ChunkStore` holds sorted rows in immutable chunks, one for each partition and time bucket
  (station and 3 hours, or 24 hours of all lightning). An update makes new versions of the chunks
  it changes, and publishes them all with one atomic pointer swap, so queries never wait and see
  either all or none of an update. The store knows from which modification time the next update must continue (the *mark*),
  and which buckets are *missing* because their file was damaged.
* `ChunkSnapshot` saves the changed buckets, one file for each, at most every `snapshotInterval`
  seconds and at shutdown. The files are written to temporary files, synced and renamed, and the
  manifest with the mark is written last. `PersistentStore` combines a store and its snapshots.
  If the server crashes, the manifest at worst promises too little, and some changes are read again from the database. The files are read to memory,
  never memory mapped. If a file is damaged, the cache reports no latest modification time, which
  makes the next update read the whole cache duration, and until then requests for the missing
  buckets go to the database.
* `ComparisonCache` runs a memory cache next to another cache to validate it (setting
  `compareWith`). `ObservationCacheFactory` creates it instead of giving the table to either one.

The **memory caches** (`ObservationMemoryCache`, `FlashMemoryCache`) sit in front of the
disk cache for the most recent hours. The **station resolution caches** are shared by all
drivers: the nearest-station candidates are cached in the single `StationInfo`
(`cache.nearestStationsCacheSize`, default 100000), and the places resolved from geoids in
`EngineParameters` (`cache.geoIdCacheSize`, default 10000). The PostgreSQL drivers also
share a cache of query results in `EngineParameters` (`cache.queryResultBaseCacheSize`,
default 1000).

## 7. Stations

`StationInfo` is the station registry: loaded from `serializedStationsFile` (if the file
is missing or empty, the registry starts empty and a cache-owning driver loads the
stations from the database during its start-up), with a NearTree for nearest-station searches and
indexes by fmisid, WMO, LPNN, RWSID and WSI. It is replaced atomically on
`reloadStations()` (`Fmi::AtomicSharedPtr`), so queries never see a half-built registry.

`translateToFMISID()` turns the request's locations into a list of tagged fmisids:

1. **Explicit identifiers** (`fmisid=`, `wmo=`, `lpnn=`, `wsi=`, geoids) are taken as they
   are.
2. **A bounding box** gives every station inside it.
3. **Places and coordinates** become nearest-station searches: the stations within
   `maxdistance` of the point, sorted by distance (ties by station id, so results are
   deterministic), filtered to the requested station groups and to stations in use during
   the requested period, up to `numberofstations`. When the data comes from a cache,
   `nearestStationExtraCandidates` (3) extra candidates are fetched, so that stations
   lacking the requested parameters can be skipped without reducing the count. If the place itself is a
   station (geonames stores fmisids as alternative names) and that station is usable, it is
   used directly.
4. **A station named explicitly is never substituted.** If the caller asked for
   `fmisid=100963` and that station has no data for the station type or period, the result
   for it is empty. It is not replaced by the nearest other station, even though the same
   id also arrives as a nearest-station search.

The candidate search depends only on the geometry, not on the time or the groups, which is
why its results can be cached.

## 8. Station types, parameters and the DB registry

* **`stationtypes`** lists the valid station types; **`stationtypelist`** (used by all
  drivers) configures each in a group with `stationtype`, `stationGroups`, `producerIds`,
  `databaseTableName`, and `useCommonQueryMethod` (query the generic
  `observation_data`-style table instead of a type-specific one). The mobile and external
  station types (`roadcloud`, `teconer`, `netatmo`, `fmi_iot`, `tapsi_qc`) need exactly
  their producer id here. Without `producerIds` a common query method station type takes
  its producer ids from the same named producer group of the database
  (`ProducerGroups`, read once in `EngineImpl::init()`, applied by
  `DatabaseDriverBase::updateProducers()`); with no ids the data is not filtered by
  producer. Whether a station type is served from a cache depends on the
  `caches` of the drivers (§5).
* **`parameters`** maps each parameter name to a measurand per station type (see
  Configuring-Observation-Parameters.md). `isParameter()`, `getParameterId()` and
  `isParameterVariant()` answer from this map.
* **The DB registry** (`dbRegistryFolderPath`, `cnf/db_registry/*.conf`) describes the
  database tables for `makeQuery()` (the WFS stored queries): column names, types and
  methods.
* Data quality filters default per station type and can be overridden with
  `data_quality` in the request's data filter.

## 9. The plugin API

Plugins get the engine with `reactor->getEngine<Engine::Observation::Engine>("observation")`.
If the engine has no configuration file name, or its configuration sets `disabled = true`,
they get a `DisabledEngine` that returns empty results (`makeQuery()` throws). See
[Disabling the engine](Configuring-Observation-Engine.md#disabling-the-engine).

| Call | Purpose |
|------|---------|
| `values(settings)`, `values(settings, timeSeriesOptions)` | Time series for the requested stations and parameters. |
| `makeQuery(queryBase)` | DB-registry-driven queries for WFS. |
| `getFlashCount()`, `observablePropertyQuery()` | Lightning counts; observable properties for WFS metadata. |
| `getStations()`, `getStationsByArea()`, `getStationsByBoundingBox()`, `translateToFMISID()` | Station lookups. |
| `isParameter()`, `isParameterVariant()`, `getParameterId()`, `getValidStationTypes()`, `isValidStationType()` | Parameter and station type checks. |
| `getProducerInfo()`, `getParameterInfo()`, `getStationInfo()`, `metaData()`, `getMeasurandInfo()`, `getLatestDataUpdateTime()` | Metadata and admin tables. |
| `reloadStations()`, `ready()`, `getGeonames()`, `dbRegistry()` | Maintenance and accessors. |
| `getSensors(SensorOptions)` | The sensors of stations per parameter (`Sensors.h`), see below. |
| `getDerivedParameters(stationtype)` | Derived parameters (`smartsymbol`, `feelslike`, `windcompass8` etc.) whose source parameters are configured for the station type. |

**Sensors.** The sensor numbers of a parameter differ between stations, so
`getSensors()` lists them per station, parameter and sensor: the sensor number, whether it
is the default one (`measurand_no = 1`, the values of a parameter requested without a
sensor number), the configuration period, the first and last data and the number of
values. `SensorOptions` gives the producer, optional stations (`fmisids`), parameter names
of the producer and the period (the current time by default); unknown parameters throw. The
source of the producer decides how the sensors are found:

* the PostgreSQL FMI driver (`observation_data_r1`) reads the metadata of the database
  (`observation_v1`, `observation_configuration_v1` and `value_submeasurands_v1`, storages
  462, 482 and 483 as in the view of the observations),
* the SpatiaLite cache (`observation_data`) aggregates the cached observations of the period,
* other sources (road and foreign stations in `weather_data_qc`, the Oracle drivers of
  delfoi, `DisabledEngine`) answer `available = false` with a note.

No part of the options reaches the databases unvalidated, and the call does not go through
`makeQuery()`.

**Admin and info requests.** The engine registers the table requests `obsproducers`,
`obsparameters`, `stations` and `obssensors` as public (also available through `/info`),
and `reloadstations`, which requires authentication. `obssensors` takes `producer`
(required), `fmisid`, `param`, `starttime`, `endtime` and `timeformat`, for example
`/info?what=obssensors&producer=observations_fmi&fmisid=100971&param=ta`.

## 10. Binary compatibility

`Engine` is an abstract class of virtual methods, and plugins call through its vtable.
Add new virtual methods **at the end** of `Engine`; never insert, reorder or remove them.
A method added later, such as `getFlashGeneration()` or `getSensors()`, may have a default
body in `Engine` so that `DisabledEngine` and other implementations need not override it;
`getDerivedParameters()` is pure virtual, so both `EngineImpl` and `DisabledEngine`
implement it.

Every non-static member function of `Engine` must be either pure virtual or defined
completely inside `Engine.h`. A plugin calls the engine through the vtable or through code
compiled into the plugin itself, so it never needs a symbol from `observation.so`. A
non-virtual method defined in `Engine.cpp` would leave the plugin with an undefined symbol,
which resolves only if `observation.so` happens to be loaded before the plugin with its
symbols visible, and which fails the plugin's own unresolved-symbol check. The exceptions
are the static `create()` and the protected constructor: only code inside `observation.so`
(`engine_class_creator()` and the derived classes) calls them.

Changing the layout of `Settings`, `QueryBase` or the other types plugins
construct is also an ABI change. Release the engine and the plugins that use it together,
and bump their `Requires:`. An old plugin calling a shifted vtable slot does not fail to
load; it calls the wrong method.

## 11. Known pitfalls

* **Routing is by start time.** A request whose start lies outside a fast driver's window
  goes entirely to the slower one (and bypasses that driver's cache), even for the recent
  part.
* **The cache must cover the whole interval.** A request that starts one hour before the
  cache begins goes to the database for all of it.
* **Explicit stations are never replaced** (§7). An explicit `fmisid` with no data gives an
  empty result, by design.
* **Start-up waits for the caches.** The engine's initialisation includes one full cache
  update (§6); after a long downtime, with long cache durations or a slow database, that
  is the whole server's start-up time.
* **The Oracle drivers come from delfoi at run time.** A server without
  `smartmet-library-delfoi` cannot use `oracle_…` drivers, and the failure appears only
  when the driver is created.
* **Pure virtual API** (§10).
