%define DIRNAME observation
%define LIBNAME smartmet-%{DIRNAME}
%define SPECNAME smartmet-engine-%{DIRNAME}
Summary: SmartMet Observation Engine
Name: %{SPECNAME}
Version: 26.12.28
Release: 2%{?dist}.fmi
License: MIT
Group: SmartMet/Engines
URL: https://github.com/fmidev/smartmet-engine-observation
Source0: %{name}.tar.gz
BuildRoot: %{_tmppath}/%{name}-%{version}-%{release}-root-%(%{__id_u} -n)

# https://fedoraproject.org/wiki/Changes/Broken_RPATH_will_fail_rpmbuild
%global __brp_check_rpaths %{nil}

%if 0%{?rhel} && 0%{rhel} < 9
%define smartmet_boost boost169
%else
%define smartmet_boost boost
%endif

%define smartmet_fmt_min 12.0.0
%define smartmet_fmt_max 13.0.0
%define smartmet_fmt fmt-libs >= %{smartmet_fmt_min}, fmt-libs < %{smartmet_fmt_max}
%define smartmet_fmt_devel fmt-devel >= %{smartmet_fmt_min}, fmt-devel < %{smartmet_fmt_max}

BuildRequires: %{smartmet_boost}-devel
BuildRequires: bzip2-devel
BuildRequires: %{smartmet_fmt_devel}
BuildRequires: gcc-c++
BuildRequires: gdal312-devel
BuildRequires: libatomic
BuildRequires: make
BuildRequires: rpm-build
BuildRequires: smartmet-engine-geonames-devel >= 26.12.3-2
BuildRequires: smartmet-library-locus-devel >= 26.12.3
BuildRequires: smartmet-library-macgyver-devel >= 26.12.11
BuildRequires: smartmet-library-spine-devel >= 26.12.3
BuildRequires: smartmet-library-timeseries-devel >= 26.12.21
BuildRequires: sqlite3pp-devel >= 1.0.9
BuildRequires: curl-devel >= 7.61.0
BuildRequires: smartmet-utils-devel >= 26.10.15
BuildRequires: zlib-devel
Requires: %{smartmet_boost}-iostreams
Requires: %{smartmet_boost}-locale
Requires: %{smartmet_boost}-serialization
Requires: %{smartmet_boost}-system
Requires: %{smartmet_boost}-thread
Requires: %{smartmet_fmt}
Requires: gdal312-libs
Requires: libatomic
Requires: smartmet-engine-geonames >= 26.12.3-2
Requires: smartmet-library-locus >= 26.12.3
Requires: smartmet-library-macgyver >= 26.12.11
Requires: smartmet-library-spine >= 26.12.3
Requires: smartmet-library-timeseries >= 26.12.21
Requires: smartmet-server >= 26.12.3
Requires: unixODBC

%if 0%{?rhel} && 0%{rhel} == 8
Requires: libpqxx >= 1:7.7.0, libpqxx < 1:7.8.0
BuildRequires: libpqxx-devel >= 1:7.7.0, libpqxx-devel < 1:7.8.0
#TestRequires: libpqxx-devel >= 1:7.7.0, libpqxx-devel < 1:7.8.0
%else
%if 0%{?rhel} && 0%{rhel} == 9
Requires: libpqxx >= 1:7.9.0, libpqxx < 1:7.10.0
BuildRequires: libpqxx-devel >= 1:7.9.0, libpqxx-devel < 1:7.10.0
#TestRequires: libpqxx-devel >= 1:7.9.0, libpqxx-devel < 1:7.10.0
%else
%if 0%{?rhel} && 0%{rhel} >= 10
Requires: libpqxx >= 1:7.10.0, libpqxx < 1:7.11.0
BuildRequires: libpqxx-devel >= 1:7.10.0, libpqxx-devel < 1:7.11.0
#TestRequires: libpqxx-devel >= 1:7.10.0, libpqxx-devel < 1:7.11.0
%else
Requires: libpqxx
BuildRequires: libpqxx-devel
#TestRequires: libpqxx-devel
%endif
%endif
%endif

%if 0%{?rhel} && 0%{rhel} >= 8
Requires: sqlite-libs >= 3.22.0
BuildRequires: sqlite-devel >= 3.22.0
BuildRequires: libspatialite50-devel
BuildRequires: librttopo-devel
#TestRequires: libspatialite50-devel
#TestRequires: librttopo-devel
#TestRequires: sqlite-devel >= 3.22.0
%if 0%{?rhel} && 0%{rhel} >= 9
#TestRequires: catch2-devel >= 2.1.3
%else
#TestRequires: catch-devel >= 2.1.3
%endif
%else
BuildRequires: libspatialite-devel
BuildRequires: librttopo-devel
Requires: sqlite-libs >= 3.22.0
BuildRequires: sqlite-devel >= 3.22.0
#TestRequires: catch2-devel
%endif

Obsoletes: smartmet-brainstorm-obsengine < 16.11.1
Obsoletes: smartmet-brainstorm-obsengine-debuginfo < 16.11.1
#TestRequires: make
#TestRequires: gcc-c++
#TestRequires: gdal312-devel
#TestRequires: bzip2-devel
#TestRequires: zlib-devel
#TestRequires: smartmet-engine-geonames-devel >= 26.12.3-2
#TestRequires: smartmet-library-macgyver-devel >= 26.12.3
#TestRequires: smartmet-library-timeseries >= 26.12.21
#TestRequires: smartmet-library-timeseries-devel >= 26.12.21
#TestRequires: smartmet-library-spine >= 26.12.3
#TestRequires: smartmet-test-data >= 26.10.19

Requires: libspatialite50
BuildRequires: libspatialite50-devel
#TestRequires: libspatialite50-devel
# pkg-config for libspatialite wants these
BuildRequires: minizip-devel
BuildRequires: freexl-devel
BuildRequires: proj97-devel
Requires: proj97
BuildRequires: libxml2-devel
#TestRequires: minizip-devel
#TestRequires: freexl-devel
#TestRequires: proj97-devel
#TestRequires: libxml2-devel
#TestRequires: sqlite-devel
#TestRequires: sqlite3pp-devel

%description
SmartMet engine for fetching observations from the climate database (cldb).

%package -n %{SPECNAME}-devel
Summary: SmartMet %{SPECNAME} development headers
Group: SmartMet/Development
Requires: %{SPECNAME} = %{version}-%{release}
Requires: smartmet-library-spine-devel >= 26.12.3
Requires: smartmet-library-macgyver-devel
Requires: smartmet-library-timeseries-devel
Requires: %{smartmet_boost}-devel
Requires: %{smartmet_fmt_devel}
Requires: sqlite3pp-devel
Requires: sqlite-devel
Requires: libspatialite50-devel
Obsoletes: smartmet-brainstorm-obsengine-devel < 16.11.1
%description -n %{SPECNAME}-devel
SmartMet %{SPECNAME} development headers.

%prep
rm -rf $RPM_BUILD_ROOT

%setup -q -n %{SPECNAME}

%build -q -n %{SPECNAME}
make %{_smp_mflags}

%install
%makeinstall

%post
/sbin/ldconfig

%clean
rm -rf $RPM_BUILD_ROOT

%files -n %{SPECNAME}
%defattr(0775,root,root,0775)
%{_datadir}/smartmet/engines/%{DIRNAME}.so
%defattr(0664,root,root,0775)
%config(noreplace) %{_var}/smartmet/observation/stations.txt
%config(noreplace) %{_var}/smartmet/observation/stations.sqlite
%dir %attr(0755,root,root) %{_datadir}/smartmet/config-schema
%{_datadir}/smartmet/config-schema/engines.observation.json

%files -n %{SPECNAME}-devel
%defattr(0664,root,root,0775)
%{_includedir}/smartmet/engines/%{DIRNAME}

%changelog
* Mon Dec 28 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.28-2.fmi
- New optional memory cache (cache name prefix memory_) with disk snapshots as an alternative to the SpatiaLite cache for observation_data, weather_data_qc and flash_data
- New setting compareWith validates a memory cache by comparing its answers to those of another cache
- The SpatiaLite cache ends the previous location of a moving station also when the next one arrives late

* Mon Dec 28 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.28-1.fmi
- The default sensor flag is read from PostgreSQL, and for moving stations from the SpatiaLite cache
- The open ended location of a moving station is removed from the cache once the station moves on
- Observations updated to missing are removed from the memory cache
- Fixed data races in the weather data QC cache interval and the shared producer metadata
- The sensors of FMI producers are listed
- Fixed the ordering of IoT stations

* Sat Dec 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.26-1.fmi
- The flash memory cache no longer drops strokes which have the same flash_id as the previous stroke

* Thu Dec 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.24-1.fmi
- Shutdown during initialization interrupts the PostgreSQL connection pool startup and skips the rest of the initialization

* Mon Dec 21 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.21-2.fmi
- PostgreSQL connections take the optional tcp_user_timeout and keepalives_idle, keepalives_interval and keepalives_count settings, to notice silently dropped connections

* Mon Dec 21 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.21-1.fmi
- The observation estimate checked before reading the database uses the built-in ceiling of smartmet-library-timeseries also when maxelements is zero (unlimited)

* Sat Dec 12 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.12-2.fmi
- Lock the cache statistics consistently when updating and reading them

* Sat Dec 12 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.12-1.fmi
- PostgreSQL connections are returned to the pool under the pool lock

* Fri Dec 11 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.11-2.fmi
- Cache updates reread the rows modified during the last updateReconciliationInterval minutes (default 60) once per interval, so that rows of transactions committed later than updateExtraInterval allows are not skipped for good
- ABI change: DatabaseDriverParameters and ObservationCacheAdminBase have new members

* Fri Dec 11 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.11-1.fmi
- Moving station cache updates no longer window the whole moving_locations_v1 view (2.5 s to 25 ms per update)
- Observation queries use a plain station IN list for any number of stations; the observations_v2 join for 10+ stations was slower and failed in the PostgreSQL cache database
- Faster latest update time query for weather_data_qc
- Faster latest update time query for observation_data_r1
- Removed redundant destructor declarations

* Thu Dec 10 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.10-1.fmi
- Flash data is published before its generation id, and generation ids start from the process start time, so WMS cannot cache old strokes under a new id
- The latest data update time is taken from the cache when the cache serves the time window (the PostgreSQL cache answers it itself)
- PostgreSQL cache stores modified_last of weather_data_qc rows; EXT and flash updates use the updateExtraInterval safety margin
- Large catch-up updates read the whole cache window so that rows modified during the gap are not skipped
- Failed station loads are retried and no longer block later reloads; stations whose geonames search failed are not serialized
- Unresolved geoids are not cached, and the geoid cache follows geonames reloads
- SpatiaLite cache removes values corrected to MISSING; memory cache replaces rows whose data_source changed
- Fake caches no longer stop the update loops of the other tables

* Wed Dec 9 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.9-1.fmi
- Split BUOY into WAVEBUOY and SSTBUOY

* Tue Dec  8 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.12.8-2.fmi
- Repackage

* Mon Dec 7 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.7-1.fmi
- The shared directory /usr/share/smartmet/config-schema is always packaged with mode 0755: the packages disagreed on the mode and could not be installed together

* Fri Dec 04 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.4-1.fmi
- Added a schema of the configuration settings, installed as /usr/share/smartmet/config-schema/engines.observation.json

* Thu Dec 3 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.3-2.fmi
- Observation cache fixes: flash disk and memory caches, mobile and external data in the SpatiaLite cache, moving stations, corrected observations, NULL data sources, the cache start time
- Parameter fixes: qc_ parameters, derived parameters with sensors, ITMF areas without stations, one time series per parameter of mobile data, RoadCloud activation values
- Remember the latest data update time of a producer for five seconds

* Thu Dec 3 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.3-1.fmi
- Repackaged due to the ABI change of the date library in macgyver

* Wed Dec  2 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.2-1.fmi
- Fixed the station search in a bounding box across the 180th meridian
- Stations requested with road weather station identifiers are returned
- Later stations are no longer dropped when one station has no rows at the listed
  timesteps
- PropertyIsNull and PropertyIsNotNull filters are written as IS NULL and IS NOT NULL, and
  the time values of property filters are quoted in PostgreSQL statements
- Fixed the maximum of negative values in QueryResult::minMax
- A cached weather_data_qc request no longer fails on a row outside the station validity
  period
- A request of the place parameter alone returns the place names
- Settings print the WKT area to the given stream

* Fri Nov 27 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.11.27-1.fmi
- Add cancelation check in possibly long operations

* Fri Nov 20 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.20-3.fmi
- Ice buoy and other moving station queries are much faster (BRAINSTORM-3087). The station
  and time restrictions are now applied inside the moving_locations_v1 window function, which
  previously processed the whole table for every query

* Fri Nov 20 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.20-2.fmi
- Road and other weather_data_qc queries no longer fail with "No available parameters found
  for weather data query" when none of the requested data parameters is available for the
  station type, for example stationname together with a parameter not measured by road
  stations. The result is empty as for the other station types

* Fri Nov 20 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.20-1.fmi
- SpatiaLite drivers now read their cache durations and update intervals. A SpatiaLite
  driver with cache updates enabled used zero durations, so the initial clean emptied
  the cache and the flash and observation memory caches were never created

* Fri Nov 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.13-1.fmi
- Include cleanup: headers include what they use and prefer forward declarations,
  unnecessary includes removed. No functional changes, but code using these headers may
  need to add includes it used to get indirectly

* Wed Nov 11 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.11-1.fmi
- Fixed typos in messages, comments and identifiers

* Tue Nov 10 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.10-1.fmi
- Parameters not configured for any station type give missing values again instead of an
  error, since the name may be valid for another data source (newbase or Radon). The
  timeseries and EDR plugins validate the names

* Fri Nov  6 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.6-2.fmi
- Requests are rejected before the database query if the number of rows estimated from the
  period, the stations and the nominal intervals of the measurands (aggregate_period, for
  example PT1M for TA_PT1M_AVG) exceeds request_limits.maxelements: aggregated multi-year
  requests of one-minute parameters were read completely before any limit was checked
- Large observation_data results are streamed from PostgreSQL, so that an exceeded request
  limit cancels the query instead of being detected after the whole result is in memory

* Fri Nov 6 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.6-1.fmi
- Include the headers used directly instead of relying on transitive includes
- Rebuilt against the new macgyver AsyncTaskGroup ABI

* Thu Nov  5 2026 Andris Pavēnis <andris.pavenis@fmi.fi> - 26.11.5-1.fmi
- memory use optimizations (avoid unnecessary copying TimeSeries objects)
- use SQL response streaming for several queries to reduce memory usage

* Tue Oct 27 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.27-1.fmi
- EXT cache updates are sorted by station and time in the server before the memory cache
  and the cache database are filled: an unordered large update made the startup copy and
  sort the station data for nearly every observation
- Cache update reads are no longer sorted in PostgreSQL, which sorted large updates on disk:
  the FIN and moving station updates are sorted in the server like the EXT updates

* Mon Oct 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.26-1.fmi
- The sensor listing and the precomputed special parameters split into smaller functions

* Sun Oct 25 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.25-1.fmi
- New parameter roadwawa gives the road weather station precipitation as a WMO 4680 wawa code, the code table of automatic stations which most FMI stations report, so that road and FMI stations can share symbols (BRAINSTORM-2786)

* Fri Oct 23 2026 Pertti Kinnia <pertti.kinnia@fmi.fi> - 26.10.23-1.fmi
- Repackage due to macgyver ABI changes (PostgreSQLConnectionOptions)

* Wed Oct 21 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.10.21-1.fmi
- Make Engine::getDerivedParameters pure virtual in Engine class

* Mon Oct 19 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.19-1.fmi
- Updated RPM requirements

* Mon Oct 19 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.17-2.fmi
- Repackaged: simultaneous CI runs corrupted the 26.10.17-1 RPMs
* Sat Oct 17 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.17-1.fmi
- No unversioned Provides of the package name: it satisfied versioned conflicts such as the
  Conflicts of smartmet-plugin-edr with observation engines older than 26.10.17
- Added Engine::getSensors listing the sensors of the stations per parameter: sensor numbers, the default sensor, configuration and data periods. The PostgreSQL FMI driver reads the observation metadata, the SpatiaLite cache the cached observations, other sources answer that the sensors are not available
- Added the public admin/info request obssensors (producer, fmisid, param, starttime, endtime)
- SpatiaLite::getMobileAndExternalData: convert integer data_time and created columns to times
- EngineImpl::getStationInfo: stop grouping a station after the first matching group
- Split functions with a cognitive complexity above 25 into smaller helpers, no functional changes
- DatabaseDriverBase::readMetaData: fall back to meta_data.timestep.default when the station type has no timestep of its own (the key was misspelt, the default was always 1 minute)
- SpatiaLiteCache: read cache_size and mmap_size as 64-bit values, values above 2 GB no longer throw
- The SpatiaLite cache setting locationCacheSize is no longer required and is ignored
- Removed the unused EngineParameters::cacheDB and its cacheDB setting
- ABI change: new or changed members in installed headers, dependent packages must be rebuilt

* Fri Oct 16 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.16-2.fmi
- Copy assignments that are implicitly deleted are declared deleted instead of defaulted

* Fri Oct 16 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.16-1.fmi
- Removed DummyDatabaseDriver::metaData(string, MetaData), which overrode nothing
- Fixed compiler warnings and clang-tidy findings (unused code, unreachable code, empty statements, member initialization, parameter passing, noexcept), no functional changes
- ABI change: parameters passed by const reference or by value, removed unused members and defaulted copy operations, dependent packages must be rebuilt

* Thu Oct 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.15-3.fmi
- Declare member functions and parameters const where nothing is modified (const correctness), no functional changes
- Requires 26.10.15 versions of spine due to their ABI changes
- Fixed mechanical clang-tidy findings (internal linkage, unused parameters, initialization, redundant code), no functional changes
- Fixed clang-tidy style findings (loops, nested conditionals, dead code)
- Fixed clang-tidy correctness findings (member initialization, rule of five, printf formats, dead stores)
- getDerivedParameters lists roadww for road weather stations

* Thu Oct 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.15-2.fmi
- Added Engine::getDerivedParameters for listing the derived parameters available for a station type

* Thu Oct 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.15-1.fmi
- Added smartsymboltext for observations, translated using parameter_translations in the engine configuration
- Check the calculated smartsymbol value in PostgreSQLCacheDB before using it

* Tue Oct 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.13-2.fmi
- Producer metadata no longer lists parameters whose mapping for the producer is empty
- Added parameter roadww for road weather stations: precipitation intensity and form as a WMO 4677 ww code (BRAINSTORM-2786)
- Dependent measurands of windcompass and roadww are fetched for QC tables too, previously the memory cache dropped them unless requested explicitly
- Requires smartmet-library-spine >= 26.10.11-2 for RoadWW
- Use auto and return {} where clang-tidy suggests it, no functional changes
- Use range-based for loops where clang-tidy suggests it, no functional changes
- Driver initialization threads get short distinct names such as ini-pg-replica instead of
  database identifiers truncated to the same ini-drv-postgre prefix

* Tue Oct 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.13-1.fmi
- Stations which are not fully open data (station_metadata_access_policy.open_data) are discarded only if the new setting disable_nonfree_stations is true, the default is false

* Fri Oct 09 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.9-3.fmi
- New Engine::getFlashGeneration: fingerprint of the flash memory cache contents in a time window and bounding box (BRAINSTORM-3501)

* Fri Oct 09 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.9-1.fmi
- Missing wind directions no longer go through an exception when computing wind compass values

* Tue Oct 06 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.6-1.fmi
- Fixed reading EXTRACT(EPOCH) times from PostgreSQL 14 and newer, which return numeric instead of double precision

* Sat Oct 03 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.3-1.fmi
- Add tests for utilities, id mappings and station/producer groups
- Do not change the process locale while engines initialize
- Remove unnecessary copies found by clang-tidy performance checks
- Report parameters that are not configured for any station type

* Fri Oct 02 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.2-1.fmi
- Rebuilt against macgyver 26.10.2 where Fmi::Cache::Cache uses CLOCK eviction instead of LRU.
  CLOCK is faster than LRU since a cache hit only takes a shared lock (ABI change)

* Wed Sep 30 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.30-1.fmi
- Do not read protected stations from the PG database

* Thu Sep 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.9.24-1.fmi
- Fixed SQL injection via the language parameter in observable property queries
- Escape single quotes in string values rendered into WFS stored-query SQL

* Wed Sep 23 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.23-1.fmi
- Repackaged due to base library ABI changes

* Tue Sep 22 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.22-1.fmi
- Never replace an explicitly named station (fmisid, wmo, lpnn, wsi) with a nearby one when it is unusable for the requested stationtype

* Sat Sep 19 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.19-1.fmi
- Repackaged due to Pool.h changes

* Wed Sep 16 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.9.16-1.fmi
- Repackaged due to Fmi::Cache::Cache locking changes

* Tue Sep 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.9.15-1.fmi
- Refuse to start if a SpatiaLite cache file is not writable while cache updates are enabled
- Check SQLite result codes in all cache cleans and fills instead of ignoring failures silently
- PostgreSQL driver: clamp cache update start times into the cache window like the Oracle driver
- Fix reading of the updateExtraInterval setting

* Wed Aug 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.8.26-2.fmi
- Increase the nearest station cache default size from 10,000 to 100,000
- Define each configuration default in a single place only

* Wed Aug 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.8.26-1.fmi
- Require a newer GeoEngine

* Mon Aug 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.8.24-2.fmi
- The nearest-station candidate and geoid lookup caches are now shared by all database drivers instead of being duplicated per driver, which cuts their memory use and improves the hit rate when a query is served by several drivers

* Mon Aug 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.8.24-1.fmi
- Collect the valid station types once at construction instead of rebuilding the set on every getValidStationTypes call, and added isValidStationType for testing a single producer

* Wed Aug 19 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.8.19-1.fmi
- Flash queries no longer spend most of their time building throwaway objects for every stroke, which made WMS lightning layers slow during thunderstorms when the memory cache did not cover the requested interval
- FlashMemoryCache now honours Settings::boundingBox like the disk cache does, so both caches return the same strokes and a bounding box actually restricts the search
- Fixed an off-by-one which dropped the first stroke of the requested interval from FlashMemoryCache results
- translateToFMISID no longer short circuits to a station which does not belong to the requested station groups or is not in use during the requested period

* Mon Jul 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.7.13-1.fmi
- Added caches for nearest-station and geoid resolution to speed up parallel time step queries

* Thu Jul  9 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.7.9-1.fmi
- Bug fix: returning a reference to a temporary is not allowed

* Fri Jun 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> 26.6.26-1.fmi
- Thread naming: Renamed the cache init/update tasks and named the station-reload and driver-init threads

* Wed Jun 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.6.24-1.fmi
- Mass rebuild

* Wed Jun 17 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.6.17-1.fmi
- Fixed DisabledEngine to return empty results instead of throwing

* Wed May 27 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.5.27-1.fmi
- Fix to flash reader

* Tue May 26 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.5.26-1.fmi
- Restore FlashMemoryCache initialization when several drivers share a SpatiaLite cache

* Mon Apr 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.4.13-1.fmi
- Filter nearest station candidates by data availability to reduce number of requested stations
- Fixed SQL injection vulnerabilities

* Fri Mar 27 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.3.27-1.fmi
- Speed improvements

* Thu Mar 26 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.3.26-1.fmi
- Fix unchecked data retrieval from std::map<>

* Mon Mar 23 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.3.23-1.fmi
- Fix adding new Spatialite cache data

* Wed Feb  4 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.2.4-1.fmi
- Update to proj-9.7, gdal-3.12, fmt-12

* Tue Jan 13 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.1.13-1.fmi
- Engine: make abstract and move implementation to new class DisabledEngine

* Mon Dec 29 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> 25.12.29-1.fmi
- Silenced several compiler warnings

* Mon Dec 15 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> 25.12.15-1.fmi
- Repackaged due to timeseries and delfoi library changes

* Tue Dec  2 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.12.2-2.fmi
- Repackage due to Fmi::Pool<> changes

* Tue Nov  4 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.11.4-2.fmi
- Fixed sqlite cache to discard measurand id 9999 which indicates missing parameters

* Tue Nov  4 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> 25.11.4-1
- Fixed memory cache to discard measurand id 9999 which indicates missing parameters

* Thu Oct 30 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.10.30-1.fmi
- Repackage due to Fmi::Pool<> bugfix (smartmet-library-macgyver)

* Mon Oct 27 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.10.27-1.fmi
- Update due to smartmet-library-spine ABI changes

* Wed Oct 15 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.10.15-1.fmi
- Connection pools update

* Thu Sep  4 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> 25.9.4-1.fmi
- Return the same fmisid only once when searching for nearest stations

* Fri Aug 22 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.8.22-1.fmi
- Move methods of measurand_info to header file

* Mon Aug 18 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.8.18-1.fmi
- Fixed dropping old weather_data_qc table

* Sun Aug 17 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.8.17-1.fmi
- Added memory cache for external observations
- Cache external observations to sqlite using common database structures

* Tue Aug  5 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> - 25.8.5-1.fmi
- More observation period fixes (BRAINSTORM-3017, BRAINSTORM-3116)

* Mon Aug  4 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> - 25.8.4-1.fmi
- Added missing default value for api's metaData() call Settings argument (BRAINSTORM-3116)
- Added missing initialization for metaData's period (BRAINSTORM-3116)

* Fri Aug  1 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> - 25.8.1-1.fmi
- Load sounding metadata from database (BRAINSTORM-3116)

* Thu Jun 26 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.6.26-1.fmi
- Refactored time series generation for readability

* Wed Jun 25 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.6.25-1.fmi
- Increased use of numeric instead of text parameter IDs for weather_data_qc

* Mon Jun 16 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.6.16-1.fmi
- Fixed FlashMemoryCache update segfault possibility

* Fri Jun 13 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.6.13-2.fmi
- Optimized FlashMemoryCache updates for speed

* Fri Jun 13 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.6.13-1.fmi
- Fixed FlashMemoryCache to handle duplicate FlashDataItems

* Thu May 22 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.5.22-1.fmi
- Repackaged to hide dark() implementation details

* Wed May 21 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.5.21-1.fmi
- Improved logging messages

* Fri Mar 21 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.3.21-1.fmi
- Optimized a global moving locations query for speed

* Fri Feb 28 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.2.28-1.fmi
- Fixed memory cache logic for handling allowed producer IDs

* Tue Feb 18 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.2.18-1.fmi
- Update to gdal-3.10, geos-3.13 and proj-9.5

* Wed Feb 12 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.2.12-1.fmi
- Removed "cached" setting from producers, the information is now read from the database

* Thu Feb  6 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.2.5-2.fmi
- Fixed error in optimized SQL query

* Wed Feb  5 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.2.5-1.fmi
- Optimized PG queries with a large list of station IDs

* Fri Jan 10 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.1.10-1.fmi
- Admin/info request update

* Thu Jan  9 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.1.9-1.fmi
- Fix missing size check of boost::algorithm::split result before use

* Sat Nov 30 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.11.30-1.fmi
- Speeded up BBOX queries

* Tue Nov 26 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.11.26-1.fmi
- Fixed handling of modified observations in ObservationMemoryCache

* Tue Nov 12 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.11.12-1.fmi
- Removed unnecessary GROUP BY clauses which unnecessarily slow down PG requests

* Fri Nov  8 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.11.8-1.fmi
- Register admin requests to SmartMet::Spine::Reactor

* Tue Oct 15 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.10.15-1.fmi
- Removed landscaped parameter handling as obsolete

* Sat Sep 28 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.9.28-1.fmi
- Added optional slow_query_limit (seconds) for PG drivers for reporting slow SQL queries

* Thu Sep 12 2024 Pertti Kinnia <pertti.kinnia@fmi.fi> - 24.9.12-1.fmi
- Added 'postgresql_mobile_observations' driver boolean config setting 'loadFmiIoTStations' (defaults to true) to control loading of iot stations from cldb since stations can't be fetched when using opendata connection
- Added loading of config value for some TAPSI observations cache control settings (BRAINSTORM-3008)

* Tue Sep 10 2024 Pertti Kinnia <pertti.kinnia@fmi.fi> - 24.9.10-1.fmi
- TAPSI observations support (BRAINSTORM-3008)

* Thu Aug 15 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.8.15-2.fmi
- Added warnings if Spatialite or PostgreSQL connection pools are busy

* Thu Aug 15 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.8.15-1.fmi
- Prefer INSERT OR REPLACE over INSERT OR IGNORE for foreign observations and flash data

* Fri Aug  9 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.8.9-1.fmi
- Removed rest of BK hydrometa code

* Wed Aug  7 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.8.7-1.fmi
- Update to gdal-3.8, geos-3.12, proj-94 and fmt-11

* Mon Aug  5 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.8.5-1.fmi
- Fixed bug in generating flash SQL queries when no special details on flashes are requested

* Mon Jul 22 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.7.22-1.fmi
- Rebuild dues to smartmet-library-macgyver changes

* Fri Jul 12 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.7.12-1.fmi
- Replace many boost library types with C++ standard library ones

* Tue May 28 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.28-1.fmi
- Do not use LocalTimePool

* Mon May 27 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.5.27-1.fmi
- Repackaged to initialize CacheStats start time properly

* Tue May 21 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.5.21-1.fmi
- Added wsi handling to SpecialParameters

* Thu May 16 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.16-1.fmi
- Clean up boost date-time uses

* Mon May  6 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.6-1.fmi
- Use Date library (https://github.com/HowardHinnant/date) instead of boost date_time

* Tue Apr  9 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.49-1.fmi
- Fixed station_elevation handling

* Fri Apr  5 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.4.5-1.fmi
- Added support for WIGOS wsi

* Tue Mar 26 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.3.26-1.fmi
- Faster read of LPNN, WMO and RWSID numbers

* Fri Feb 23 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> 24.2.23-1.fmi
- Full repackaging

* Wed Feb 21 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.2.21-1.fmi
- Repackaged

* Tue Feb 20 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.2.20-1.fmi
- Removed obsolete BK hydrometa code

* Wed Jan 17 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.1.17-1.fmi
- Fixed fetching moving stations to take the station type into account (BRAINSTORM-2838)

* Tue Jan  9 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.1.9-1.fmi
- Fixed lat/lon to behave similarly to latitude/longitude for ice buoys

* Thu Jan  4 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.1.4-1.fmi
- Repackaged due to ABI changes in TimeSeriesGeneratorOptions

* Mon Dec  4 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.12.4-1.fmi
- Fix getting magnetometer data (avoid incorret std::vector access)

* Wed Nov  8 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.11.8-1.fmi
- Automatically drop redundant cache indices (BRAINSTORM-2785)

* Mon Oct 30 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.10.30-1.fmi
- Added handling of stationtype parameter (BRAINSTORM-2756)

* Wed Oct 18 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.10.18-1.fmi
- Repackaged to remove a debug message

* Tue Oct 17 2023 Pertti Kinnia <pertti.kinnia@fmi.fi> - 23.10.17-2.fmi
- Added station query group_code 'HELCOM' (BRAINSTORM-2761)

* Tue Oct 17 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.10.17-1.fmi
- Fixed sqlite driver to check the station validity period
- Removed unnecessary separate loading of location coordinates
- Establish allowed station groups just once early in the query instead of in several places

* Mon Oct 16 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.10.16-1.fmi
- Fixed handling of station valid_from - valid_to and location_start - location_end intervals

* Wed Oct 11 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.10.11-1.fmi
- Fixed reading of station metadata time periods

* Tue Oct 10 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.10.10-1.fmi
- Added an extra check for an observation query to prevent undefined behaviour

* Wed Aug 9 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.8.9-1.fmi
- Get latest data update time from cache or DB (BRAINSTORM-2613)

* Fri Jul 28 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.7.28-1.fmi
- Repackage due to bulk ABI changes in macgyver/newbase/spine

* Wed Jul 12 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.7.12-2.fmi
- Use postgresql 15, gdal 3.5, geos 3.11 and proj-9.0

* Wed Jul 12 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.7.12-1.fmi
- Silenced compiler warnings

* Wed Jun 21 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.6.21-1.fmi
- Speed improvements

* Mon Jun 12 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.6.12-1.fmi
- Fixed sqlite prepared statements to be reset after each call

* Thu Jun  1 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.6.1-1.fmi
- Added support for stationgroups subset requests

* Tue May 23 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.5.23-1.fmi
- Do large cache updates in blocks of specific time interval to reduce database load
- Improved sqlite cache fill speed
- Fixed error in a PostgreSQL cache retrieval method

* Tue May 16 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.5.16-1.fmi
- Improved exception tracking

* Thu May 11 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.5.11-1.fmi
- Fetch measurand info from database, EDR metadata uses that info

* Wed May 10 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.5.10-1.fmi
- Improved code to look for observations closest to the desired time instead of just the latest time

* Thu Apr 27 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.4.27-1.fmi
- Repackage due to macgyver ABI changes (AsyncTask, AsyncTaskGroup)

* Mon Apr  3 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.4.3-1.fmi
- Catch exceptions from illegal dates while reading station metadata from the database

* Wed Mar 22 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.3.22-1.fmi
- Silenced several compiler warnings (including ones on possibly undefined behaviour)

* Tue Mar 21 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.3.21-1.fmi
- Allow disabling engine by not providing its configuration file

* Wed Mar 15 2023 Anssi Reponen <mika.heiskanen@fmi.fi> - 23.3.15-1.fmi
- Fixed result when only fmisid and place is queried
- Silenced several compiler warnings

* Tue Mar 14 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.3.14-2.fmi
- Memory leak fixes
- Improved shutdown for station metadata update loops

* Tue Mar 14 2023 Anssi Reponen <mika.heiskanen@fmi.fi> - 23.3.14-1.fmi
- Added handling of new metaparameters: CloudCeiling,CloudCeilingFT,CloudCeilingHFT (BRAINSTORM-2556)

* Thu Mar  2 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.3.2-1.fmi
- Fixed weather_data_qc cache data value to be possibly NULL

* Wed Feb 22 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.2.22-1.fmi
- Fixed SmartSymbol calculation to handle missing values
- Do not alter the missing value special parameter columns

* Thu Feb  9 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.2.9-1.fmi
- Fixed EXTWATER stations to work
- Improved support for debug=1 : print more SQL queries

* Wed Feb 8 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.2.8-1.fmi
- Create moving_locations cache table together with observation_data table

* Wed Feb  1 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.2.1-2.fmi
- Fixed default sqlite database to include moving locations
- Fixed default stations.txt to include translations

* Wed Feb 1 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.2.1-1.fmi
- Added language support for station names (BRAINSTORM-2514)

* Thu Jan 26 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.1.26-1.fmi
- Added support for request size limits (BRAINSTORM-2443)

* Tue Jan 24 2023 Mika Heiskanen <mika.heiskanen@fmi.fi> - 23.1.24-1.fmi
- Use string conversion functions from macgyver to avoid std::locale locks

* Wed Jan 11 2023 Anssi Reponen <anssi.reponen@fmi.fi> - 23.1.11-1.fmi
- Added support for moving stations icebuoy and copernicus (BRAINSTORM-2409)

* Fri Dec 16 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.12.16-1.fmi
- Repackaged since PostgreSQLConnection ABI changed

* Thu Dec 8 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.12.8-1.fmi
- Fixed handling of Fmi IoT stations (BRAINSTORM-2494)

* Wed Nov 30 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.11.30-1.fmi
- In flash query read bounding box from settings.boundingBox instead of from loc->name

* Tue Nov 29 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.11.29-1.fmi
- Flash query must not check empty station list (BRAINSTORM-2490)

* Sat Nov 26 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.11.26-1.fmi
- Don't do database query with empty station list (BRAINSTORM-2478)

* Wed Oct 12 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.10.12-1.fmi
- Removed unnecessary repeated messages on large flash cache updates

* Tue Oct 11 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.10.11-1.fmi
- Restored more special parameters for the benefit of the WFS plugin

* Mon Oct 10 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.10.10-2.fmi
- Restored longitude, latitude, lon and lat special parameters for the benefit of WMS and other plugins

* Mon Oct 10 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.10.10-1.fmi
- Removed obsolete special parameter handling code which is now in TimeSeries library

* Wed Oct  5 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.10.5-1.fmi
- Do not use boost::noncopyable

* Tue Oct  4 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.10.4-1.fmi
- Added support for magnetometer observations via WFS-plugin (BRAINSTORM-2279)

* Thu Sep 15 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.9.15-1.fmi
- New parameters for producer fmi_iot (BRAINSTORM-2404)

* Fri Sep  9 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.9.9-1.fmi
- Repackaged since TimeSeries library ABI changed

* Mon Aug 29 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.8.29-1.fmi
- Fix filling missing values of special parameters

* Thu Jul 28 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.7.28-1.fmi
- More useful and less verbose shutdown messages

* Wed Jul 27 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.7.27-1.fmi
- Repackaged since macgyver CacheStats ABI changed

* Fri Jul 22 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.7.22-1.fmi
- Wait for async tasks to terminate at engine shutdown

* Wed Jul 20 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.7.20-1.fmi
- Repackage due to macgyver (AsynTaskGroup) ABI changes

* Mon Jul 18 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.7.18-1.fmi
- Rebuild due to package update from PGDG (RHEL-9)

* Tue Jun 21 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.6.21-2.fmi
- Add support for RHEL9, upgrade libpqxx to 7.7.0 (rhel8+) and fmt to 8.1.1

* Tue Jun 21 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.6.21-1.fmi
- Initialize drivers in parallel for speed

* Tue Jun 7 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.6.7-1.fmi
- Check producer_id when reading data from memory cache (BRAINSTORM-2334)

* Thu Jun 2 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.6.2-1.fmi
- Added parameters to MetaData structure because of EDR plugin (BRAINSTORM-2308)

* Tue May 31 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.5.31-1.fmi
- Support engine disabling

* Tue May 24 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.5.24-1.fmi
- Repackaged due to NFmiArea ABI changes

* Tue May 10 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.5.10-1.fmi
- Allow loadStations=true for multiple database drivers (BRAINSTORM-2320)

* Mon May  9 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.5.9-1.fmi
- Read producer ids from database (BRAINSTORM-2297)
- Remove useless exceptions (BRAINSTORM-2303)

* Wed Apr 20 2022 Andris Pavenis <andris.pavenis@fmi.fi> 22.4.20-1.fmi
- Property.cpp: fix output of std::string

* Fri Apr  8 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.4.8-1.fmi
- QueryResult::castTo<>: add partial specialization for boost::posix_time::ptime

* Mon Apr 4 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.4.4-1.fmi
- Added support for magnetometer observations (BRAINSTORM-2279)

* Fri Apr  1 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.4.1-1.fmi
- StandardFilter: add filters IsOneOf and IsNotOf

* Fri Mar 18 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.3.18-1.fmi
- Update due to smartmet-library-spine and smartmet-library-timeseries changes

* Tue Mar 15 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.3.15-1.fmi
- Optimized sqlite requests for speed when fetched time interval is a single time point

* Thu Mar 10 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.3.10-1.fmi
- Repackaged due to refactored library dependencies

* Tue Mar 8 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.3.8-1.fmi
- Started using timeseries-library (BRAINSTORM-2259)

* Mon Feb 28 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.2.28-1.fmi
- Improved error handling of special parameters

* Tue Feb 15 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.2.15-1.fmi
- Allow stationtype "default" when solving measurand ids if no exact match is found

* Thu Feb 10 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.2.10-2.fmi
- Fix RPM dependencies

* Thu Feb 10 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.2.10-1.fmi
- Use sqlite33

* Tue Feb  8 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.2.8-2.fmi
- Use makefile.inc for support of libspatialite and sqlite3

* Tue Feb 8 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.2.8-1.fmi
- sqlite3pp headers moved to sqlite3pp-devel library (BRAINSTORM-2187)

* Tue Feb  1 2022 Anssi Reponen <anssi.reponen@fmi.fi> - 22.2.1-1.fmi
- Default number for parameters in configuration file (BRAINSTORM-2243)

* Fri Jan 21 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.1.21-1.fmi
- Repackage due to upgrade of packages from PGDG repo: gdal-3.4, geos-3.10, proj-8.2

* Fri Jan 14 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.1.14-1.fmi
- Use observation_data_r1 instead of observation_data_v1

* Mon Dec 20 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.12.20-1.fmi
- Reimplement special parameter support

* Tue Dec  7 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.12.7-1.fmi
- Update to postgresql 13 and gdal 3.3

* Tue Nov 30 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.11.30-1.fmi
- Flush important messages to the log immediately

* Thu Nov 11 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.11.11-1.fmi
- Repackaged since ValueFormatter ABI changed

* Thu Nov 4 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.11.4-1.fmi
- Fixed default-sensor bug in PostgreSQL driver (BRAINSTORM-2196)

* Mon Sep 20 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.9.20-1.fmi
- Avoid excessive logging on large flash cache updates when the flash season is over

* Thu Sep 16 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.9.16-1.fmi
- SpatiaLiteCache::getFlashCount to start using memory cache (BRAINSTORM-2139)

* Mon Sep 13 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.9.13-1.fmi
- Repackaged due to Fmi::Cache statistics fixes

* Tue Sep  7 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.9.7-1.fmi
- Rebuild due to dependency changes

* Tue Aug 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.31-1.fmi
- Fixes to spatialite cache miss counting

* Mon Aug 30 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.8.30-1.fmi
- Cache counters added (BRAINSTORM-1005)

* Fri Aug 27 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.27-1.fmi
- Avoid stringstreams in pqxx version 5 field conversions

* Sat Aug 21 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.21-1.fmi
- Repackaged due to LocalTimePool ABI change

* Thu Aug 19 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.19-1.fmi
- Start using local time pool to avoid unnecessary allocations of local_date_time objects (BRAINSTORM-2122)

* Tue Aug 17 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.17-1.fmi
- Use new shutdown API

* Mon Aug 16 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.16-1.fmi
- Faster bbox searches for lightning data in the memory cache

* Wed Aug 11 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.11-2.fmi
- Fixed cleaning of observation memory cache
- Removed sqlite threading_model and memstatus settings as obsolete
- Fixed location of observation memory cache not to be in a pool

* Tue Aug 10 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.10-1.fmi
- Fixed updateExtraInterval to be applied to modified_last instead of data_time

* Mon Aug 9 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.8.9-1.fmi
- Flash emulator implemented (BRAINSTORM-2126)

* Thu Aug  5 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.5-2.fmi
- Speed optimizations

* Thu Aug 5 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.8.5-1.fmi
- Added support for new mobile producer 'bk_hydrometa' (BRAINSTORM-2125)

* Mon Aug  2 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.2-1.fmi
- ObservationMemoryCache now uses boost::atomic_shared_ptr for better thread safety

* Sat Jul 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.7.31-1.fmi
- Use boost::atomic_shared_ptr for better thread safety

* Wed Jul 28 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.7.28-1.fmi
- Silenced more compiler warnings

* Tue Jul 27 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.7.27-1.fmi
- Silenced several compiler warnings

* Tue Jul 13 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.7.13-1.fmi
- Update according to macgyver API changes

* Thu Jul  8 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.7.8-1.fmi
- Use libpqxx7 for RHEL8

* Mon Jul  5 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.7.5-1.fmi
- Move DataFilter to smartmet-library-spine

* Wed Jun 30 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.30-1.fmi
- Simplified ObservationMemoryCache::clean
- Fixed ObservationMemoryCache::read_observations to use std::lower_bound instead of std::upper_bound

* Tue Jun 29 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.29-2.fmi
- Fixed FlashMemoryCache::getData to handle the end of the flash data correctly

* Thu Jun 24 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.24-1.fmi
- Fixed weather_data_qc cache updates logic : sometimes the data contains dates in the future

* Wed Jun 23 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.23-3.fmi
- Fixed sorting of memory cache observations. RHEL7 std::inplace_merge seems to be bugged.

* Wed Jun 23 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.23-2.fmi
- Fixed a bug in parsing OR/AND clauses in SQLDataFilter

* Wed Jun 23 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.23-1.fmi
- Fixed safety issues in ObservationMemoryCache and FlashMemoryCache

* Wed Jun 16 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.16-1.fmi
- Fixed PostgreSQL connection pool to use all members of the pool more efficiently to keep the connections alive

* Mon Jun 14 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.6.14-1.fmi
- Fixed handling of NULL modified_last in weather_data_qc caches

* Thu Jun 10 2021 Andris Pavenis <andris.pavenis@fmi.fi> 21.6.10-1.fmi
- Speed up engine shutdown: interruption points and postgresql operation cancel

* Mon May 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.31-2.fmi
- Use modified_last as search condition in PG flash_data updates
- sqlite cache weather_data_qc and flash_data modified_last is now not null with default 1970-01-01
- sqlite cache weather_data_qc value column may now be null in case quality control decides to reset the value

* Mon May 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.31-1.fmi
- Use modified_last as search condition in PG weather_data_qc updates

* Thu May 27 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.27-1.fmi
- Sorted cache data item members into descending order by size to avoid unnecessary padding

* Thu May 20 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.20-2.fmi
- Repackaged with improved hashing functions

* Thu May 20 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.20-1.fmi
- Use Fmi hash functions, boost::hash_combine produces too many collisions

* Wed May 19 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.5.19-1.fmi
- Fixed handling of empty result set (BRAINSTORM-2061)

* Tue May 18 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.5.18-1.fmi
- Fixed data_quality condition in SQL statements (BRAINSTORM-2063)
- Fixed reading of default data_quality condition from configuration file
- Added 'eq' operator in SQLDataFilter

* Mon May 17 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.5.17-1.fmi
- Fixed ObservationCacheAdmihnPostgreSQL to return correct last observation times
- Use only modified_last in PG cache updates, adding an OR for modified_last is very slow

* Tue Apr 20 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.4.20-1.fmi
- Added support for station info request (SMARTMET-2039)

* Tue Apr 6 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.4.6-1.fmi
- Load stations from database and update stations.txt when loadStations=true (BRAINSTORM-2036)

* Wed Mar 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.31-1.fmi
- Fixed reloadStations to work even if both Oracle and mobile observations are active
- Dropped stations table from the spatialite cache as unnecessary
- Updated default stations.txt to latest information from FMI

* Tue Mar 23 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.3.23-1.fmi
- If WeatherNumber requested from observation engine return null values (BRAINSTORM-1484)

* Thu Mar 18 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.3.18-1.fmi
- Database table name configurable for mobile observations (BRAINSTORM-2022)

* Mon Mar 15 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.3.15-1.fmi
- Fixed handling of missing timesteps (BRAINSTORM-2028)

* Fri Mar 12 2021 Pertti Kinnia <pertti.kinnia@fmi.fi> - 21.3.12-1.fmi
- Crash prevention by ensuring timeseries vector end boundary is not exceeded

* Thu Mar 11 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.11-1.fmi
- Map legacy producer 'fmi' to 'observations_fmi'

* Wed Mar 10 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.10-1.fmi
- Removed legacy mapping of most producers to observations_fmi in the spatialite/postgresql caches

* Tue Mar  9 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.9-1.fmi
- Fixed insertion of NULL values into the sqlite cache

* Mon Mar  8 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.8-1.fmi
- Small improvement to error messages

* Tue Mar  2 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.2-3.fmi
- Fixed groupok function not to copy the input set of stations

* Tue Mar  2 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.2-2.fmi
- Avoid unnecessary LocationDataItems copying

* Tue Mar  2 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.3.2-1.fmi
- Use emplace_back when possible for speed

* Thu Feb 25 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.2.25-1.fmi
- Producer parameter info table in a form more suitable for column sorting and searching

* Thu Feb 11 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.2.11-1.fmi
- Fixed special parameter handling in spatialite queries. No more null values 
for special parameters when timestep is not found in data.

* Wed Feb 10 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.2.10-1.fmi
- Fixed stationlongitude and -latitude to work in direct spatialite queries

* Tue Feb 9 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.2.9-1.fmi
- Timestep-option doesn't work (BRAINSTORM-2003) 

* Thu Feb 4 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.2.4-1.fmi
- Remove possible sensor number from parameter name in observablePropertyQuery (INSPIRE-874)

* Wed Feb 3 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.2.3-1.fmi
- Make it possible to optionally prevent database queries (INSPIRE-914)

* Tue Feb  2 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.2.2-1.fmi
- Re-enabled immutable spatialite caches

* Mon Feb 1 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.2.1-1.fmi
- Sensor number stored as integer in internal data structures (BRAINSTORM-1951)

* Mon Jan 25 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.25-2.fmi
- Allow NULL values in the spatialite cache

* Mon Jan 25 2021 Anssi Reponen <anssi.reponen@fmi.fi> - 21.1.25-1.fmi
- Report more info about producers, data, parameters (BRAINSTORM-1981)

* Thu Jan 14 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.14-2.fmi
- Fixed caches to ignore the end time of the cache, otherwise flash queries go to the database in the winter

* Thu Jan 14 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.14-1.fmi
- Repackaged smartmet to resolve debuginfo issues

* Wed Jan 13 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.13-1.fmi
- Updated to latest dependencies

* Tue Jan 12 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.12-1.fmi
- Fixed spatialite dependency

* Tue Jan  5 2021 Andris Pavenis <andris.pavenis@fmi.fi> - 21.1.5-2.fmi
- Use libspatialite from pgdg repo

* Tue Jan  5 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.5-1.fmi
- Upgrade to fmt 7.1.3

* Tue Dec 29 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.12.29-1.fmi
- Enabled immutable read only databases for test purposes

* Tue Dec 15 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.12.15-1.fmi
- Upgrade to pgdg12

* Mon Dec  7 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.12.7-2.fmi
- Minor fixes to silence CodeChecker warnings

* Mon Dec  7 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.12.7-1.fmi
- Fixed afterQuery not to throw if the query result is empty

* Thu Nov 26 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.11.26-1.fmi
- Stations sorted accodrding to distance (BRAINSTORM-1976)
- Refactoring: moved special parameter related code from delfoi library to engine

* Mon Nov 23 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.11.23-1.fmi
- Sort nearest stations first by distance and then by station name to get deterministic ordering

* Mon Nov 16 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.11.16-1.fmi
- Fixed flash cache updates

* Mon Nov 9 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.11.9-1.fmi
- Data type of paramter-field in weather_data_qc table changed to integer
- Fixed handling of stroke_location field when inserting data in weather_data_qc table in sqlite cache

* Wed Nov  4 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.11.4-2.fmi
- Improved cache update locking logic

* Wed Nov  4 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.11.4-1.fmi
- A dummy driver is implicitly created if no active drivers are registered

* Tue Nov 3 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.11.3-1.fmi
- PostgreSQL code moved from delfoi-library to engine

* Thu Oct 29 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.10.29-1.fmi
- Datetime-fields changed to integer in SpatiaLite cache (BRAINSTORM-1950)
- Recactoring: SpatiaLite code moved from delfoi-library to engine
- Fixed code, so that it is possible to cache data of fmi_iot producer

* Wed Oct 28 2020 Andris Pavenis <andris.pavenis@fmi.fi> - 20.10.28-1.fmi
- Rebuild due to fmt upgrade

* Thu Oct 22 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.10.22-1.fmi
- New fetures:
- SpatiaLite database driver added: reads observations only from cache
- Fake cache feature added: loads data from Oracle to spatialite file
- Bugfixes: 
- WHERE-condition corrected when fetching flash data from Oracle to cache (BRAINSTORM-1943) 
- Solar and mareograph producers must use its own parameter number (not of observations_fmi) when queried from cache
- Handling of data_source field NULL-value when fetching data from HAV database
- Order of stations in result set must be identical whether data is fetched from HAV database or cache

* Fri Oct  9 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.10.9-1.fmi
- Use DateTimeParser for speed

* Mon Oct  5 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.10.5-2.fmi
- Added created column to flash_data schema
- Added modified_last index to flash_data schema

* Mon Oct  5 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.10.5-1.fmi
- Added modified_last column to weather_data_qc schema
- Added missing SRID to some flash queries

* Tue Sep 29 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.9.29-1.fmi
- PostgreSQL-database driver completed (BRAINSTORM-1783,BRAINSTORM-1678)
- The source database is resolved at runtime based on producer and requested period
- When updating flash data in cache last_modified field is utilized (BRAINSTORM-1910)

* Wed Sep 23 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.9.23-1.fmi
- Use Fmi::Exception instead of Spine::Exception

* Fri Sep 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.9.18-1.fmi
- Faster station searches by accepting the first match

* Tue Sep  1 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.9.1-1.fmi
- Cache handling added in PostgreSQL-driver (BRAINSTORM-1783)
- Support for both 'itmf' and 'fmi_iot' producer names (INSPIRE-909)
- Station info is now read into memory at startup and can ce reloaded either 
via admin-plugin (what=reloadstations) or database driver can start reload-loop 
in its own thread (BRAINSTORM-1856)

* Fri Aug 21 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.8.21-1.fmi
- Upgrade to fmt 6.2

* Fri Aug  7 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.8.7-1.fmi
- Fixed sqlite and potsgresql caches to require correct producer_id numbers too

* Tue Jul 28 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.7.28-1.fmi
- Fixed station number searches to also check the station group is correct

* Tue Jul 21 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.7.21-1.fmi
- Added optional fmisid information to locations to avoid unnecessary coordinate searches

* Wed Jun 17 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.6.17-1.fmi
- Fixed observation_data to use sensor_no in the primary key

* Wed Jun 10 2020 Andris Pavēnis <andris.pavenis@fmi.fi> - 20.6.10-1.fmi
- Add possibility to provide debugging options in calls to obsengine

* Mon Jun  8 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.6.8-1.fmi
- Upgraded libpqxx

* Mon Jun 8 2020  Anssi Reponen <anssi.reponen@fmi.fi> - 20.6.8-2.fmi
- PostgresSQL-driver for mirrored Oracle data (BRAINSTORM-1783)
- Support for itmf-producer (INSPIRE-909)

* Wed May 27 2020 Anssi Reponen <anssi.reponen@fmi.fi> - 20.5.27-2.fmi
- Fixed sensor queries from memory cache

* Wed May 27 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.5.27-1.fmi
- Use atomic_load for shared station information

* Mon May 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.5.18-3.fmi
- Fixed getLatest/OldestTime type methods to return not_a_date_time on missing tables

* Mon May 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.5.18-2.fmi
- Fixed checking whether the given time period is cached or not

* Mon May 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.5.18-1.fmi
- Fixed sqlite timestamps to use 'T'

* Wed May 13 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.5.13-1.fmi
- Removed obsolete tables from the default stations.sqlite database
- Added sensor_no column to the default stations.sqlite database

* Tue May 12 2020  Anssi Reponen <anssi.reponen@fmi.fi> - 20.5.12-1.fmi
- Major code refactoring. Big changes in Engine-interface (BRAINSTORM-1678)
- Stations (FMISIDs) are resolved in a seprate function call before actual observation-query
- All relevant information of stations is kept in memory, as a result the following tables 
has been removed from cache: STATIONS, STATION_GROUPS, GROUP_MEMBERS, LOCATIONS
- Support for sensors added, as a result the related tickets has been fixed (BRAINSTORM-1549)
- Fixed non-active station bug (BRAINSTORM-1718,BRAINSTORM-568,BRAINSTORM-569)
- Fixed bug in query with numberofstations-option (BRAINSTORM-1609)
- Added support for data_quality option (BRAINSTORM-1706)

* Sat Apr 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.4.18-1.fmi
- Upgraded to Boost 1.69

* Wed Mar 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.3.18-1.fmi
- Faster sorting of observations in the memory cache

* Wed Mar 11 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.3.11-1.fmi
- Fixed sorting of observations in the memory cache

* Mon Mar  9 2020 Andris Pavēnis <andris.pavenis@fmi.fi> - 20.3.9-1.fmi
- Remove more functionality now in smartmet-library-spine (is_time_parameter)

* Fri Mar  6 2020 Andris Pavēnis <andris.pavenis@fmi.fi> - 20.3.6-1.fmi
- Remove functionality now in smartmet-library-spine (Engine::isSpecialParameter, Engine::makeParameter)

* Thu Feb 20 2020 Andris Pavēnis <andris.pavenis@fmi.fi> - 20.2.20-1.fmi
- New method Engine::isSpecialParameter

* Mon Feb 10 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.2.10-1.fmi
- Updated default stations.txt and stations.sqlite

* Sun Feb  9 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.2.9-1.fmi
- Fixed handling of missing wmo and lpnn numbers

* Fri Feb  7 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.2.7-1.fmi
- Spine::Station API changed to use default construction

* Thu Dec 19 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.12.19-2.fmi
- Preprocess station groups using StationInfo instead of using station_groups etc tables

* Thu Dec 19 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.12.19-1.fmi
- Added indexes to station_groups and group_members

* Tue Dec 17 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.12.17-2.fmi
- Add separate observation time indexes to weather_data_qc and flash_data tables for extra speed

* Tue Dec 17 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.12.17-1.fmi
- Added default value for modified_last field when cache is created from scratch

* Mon Dec 16 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.12.16-1.fmi
- Reordered spatialite cache columns for efficiency - group primary key columns together
- Add modified_last index to newly created observation_data caches

* Tue Nov 26 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.11.26-1.fmi
- Station group must be checked when reading stations/observations from cache (BRAINSTORM-1722)

* Wed Nov 20 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.11.20-1.fmi
- Rebuilt since Spine::Parameter size changed

* Thu Oct 31 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.10.31-1.fmi
- Rebuilt due to newbase API/ABI changes

* Wed Oct 30 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.10.30-1.fmi
- Add spatial indexes at startup to cache database tables flash_data, ext_obsdata_netatmo, ext_obsdata_roadcloud (BRAINSTORM-1716)

* Tue Oct 29 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.10.29-1.fmi
- Fixed data_source handling when reading observations from the cache

* Mon Oct 28 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.10.28-1.fmi
- Add missing value for data_source-field when fetching data from cache (BRAINSTORM-1711)

* Mon Oct 21 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.10.21-1.fmi
- Added new function to get parameter id as string (related to INSPIRE-889)

* Wed Oct  2 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.10.2-1.fmi
- Bugfix in dummy database driver to prevent segfault (BRAINSTORM-1381)

* Thu Sep 26 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.9.26-1.fmi
- Added support for ASAN & TSAN builds
- Explicit initialization of POD types (ASAN)
- Avoid locale locks by not using regex for matching simple numbers

* Tue Sep 17 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.9.17-1.fmi
- Modify SQL-queries of mobile data and of queries where data_source-field is present, so that we can get rid of ResultSet class (BRAINSTORM-1673)
- Improve updating of mobile data cache by utilizing 'created' field in the query
- Fix bug in iterator of sqlite3pp-API query_iterator-constructor
- Add missing try-catch blocks and re-write some exception messages to be more accurate

* Fri Sep 13 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.9.13-1.fmi
- Do not throw in destructors

* Thu Sep 12 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.9.12-1.fmi
- Fixed two base classes to have a virtual destructor

* Thu Sep  5 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.9.5-1.fmi
- Added quick exits on shutdown to the station preload thread

* Wed Aug 28 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.8.28-1.fmi
- Added handling of optional fmisid provided with Location objects

* Fri Aug 23 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.8.23-2.fmi
- Skip protected stations

* Fri Aug 23 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.8.23-1.fmi
- Do not use stations without timezone information
- Optimized memory cache implementation

* Mon Aug  5 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.8.5-1.fmi
- Added a memory cache for narrow table observations

* Wed Jul 31 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.7.31-1.fmi
- Fixed PostgreSQL cache update error (BRAINSTORM-1647)

* Tue Jul 30 2019  Anssi Reponen <anssi.reponen@fmi.fi> - 19.7.30-1.fmi
- Fixed incorrect field names in PostgreSQL cache (BRAINSTORM-1646)

* Wed Jul  3 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.7.3-1.fmi
- Added a memory cache for flashes

* Wed Jul  3 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.7.3-1.fmi
- Added a memory cache for flashes

* Fri Jun 28 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.28-1.fmi
- Fixed testing whether the given producer is available in the spatialite cache

* Thu Jun 27 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.27-2.fmi
- Fixed code to check if observations_fmi or observations_fmi_extaws data is in the SpatiaLite cache

* Thu Jun 27 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.27-1.fmi
- Revert to a single database due to speed issues
- Disable shared cache for improved speed

* Mon Jun 24 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.24-1.fmi
- Split flash and mobile data into separate spatialite cache files to avoid multiple write locks to the same database

* Thu Jun 20 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.20-1.fmi
- Added modified_last handling
- Discard values with data_quality > 5

* Sat Jun  8 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.6.8-1.fmi
- Optimized sqlite timestamp parser not to use boost::lexical case which causes (in GNU) global locale locks

* Thu May 23 2019 Anssi Reponen <anssi.reponen@fmi.fi> - 19.5.23-1.fmi
- Bugfix for mobile observations: area- and sounding_type-parameter taken into consideration when fetched data from cache
- Added log message of Dummy cache in creation
- Name of mobileAndExternalDataFilter changed to dataFilter in observation engine settings since it is used also in sounding-query

* Tue May 21 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.5.21-1.fmi
- Fixed SmartSymbol to be a known meta parameter

* Thu May  9 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.5.9-1.fmi
- Optimized nearest station searches to filter acceptable stations before calculating distances

* Thu May 2 2019 Anssi Reponen <anssi.reponen@fmi.fi> - 19.5.22-1.fmi
- Return missing-values for unknown parameters (BRAINSTORM-1520)

* Tue Apr 23 2019 Mika Heiskanen <mika.heiskanen@fmi.fi> - 19.4.23-1.fmi
- It is possible to give period endtime in configuration file (fixedPeriodEndTime parameter). 
This is used in WMS-tests so that GetCapabilities response for observation layers doens't 
change from run to run.
- Dummy cache class added. This is used in WMS tests, where we need no cache-functionality.
- Support for mobile and external producers (curretly RoadCloud, NetAtmo)

* Mon Mar 18 2019 Santeri Oksman <santeri.oksman@fmi.fi> - 19.3.18-1.fmi
- Add support to data independent parameters

* Tue Dec  4 2018 Pertti Kinnia <pertti.kinnia@fmi.fi> - 18.12.4-1.fmi
- Repackaged since Spine::Table size changed

* Wed Nov 21 2018 Mika Heiskanen <heikki.pernu@fmi.fi> - 18.11.21-1.fmi
- Add library binary as the devel package dependency

* Mon Nov 12 2018 Mika Heiskanen <anssi.reponen@fmi.fi> - 18.11.12-1.fmi
- Add data_source-column automatically to observation_data and flash_data tables (BRAINSTORM-1233)

* Fri Nov  9 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.11.9-1.fmi
- Support for data_source-field added (BRAINSTORM-1233)

* Sat Sep 29 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.9.29-1.fmi
- Upgrade to latest fmt

* Fri Sep 28 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.9.28-1.fmi
- Sort nearby stations based on station ID, if the distance is identical to get stable results

* Wed Sep 26 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.9.26-1.fmi
- Fixed finding of nearest stations to check valid time periods correctly

* Tue Sep 18 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.9.18-1.fmi
- Defined boost::shared_ptr<ParamterMap> and boost::shared_ptr<EngineParameyers> as const reference whenever used after creation

* Mon Sep  3 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.9.3-1.fmi
- Improved error messages if station info serialization fails

* Wed Aug 29 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.8.29-1.fmi
- New ParameterMap class written and the corresponding variable is now accessed via boost::shared_ptr<const ParametrMap> (BRAINSTORM-1156)
- Parameter names in observation.conf made uppercase, so case conversions of these parameters has been removed

* Thu Aug 23 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.8.23-1.fmi
- Use requested time interval when deciding which stations are active

* Thu Aug 16 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.8.16-1.fmi
- Avoid boost::lexical_cast due to locale locks

* Mon Aug 13 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.8.13-1.fmi
- Repackaged since Spine::Location size changed

* Wed Jul 25 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.25-1.fmi
- Prefer nullptr over NULL

* Mon Jul 23 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.23-2.fmi
- Serialize station info to a temporary file first to prevent corruption during crashes

* Mon Jul 23 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.23-1.fmi
- Repackaged since spine ValueFormatter ABI changed

* Thu Jul 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.19-2.fmi
- Reduce competition between writers by doing one table update at a time

* Thu Jul 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.19-1.fmi
- Fixed option sqlite.shared_cache to have an effect
- Added option sqlite.read_uncommitted with default value false
- Allow sqlite.cache_size to be negative, which implies number of pages instead of bytes
- Use a single copy of the cache to hold information on rows previously inserted to the observation cache
- Removed unused member from DataItem which messed up cache key calculations

* Mon Jun 18 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.6.18-1.fmi
- Fixed a GROUP BY clause to include all columns required by PostGreSQL

* Fri Jun 15 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.6.15-1.fmi
- Use Fmi::to_iso_string for dates for speed
- Use COALESCE instead of IFNULL in PostGreSQL
- Fixed incorrect throw if location cache could not be updated

* Wed Jun 13 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.6.13-1.fmi
- Dockerfile updated, reduntant console output removed
- Speed up insert performance of PostgreSQL-cache:
- All INSERT statemenst are put into one trasaction
- Own write-mutex dedicated for each table (before there was only one write-mutex for all tables)

* Thu Jun 7 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.6.7-1.fmi
- Speed up insert performance of PostgreSQL-cache
  - All INSERT statemenst are put into one trasaction
  - Indexes are dropped before insert and re-created after insert
  - Own write-mutex dedicated for each table (before there was only one write-mutex for all tables)

* Mon Jun 4 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.6.4-1.fmi
- Docker files for postgresql/postgis updated

* Tue May 29 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.5.29-1.fmi
- Corrected duplicate handling during insert in observation_data and weather_data_qc tables

* Sun May 27 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.27-1.fmi
- Clean the cache every minute instead of every hour, which causes a major increase in response times

* Thu May 24 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.24-2.fmi
- Fixed time interval caching for flash and foreign stations

* Thu May 24 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.24-1.fmi
- Added caching of station ID requests to reduce sqlite pool size requirements

* Wed May 23 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.5.23-1.fmi
- Docker files for postgresql/postgis added

* Tue May 22 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.22-1.fmi
- Added possibility to set sqlite temp_store pragma

* Mon May 21 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.5.21-1.fmi
- Added support for PostgreSQL-cache

* Sun May 20 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.20-1.fmi
- Report more information if unserializing stations fails

* Fri May 11 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.5.11-1.fmi
- Use DateTimeParser instead of TimeParser for speed

* Thu Apr 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.4.19-1.fmi
- Cache available time intervals of cached data to reduce the number of sqlite connection requests

* Sat Apr  7 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.4.7-1.fmi
- Upgrade to boost 1.66

* Tue Apr  3 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.4.3-1.fmi
- Prefer yielding writer threads over sleeping to give more time for sqlite readers

* Tue Mar 20 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.20-2.fmi
- Added explicit initialization of some pointers

* Tue Mar 20 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.20-1.fmi
- Full repackaging of the server

* Mon Mar 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.19-2.fmi
- Removed Engine::setGeonames as obsolete

* Mon Mar 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.19-1.fmi
- obsengine will now register after all caches have been updated

* Thu Mar 15 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.15-2.fmi
- Replaced uses of boost::lexical_cast with non std::locale locking calls

* Thu Mar 15 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.15-1.fmi
- Use fmt::format instead of ostringstream to avoid std::locale locks

* Mon Mar 12 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.12-1.fmi
- Fixed spatialite min/max time methods to accept NULL SQL responses

* Sat Mar 10 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.10-1.fmi
- Use macgyver time to string conversions to avoid global locale locks

* Thu Mar  8 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.8-1.fmi
- Fixed SmartSymbol to return a missing value instead of throwing if required parameters are missing

* Mon Mar  5 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.5-1.fmi
- Added safety check against a missing measurand_id value

* Sat Mar  3 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.3-1.fmi
- Avoid locale copying when converting SQL timestamps to posix_time

* Thu Mar  1 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.1-1.fmi
- Avoid locale copying in case conversions

* Wed Feb 28 2018 Santeri Oksman <santeri.oksman@fmi.fi> - 18.2.28-2.fmi
- Fix wawa parameter handling in SmartSymbol calculation.

* Wed Feb 28 2018 Santeri Oksman <santeri.oksman@fmi.fi> - 18.2.28-1.fmi
- Added night/day calculcation to SmartSymbol

* Tue Feb 27 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.27-2.fmi
- Fixed EngineParameters to recognize the new SmartSymbol parameter
- Meta parameter names are now case independent

* Mon Feb 26 2018  <santeri.oksman@fmi.fi> - 18.2.27-1.fmi
- Added SmartSymbol parameter

* Fri Feb 23 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.23-1.fmi
- Avoid broken datetime() when retrieving flash data

* Thu Feb 22 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.22-1.fmi
- Do not report the engine to be ready before the connection pool is ready
- Improved cleaning logic

* Mon Feb 19 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.19-1.fmi
- Fixed shutdown to exit cleanly

* Fri Feb  9 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.9-1.fmi
- Repackaged since base class SmartMetEngine size changed

* Tue Feb  6 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.6-1.fmi
- Avoid writing same rows to the cache again

* Mon Feb  5 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.5-1.fmi
- Readers sleep 1 ms if DB is locked, writers sleep 5 ms after each bulk insert.

* Fri Feb  2 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.2-1.fmi
- Automatically retry sqlite requests when the db is locked or otherwise busy

* Mon Jan 29 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.1.29-1.fmi
- Use stations.sqlite instead of stations.sqlite.2

* Thu Jan 18 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.1.18-2.fmi
- Added missing transaction commit to updateStations()

* Thu Jan 18 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.1.18-1.fmi
- Added setting sqlite.auto_vacuum with default value NONE
- Added setting sqlite.cache_size with default value zero (use sqlite default)
- Added setting sqlite.threads with default value zero (no helper threads)

* Wed Jan 17 2018 Anssi Reponen <anssi.reponen@fmi.fi> - 18.1.17-1.fmi
- soci-api replaced by sqlit3pp-api: BRAINSTORM-965

* Mon Jan 15 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.1.15-1.fmi
- Recompiled due to postgresql and libpqxx updates

* Mon Oct 23 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.10.23-2.fmi
- Removed Utils::errorLog as obsolete - leave logging to higher levels

* Mon Oct 23 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.10.23-1.fmi
- Fixed spatialite indexes

* Fri Oct 13 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.10.13-1.fmi
- Changed fincacheduration to be an optional parameter with default value zero
- SpatiaLite min/max times are now always read from the database to enable different drivers

* Wed Oct  4 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.10.4-1.fmi
- Changed the getLatestObservationTime type methods to return not_a_date_time if the respective table is empty

* Mon Aug 28 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.8.28-1.fmi
- Upgrade to boost 1.65

* Mon May 29 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.5.29-1.fmi
- Repackaged due to Delfoi changes

* Fri May  5 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.5.5-1.fmi
- Fixed producer endtime metadata to be in UTC time instead of local time

* Thu Apr 20 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.4.20-1.fmi
- Observation metadata feature added

* Wed Apr 19 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.4.19-1.fmi
- Fixed spatialiteFile path to be relative to the configuration file

* Mon Apr 10 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.4.10-1.fmi
- Configuration paths can now be relative

* Sat Apr  8 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.4.8-1.fmi
- Fixed logMessage to always print a space after the timestamp

* Fri Apr  7 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.4.7-2.fmi
- Improved error reporting on serialization failures

* Fri Apr  7 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.4.7-1.fmi
- Fixed to include stations.txt instead of stations.xml

* Thu Apr 6 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.4.6-1.fmi
- Reading cache duration parameters from confgig file moved to database driver

* Wed Apr 5 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.4.5-1.fmi
- Thread handling moved to delfoi-library
- Reading of database-specific parameters from configuration file moved to delfoi-library
- Observation cache -specific parameters read in SpatiaLiteCache.cpp

* Thu Mar 30 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.3.30-1.fmi
- Configuration parameters for cache added and old renamed (all cache parameters are now inside cache group in configuration file):
 ¤ finCacheUpdateInterval (update interval of FMI data, optional, default value is 0 [no updates])
 ¤ extCacheUpdateInterval  (update interval of non-FMI data, optional, default value is 0 [no updates])
 ¤ flashCacheUpdateInterval (update interval of flash data, optional, default value is 0 [no updates])
 ¤ finCacheDuration (max lifetime of FMI data, mandatory)
 ¤ extCacheDuration (max lifetime of non-FMI data, mandatory)
 ¤ flashCacheDuration (max lifetime of flash data, mandatory)
 ¤ disableAllCacheUpdates (disables all cache updates, default values is false)
 ¤ locationCacheSize (max number of stations in location cache, mandatory)
- jss dependencies removed
- ObservationCacheParameters-struct moved into separate header file

* Tue Mar 28 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.3.28-1.fmi
- references to oracle removed from Makefile and spec-file
- 'dbDriverFile' configuration parameter added: 
contains library file name of database driver, if missing or empty DummyDatabaseDriver is created
- Database driver module is loaded dynamically
- MastQuery and VerifiableMessageQuery files moved here from delfoi library
- missing cnf-directory added

* Thu Mar 23 2017 Anssi Reponen <anssi.reponen@fmi.fi> - 17.3.23-1.fmi
- Oracle dependent code moved to delfoi-library
