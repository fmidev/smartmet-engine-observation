#pragma once

#define PI 3.14159265358979323846

#include "ParameterMap.h"
#include <macgyver/DateTime.h>
#include <macgyver/LocalDateTime.h>
#include <spine/Station.h>
#include <timeseries/TimeSeries.h>
#include <timeseries/TimeSeriesInclude.h>
#include <memory>
#include <optional>
#include <string>

namespace SmartMet::Engine::Observation
{
class Settings;
}  // namespace SmartMet::Engine::Observation
namespace SmartMet::Spine
{
class Parameter;
class ParameterTranslations;
}  // namespace SmartMet::Spine

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
struct FlashCounts
{
  int flashcount{0};
  int strokecount{0};
  int iccount{0};
};

namespace Utils
{
/** \brief Remove given prefix from an input string.
 * @param[in,out] parameter The string from which the prefix is wanted to remove.
 * @param[in] prefix The prefix string we are looking for.
 * @return true if the given prefix is found and removed otherwise false.
 */
bool removePrefix(std::string& parameter, const std::string& prefix);

/** *\brief Return true of a parameter looks to be normal enough to be an observation
 */

bool not_special(const Spine::Parameter& theParam);

std::string trimCommasFromEnd(const std::string& what);

std::string translateParameter(const std::string& paramname,
                               const std::string& stationType,
                               const ParameterMap& parameterMap);

void calculateStationDirection(Spine::Station& station);
double deg2rad(double deg);
double rad2deg(double rad);

std::string windCompass8(double direction, const std::string& missingValue);
std::string windCompass16(double direction, const std::string& missingValue);
std::string windCompass32(double direction, const std::string& missingValue);

std::string parseParameterName(const std::string& parameter);
int parseSensorNumber(const std::string& parameter);

Spine::Stations removeDuplicateStations(const Spine::Stations& stations);

// Rounded to seconds
Fmi::DateTime utc_second_clock();

// ----------------------------------------------------------------------
/*!
 * \brief Round down the given time to start of day
 */
// ----------------------------------------------------------------------
Fmi::DateTime day_start(const Fmi::DateTime& t);

// ----------------------------------------------------------------------
/*!
 * \brief Round up the given time to end of day
 */
// ----------------------------------------------------------------------
Fmi::DateTime day_end(const Fmi::DateTime& t);

// ----------------------------------------------------------------------
/*!
 * \brief The start of the cached period after a cache fill
 *
 * A fill never moves the start earlier: a late observation older than the
 * start does not mean the cache holds the whole period before it. A fake
 * cache is filled with a fixed period, which sets its start.
 */
// ----------------------------------------------------------------------
Fmi::DateTime cache_start_after_fill(const Fmi::DateTime& current,
                                     const Fmi::DateTime& oldest,
                                     bool fake_cache);

// ----------------------------------------------------------------------
/*!
 * \brief Write message to std::cout if quiet flag is false
 */
// ----------------------------------------------------------------------
void logMessage(const std::string& message, bool quiet);

// ----------------------------------------------------------------------
/*!
 * \brief Convert road weather station precipitation observations to a WMO 4677 ww code
 *
 * \param r Precipitation intensity (SADE): 0 dry, 1 slight, 2 moderate, 3 heavy,
 *          4-6 slight/moderate/heavy snowfall
 * \param rform Precipitation form (RST): 7 dry, 8 very light, 9 drizzle, 10 rain, 11 snow,
 *          12 wet sleet, 13 sleet, 14 hail, 15 ice crystals, 16 snow grains,
 *          17 snow pellets, 18 freezing drizzle, 19 freezing rain
 * \return ww code, 0 for no precipitation, empty for unknown codes
 */
// ----------------------------------------------------------------------

std::optional<int> calcRoadWW(int r, int rform);

// ----------------------------------------------------------------------
/*!
 * \brief Convert road weather station precipitation observations to a WMO 4680 wawa code
 *
 * wawa is the code table of automatic stations, the same as most FMI stations report.
 * The arguments are the same as for calcRoadWW.
 *
 * \return wawa code, 0 for no precipitation, empty for unknown codes
 */
// ----------------------------------------------------------------------

std::optional<int> calcRoadWaWa(int r, int rform);

// ----------------------------------------------------------------------
/*!
 * \brief Calculate the weather symbol using wawa code, temperature and cloudiness
 *
 * The logic is described in:
 * https://wiki.fmi.fi/display/PROJEKTIT/Havaintojen+muuntaminen+SmartSymboliksi
 */
// ----------------------------------------------------------------------

std::optional<int> calcSmartsymbolNumber(int wawa,
                                         int cloudiness,
                                         double temperature,
                                         const Fmi::LocalDateTime& ldt,
                                         double lat,
                                         double lon);

// ----------------------------------------------------------------------
/*!
 * \brief Set the parameter translations used for textual observation parameters
 */
// ----------------------------------------------------------------------

void setParameterTranslations(const std::shared_ptr<Spine::ParameterTranslations>& translations);

// ----------------------------------------------------------------------
/*!
 * \brief Translate a SmartSymbol number to text
 *
 * Night symbols (100+) are translated as the respective day symbols just like
 * the querydata engine does for forecasts.
 */
// ----------------------------------------------------------------------

std::optional<std::string> smartSymbolText(int smartsymbol, const std::string& language);

// ----------------------------------------------------------------------
/*!
 * \brief Allocates and initializes a result vector for a query
 *
 */
// ----------------------------------------------------------------------

TS::TimeSeriesVectorPtr initializeResultVector(const Settings& settings);

// ----------------------------------------------------------------------
/*!
 * \brief converts epoch toptime
 *
 */
// ----------------------------------------------------------------------

Fmi::DateTime epoch2ptime(double epoch);

// ----------------------------------------------------------------------
/*!
 * \brief converts TS::Value to string
 *
 */
// ----------------------------------------------------------------------

std::string getStringValue(const TS::Value& tv);

// ----------------------------------------------------------------------
/*!
 * \brief Checks weather specified parameter name with specified stationtype can be found in
 * parameterMap
 *
 */
// ----------------------------------------------------------------------

bool isParameter(const std::string& name,
                 const std::string& stationType,
                 const ParameterMap& parameterMap);

// ----------------------------------------------------------------------
/*!
 * \brief Checks weather specified parameter name can be found in parameterMap
 *
 */
// ----------------------------------------------------------------------

bool isParameterVariant(const std::string& name, const ParameterMap& parameterMap);

// Make sure LC_NUMERIC uses a decimal point, which the database value parsing
// requires. The server sets LC_NUMERIC once at startup; the drivers used to
// call setlocale() themselves, which changes the whole process while other
// engines may be initializing in parallel. With older servers the locale is
// still set here, with a warning.
void requireDecimalPoint();

// Measurement parameter names for a given magnetometer level.
struct MagnetometerParamNames
{
  std::string x, y, z, t, f;
};

// Map a magnetometer level (10 / 60 / 110) to parameter names via the parameter map.
MagnetometerParamNames getMagnetometerParamNames(int level, const ParameterMapPtr& paramMap);

}  // namespace Utils
}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
