#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "RoadAndForeignIds.h"
#include "Utils.h"
#include <macgyver/DateTime.h>
#include <macgyver/LocalDateTime.h>
#include <macgyver/TimeZones.h>
#include <spine/ParameterTranslations.h>
#include <spine/Station.h>
#include <timeseries/TimeSeries.h>
#include <timeseries/TimeSeriesTypes.h>
#include <initializer_list>
#include <libconfig.h++>
#include <memory>
#include <optional>
#include <string>

using namespace SmartMet::Engine::Observation;
using namespace SmartMet::Engine::Observation::Utils;

TEST_CASE("Parameter name parsing")
{
  SECTION("removePrefix")
  {
    std::string name = "qc_TA_PT1H_AVG";
    REQUIRE(removePrefix(name, "qc_"));
    REQUIRE(name == "TA_PT1H_AVG");
    REQUIRE_FALSE(removePrefix(name, "qc_"));

    // The prefix alone is not removed
    std::string prefix = "qc_";
    REQUIRE_FALSE(removePrefix(prefix, "qc_"));
    REQUIRE(prefix == "qc_");
  }

  SECTION("trimCommasFromEnd")
  {
    REQUIRE(trimCommasFromEnd("1,2,3,,,") == "1,2,3");
    REQUIRE(trimCommasFromEnd("1,2,3") == "1,2,3");
    REQUIRE(trimCommasFromEnd(",,,") == "");
    REQUIRE(trimCommasFromEnd("") == "");
  }

  SECTION("parseParameterName strips the qc prefix and the sensor number")
  {
    REQUIRE(parseParameterName("Temperature") == "temperature");
    REQUIRE(parseParameterName("KELI_2") == "keli");
    REQUIRE(parseParameterName("qc_KELI_2") == "keli");
    // The last part is not a number, hence it is not a sensor number
    REQUIRE(parseParameterName("TA_PT1H_AVG") == "ta_pt1h_avg");
    REQUIRE(parseParameterName("TRS_10MIN_DIF") == "trs_10min_dif");
    REQUIRE(parseParameterName("TRS_10MIN_DIF_1") == "trs_10min_dif");
  }

  SECTION("parseSensorNumber defaults to 1")
  {
    REQUIRE(parseSensorNumber("KELI_2") == 2);
    REQUIRE(parseSensorNumber("KELI") == 1);
    REQUIRE(parseSensorNumber("TA_PT1H_AVG") == 1);
    REQUIRE(parseSensorNumber("TRS_10MIN_DIF_3") == 3);
  }
}

TEST_CASE("Day limits")
{
  const Fmi::DateTime t(Fmi::Date(2013, 8, 5), Fmi::Hours(13) + Fmi::Minutes(45));
  REQUIRE(day_start(t) == Fmi::DateTime(Fmi::Date(2013, 8, 5), Fmi::Hours(0)));
  REQUIRE(day_end(t) == Fmi::DateTime(Fmi::Date(2013, 8, 6), Fmi::Hours(0)));

  // Midnight is the start of its own day
  const Fmi::DateTime midnight(Fmi::Date(2013, 8, 5), Fmi::Hours(0));
  REQUIRE(day_start(midnight) == midnight);
  REQUIRE(day_end(midnight) == Fmi::DateTime(Fmi::Date(2013, 8, 6), Fmi::Hours(0)));

  // Year change
  const Fmi::DateTime newyear(Fmi::Date(2013, 12, 31), Fmi::Hours(23));
  REQUIRE(day_end(newyear) == Fmi::DateTime(Fmi::Date(2014, 1, 1), Fmi::Hours(0)));

  // Special values pass through
  REQUIRE(day_start(Fmi::DateTime()).is_not_a_date_time());
  REQUIRE(day_end(Fmi::DateTime()).is_not_a_date_time());
}

TEST_CASE("Station utilities")
{
  SECTION("removeDuplicateStations keeps the first occurrence")
  {
    SmartMet::Spine::Stations stations(4);
    stations[0].fmisid = 101004;
    stations[0].distance = "1";
    stations[1].fmisid = 100971;
    stations[2].fmisid = 101004;
    stations[2].distance = "2";
    stations[3].fmisid = 100968;

    auto result = removeDuplicateStations(stations);
    REQUIRE(result.size() == 3);
    REQUIRE(result[0].fmisid == 101004);
    REQUIRE(result[0].distance == "1");
    REQUIRE(result[1].fmisid == 100971);
    REQUIRE(result[2].fmisid == 100968);
  }

  SECTION("calculateStationDirection gives the bearing from the requested point")
  {
    SmartMet::Spine::Station station;
    station.requestedLon = 25;
    station.requestedLat = 60;

    station.longitude = 25;
    station.latitude = 61;
    calculateStationDirection(station);
    REQUIRE(station.stationDirection == Approx(0.0));

    station.longitude = 25;
    station.latitude = 59;
    calculateStationDirection(station);
    REQUIRE(station.stationDirection == Approx(180.0));

    station.longitude = 26;
    station.latitude = 60;
    calculateStationDirection(station);
    REQUIRE(station.stationDirection > 89);
    REQUIRE(station.stationDirection < 90);

    station.longitude = 24;
    station.latitude = 60;
    calculateStationDirection(station);
    REQUIRE(station.stationDirection > 270);
    REQUIRE(station.stationDirection < 271);

    // Kumpula -> Kaisaniemi: about 0.92 km west and 3.10 km south, rounded to 0.1 degrees
    station.requestedLon = 24.96131;
    station.requestedLat = 60.20307;
    station.longitude = 24.94459;
    station.latitude = 60.17523;
    calculateStationDirection(station);
    REQUIRE(station.stationDirection == Approx(196.6).margin(1e-9));
  }
}

TEST_CASE("FMISID values")
{
  REQUIRE(getStringValue(SmartMet::TimeSeries::Value(101004)) == "101004");
  REQUIRE(getStringValue(SmartMet::TimeSeries::Value(std::string("101004"))) == "101004");
  REQUIRE(getStringValue(SmartMet::TimeSeries::Value(101004.0)) == "101004");
  REQUIRE_THROWS(getStringValue(SmartMet::TimeSeries::Value(SmartMet::TimeSeries::None())));
}

TEST_CASE("Smartsymbol from wawa, cloudiness and temperature")
{
  Fmi::TimeZones timezones;
  auto tz = timezones.time_zone_from_string("Europe/Helsinki");
  const Fmi::LocalDateTime noon(Fmi::Date(2013, 8, 5), Fmi::Hours(12), tz);
  const Fmi::LocalDateTime midnight(Fmi::Date(2013, 12, 5), Fmi::Hours(0), tz);
  const double lat = 60.2;
  const double lon = 24.96;

  SECTION("No precipitation follows the cloudiness")
  {
    REQUIRE(calcSmartsymbolNumber(0, 0, 15, noon, lat, lon) == 1);
    REQUIRE(calcSmartsymbolNumber(0, 1, 15, noon, lat, lon) == 2);
    REQUIRE(calcSmartsymbolNumber(0, 4, 15, noon, lat, lon) == 4);
    REQUIRE(calcSmartsymbolNumber(0, 7, 15, noon, lat, lon) == 6);
    REQUIRE(calcSmartsymbolNumber(0, 8, 15, noon, lat, lon) == 7);
    // Fog group has a different overcast symbol
    REQUIRE(calcSmartsymbolNumber(30, 8, 15, noon, lat, lon) == 9);
  }

  SECTION("Precipitation depends on the temperature and cloudiness")
  {
    // Rain or snow depending on the temperature
    REQUIRE(calcSmartsymbolNumber(41, 4, 5, noon, lat, lon) == 31);
    REQUIRE(calcSmartsymbolNumber(41, 4, -5, noon, lat, lon) == 51);
    // Cloudiness levels of the three level scale
    REQUIRE(calcSmartsymbolNumber(61, 5, 5, noon, lat, lon) == 31);
    REQUIRE(calcSmartsymbolNumber(61, 7, 5, noon, lat, lon) == 34);
    REQUIRE(calcSmartsymbolNumber(61, 9, 5, noon, lat, lon) == 37);
    // Fixed symbols
    REQUIRE(calcSmartsymbolNumber(51, 8, 5, noon, lat, lon) == 11);
    REQUIRE(calcSmartsymbolNumber(77, 8, -5, noon, lat, lon) == 57);
  }

  SECTION("Night symbols are offset by 100")
  {
    REQUIRE(calcSmartsymbolNumber(0, 0, -5, midnight, lat, lon) == 101);
    REQUIRE(calcSmartsymbolNumber(61, 9, 5, midnight, lat, lon) == 137);
  }

  SECTION("Unknown codes and invalid cloudiness give no symbol")
  {
    REQUIRE_FALSE(calcSmartsymbolNumber(99, 4, 5, noon, lat, lon).has_value());
    REQUIRE_FALSE(calcSmartsymbolNumber(0, 10, 5, noon, lat, lon).has_value());
    REQUIRE_FALSE(calcSmartsymbolNumber(51, 10, 5, noon, lat, lon).has_value());
  }
}

TEST_CASE("Smartsymbol text")
{
  libconfig::Config config;
  config.readString(
      "language = \"en\";\n"
      "parameter_translations:\n"
      "{\n"
      "  SmartSymbolText:\n"
      "  (\n"
      "    { value = 1; en = \"clear\"; fi = \"selkeaa\"; },\n"
      "    { value = 37; en = \"heavy rain\"; fi = \"rankkaa sadetta\"; }\n"
      "  );\n"
      "};\n");

  setParameterTranslations(std::make_shared<SmartMet::Spine::ParameterTranslations>(config));

  SECTION("Day symbols are translated")
  {
    REQUIRE(smartSymbolText(1, "fi") == std::string("selkeaa"));
    REQUIRE(smartSymbolText(1, "en") == std::string("clear"));
    REQUIRE(smartSymbolText(37, "fi") == std::string("rankkaa sadetta"));
  }

  SECTION("Night symbols are translated as day symbols")
  {
    REQUIRE(smartSymbolText(101, "fi") == std::string("selkeaa"));
    REQUIRE(smartSymbolText(137, "en") == std::string("heavy rain"));
  }

  SECTION("Unknown language falls back to the default language")
  {
    REQUIRE(smartSymbolText(1, "sv") == std::string("clear"));
  }

  SECTION("Unknown symbols have no translation")
  {
    REQUIRE_FALSE(smartSymbolText(2, "fi").has_value());
  }

  SECTION("Without translations nothing is translated")
  {
    setParameterTranslations(nullptr);
    REQUIRE_FALSE(smartSymbolText(1, "fi").has_value());
  }
}

TEST_CASE("Road and foreign parameter ids")
{
  RoadAndForeignIds ids;

  SECTION("Names map to numbers per producer")
  {
    REQUIRE(ids.stringToInteger("TA", "foreign") == 1);
    REQUIRE(ids.stringToInteger("ILMA", "road") == 1);
    REQUIRE(ids.stringToInteger("KELI", "road") == 86);
    REQUIRE(ids.stringToInteger("TA", "road") == 9999);
    REQUIRE(ids.stringToInteger("NOSUCH", "foreign") == 9999);
    REQUIRE_THROWS(ids.stringToInteger("TA", "nosuchproducer"));
  }

  SECTION("Without a producer foreign names are searched first")
  {
    REQUIRE(ids.stringToInteger("TA") == 1);
    REQUIRE(ids.stringToInteger("KELI") == 86);
    REQUIRE(ids.stringToInteger("NOSUCH") == 9999);
  }

  SECTION("Numbers map back to names")
  {
    REQUIRE(ids.integerToString(1, "foreign") == "TA");
    REQUIRE(ids.integerToString(1, "road") == "ILMA");
    REQUIRE(ids.integerToString(86, "road") == "KELI");
    REQUIRE(ids.integerToString(123456, "road") == "MISSING");
    REQUIRE_THROWS(ids.integerToString(1, "nosuchproducer"));
  }

  SECTION("Every road and foreign name round trips unless it is an alias")
  {
    for (const auto* name : {"TA", "RH", "PSEA", "WS", "WD", "VV", "WW", "SD"})
      REQUIRE(ids.integerToString(ids.stringToInteger(name, "foreign"), "foreign") == name);
    for (const auto* name : {"ILMA", "TIE", "MAAL", "KELI", "VARO", "SADE", "TSUUNT", "VIS"})
      REQUIRE(ids.integerToString(ids.stringToInteger(name, "road"), "road") == name);
  }
}

TEST_CASE("Road weather precipitation to ww conversion")
{
  SECTION("Dry weather is ww 0")
  {
    REQUIRE(calcRoadWW(0, 7) == 0);
    REQUIRE(calcRoadWW(0, 8) == 0);
    REQUIRE(calcRoadWW(1, 7) == 0);
    REQUIRE(calcRoadWW(1, 8) == 0);
  }

  SECTION("Drizzle, rain and snow use the continuous codes")
  {
    REQUIRE(calcRoadWW(1, 9) == 51);
    REQUIRE(calcRoadWW(2, 9) == 53);
    REQUIRE(calcRoadWW(3, 9) == 55);
    REQUIRE(calcRoadWW(1, 10) == 61);
    REQUIRE(calcRoadWW(2, 10) == 63);
    REQUIRE(calcRoadWW(3, 10) == 65);
    REQUIRE(calcRoadWW(1, 11) == 71);
    REQUIRE(calcRoadWW(2, 11) == 73);
    REQUIRE(calcRoadWW(3, 11) == 75);
  }

  SECTION("Freezing precipitation")
  {
    REQUIRE(calcRoadWW(1, 18) == 56);
    REQUIRE(calcRoadWW(2, 18) == 57);
    REQUIRE(calcRoadWW(3, 18) == 57);
    REQUIRE(calcRoadWW(1, 19) == 66);
    REQUIRE(calcRoadWW(2, 19) == 67);
    REQUIRE(calcRoadWW(3, 19) == 67);
  }

  SECTION("Liquid forms without intensity are dry")
  {
    for (int rform : {9, 10, 11, 18, 19})
      REQUIRE(calcRoadWW(0, rform) == 0);
  }

  SECTION("Sleet, hail and solid forms are reported even without intensity")
  {
    REQUIRE(calcRoadWW(0, 12) == 68);
    REQUIRE(calcRoadWW(1, 12) == 68);
    REQUIRE(calcRoadWW(2, 12) == 69);
    REQUIRE(calcRoadWW(3, 13) == 69);
    REQUIRE(calcRoadWW(0, 14) == 89);
    REQUIRE(calcRoadWW(2, 14) == 90);
    REQUIRE(calcRoadWW(0, 15) == 76);
    REQUIRE(calcRoadWW(3, 16) == 77);
    REQUIRE(calcRoadWW(1, 17) == 87);
    REQUIRE(calcRoadWW(3, 17) == 88);
  }

  SECTION("Snowfall intensities override liquid forms")
  {
    REQUIRE(calcRoadWW(4, 7) == 71);
    REQUIRE(calcRoadWW(5, 10) == 73);
    REQUIRE(calcRoadWW(6, 19) == 75);
    REQUIRE(calcRoadWW(5, 13) == 69);  // sleet still wins
  }

  SECTION("Unknown codes are missing")
  {
    REQUIRE_FALSE(calcRoadWW(-1, 10));
    REQUIRE_FALSE(calcRoadWW(7, 10));
    REQUIRE_FALSE(calcRoadWW(1, 0));
    REQUIRE_FALSE(calcRoadWW(1, 20));
  }
}

TEST_CASE("Road weather precipitation to wawa conversion")
{
  SECTION("Dry weather is wawa 0")
  {
    REQUIRE(calcRoadWaWa(0, 7) == 0);
    REQUIRE(calcRoadWaWa(0, 8) == 0);
    REQUIRE(calcRoadWaWa(1, 7) == 0);
  }

  SECTION("Very light precipitation of unknown form is reported")
  {
    REQUIRE(calcRoadWaWa(1, 8) == 41);
    REQUIRE(calcRoadWaWa(2, 8) == 41);
    REQUIRE(calcRoadWaWa(3, 8) == 42);
  }

  SECTION("Drizzle, rain and snow")
  {
    REQUIRE(calcRoadWaWa(1, 9) == 51);
    REQUIRE(calcRoadWaWa(2, 9) == 52);
    REQUIRE(calcRoadWaWa(3, 9) == 53);
    REQUIRE(calcRoadWaWa(1, 10) == 61);
    REQUIRE(calcRoadWaWa(2, 10) == 62);
    REQUIRE(calcRoadWaWa(3, 10) == 63);
    REQUIRE(calcRoadWaWa(1, 11) == 71);
    REQUIRE(calcRoadWaWa(2, 11) == 72);
    REQUIRE(calcRoadWaWa(3, 11) == 73);
  }

  SECTION("Freezing precipitation")
  {
    REQUIRE(calcRoadWaWa(1, 18) == 54);
    REQUIRE(calcRoadWaWa(2, 18) == 55);
    REQUIRE(calcRoadWaWa(3, 18) == 56);
    REQUIRE(calcRoadWaWa(1, 19) == 64);
    REQUIRE(calcRoadWaWa(2, 19) == 65);
    REQUIRE(calcRoadWaWa(3, 19) == 66);
  }

  SECTION("Sleet, hail and solid forms are reported even without intensity")
  {
    REQUIRE(calcRoadWaWa(0, 12) == 67);
    REQUIRE(calcRoadWaWa(2, 13) == 68);
    REQUIRE(calcRoadWaWa(0, 14) == 89);
    REQUIRE(calcRoadWaWa(3, 14) == 89);
    REQUIRE(calcRoadWaWa(0, 15) == 78);
    REQUIRE(calcRoadWaWa(3, 16) == 77);
    REQUIRE(calcRoadWaWa(1, 17) == 74);
    REQUIRE(calcRoadWaWa(2, 17) == 75);
    REQUIRE(calcRoadWaWa(3, 17) == 76);
  }

  SECTION("Snowfall intensities override liquid forms")
  {
    REQUIRE(calcRoadWaWa(4, 7) == 71);
    REQUIRE(calcRoadWaWa(5, 10) == 72);
    REQUIRE(calcRoadWaWa(6, 19) == 73);
    REQUIRE(calcRoadWaWa(5, 13) == 68);  // sleet still wins
  }

  SECTION("Unknown codes are missing")
  {
    REQUIRE_FALSE(calcRoadWaWa(-1, 10));
    REQUIRE_FALSE(calcRoadWaWa(7, 10));
    REQUIRE_FALSE(calcRoadWaWa(1, 0));
    REQUIRE_FALSE(calcRoadWaWa(1, 20));
  }
}

// A late observation older than the start of a cache must not make the cache claim it holds
// the whole period before its start. Only a fake cache takes its start from the data.
TEST_CASE("A cache fill never moves the start of the cache earlier")
{
  const auto t1 = Fmi::DateTime::from_string("2026-11-01 00:00:00");
  const auto t2 = Fmi::DateTime::from_string("2026-11-02 00:00:00");
  const auto nadt = Fmi::DateTime::NOT_A_DATE_TIME;

  CHECK(cache_start_after_fill(t2, t1, false) == t2);  // late old observation
  CHECK(cache_start_after_fill(t1, t2, false) == t2);  // the old data is gone
  CHECK(cache_start_after_fill(nadt, t1, false) == t1);  // the first fill
  CHECK(cache_start_after_fill(t2, nadt, false) == t2);  // nothing in the cache
  CHECK(cache_start_after_fill(t2, t1, true) == t1);  // fake cache
}
