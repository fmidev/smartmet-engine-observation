#define CATCH_CONFIG_MAIN

#if __cplusplus >= 201402L
#include <catch2/catch.hpp>
#else
#include <catch/catch.hpp>
#endif

#include "Property.h"
#include <macgyver/DateTime.h>
#include <any>
#include <memory>
#include <string>
#include <vector>

using namespace SmartMet::Engine::Observation;

// Regression tests for H-11: WFS stored-query Oracle SQL injection. Request
// controlled string values are rendered as '...' into the SQL WHERE clause by
// Property::Base. Embedded single quotes must be doubled so they cannot break
// out of the string literal.

TEST_CASE("Plain string value is quoted unchanged")
{
  Property::IsEqualTo op;
  auto expr = op.get("name", std::any(std::string("Helsinki")))->getExpression("view");
  CHECK(expr == "view.name = 'Helsinki'");
}

TEST_CASE("Single quote in string value is doubled (escaped)")
{
  Property::IsEqualTo op;
  auto expr = op.get("name", std::any(std::string("O'Brien")))->getExpression("view");
  CHECK(expr == "view.name = 'O''Brien'");
}

TEST_CASE("SQL injection attempt is neutralized")
{
  Property::IsEqualTo op;
  const std::string attack = "x' OR '1'='1";
  auto expr = op.get("name", std::any(attack))->getExpression("view");
  // Every single quote in the payload must be doubled so it stays inside the
  // literal and cannot inject a boolean tautology.
  CHECK(expr == "view.name = 'x'' OR ''1''=''1'");
}

TEST_CASE("Vector of strings escapes each element")
{
  Property::IsOneOf op;
  std::vector<std::string> values{"a'b", "c"};
  auto expr = op.get("name", std::any(values))->getExpression("view");
  CHECK(expr == "view.name  IN  ('a''b', 'c')");
}

TEST_CASE("PostgreSQL rendering also escapes single quotes")
{
  Property::IsEqualTo op;
  auto expr = op.get("name", std::any(std::string("a'b")))->getExpression("view", "postgresql");
  CHECK(expr == "view.name = 'a''b'");
}

TEST_CASE("Null tests are rendered as IS NULL and IS NOT NULL")
{
  Property::IsNull isnull;
  CHECK(isnull.get("name", std::any())->getExpression("view") == "view.name IS NULL");
  CHECK(isnull.get("name", std::any())->getExpression("view", "postgresql") ==
        "view.name IS NULL");

  Property::IsNotNull isnotnull;
  CHECK(isnotnull.get("name", std::any())->getExpression("view") == "view.name IS NOT NULL");
  CHECK(isnotnull.get("name", std::any())->getExpression("view", "postgresql") ==
        "view.name IS NOT NULL");
}

TEST_CASE("A time is a quoted literal for PostgreSQL")
{
  Property::IsGreaterThanOrEqualTo op;
  auto t = Fmi::DateTime::from_string("2024-01-02 03:04:05");
  CHECK(op.get("obstime", std::any(t))->getExpression("view", "postgresql") ==
        "view.obstime >= '2024-Jan-02 03:04:05'");
  // The Oracle form is not changed
  CHECK(op.get("obstime", std::any(t))->getExpression("view") ==
        "view.obstime >= TO_DATE('2024-Jan-02 03:04:05','YYYY-MM-DD HH24:MI:SS')");
}
