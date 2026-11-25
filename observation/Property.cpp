#include "Property.h"
#include <macgyver/DateTime.h>
#include <macgyver/Exception.h>
#include <macgyver/Join.h>
#include <macgyver/StringConversion.h>
#include <macgyver/TypeMap.h>
#include <macgyver/TypeName.h>
#include <algorithm>
#include <cstdint>
#include <functional>
#include <iterator>
#include <type_traits>
#include <vector>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
namespace Property
{
Base::Base() = default;
Base::~Base() = default;
IsEqualTo::~IsEqualTo() = default;
IsLessThan::~IsLessThan() = default;
IsNotEqualTo::~IsNotEqualTo() = default;
IsLessThanOrEqualTo::~IsLessThanOrEqualTo() = default;
IsGreaterThan::~IsGreaterThan() = default;
IsGreaterThanOrEqualTo::~IsGreaterThanOrEqualTo() = default;
IsNull::~IsNull() = default;
IsNotNull::~IsNotNull() = default;
IsNil::~IsNil() = default;
IsLike::~IsLike() = default;
IsBetween::~IsBetween() = default;
IsOneOf::~IsOneOf() = default;
IsNotOf::~IsNotOf() = default;
MinuteValueModuloIsEqualToZero::~MinuteValueModuloIsEqualToZero() = default;

Base::Base(const Base& other)
{
  try
  {
    m_property = other.m_property;
    m_toWhat = other.m_toWhat;
    m_operator = other.m_operator;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Base::NameType Base::getExpression(const NameType& viewName,
                                   const std::string& database /*= "oracle"*/) const
{
  try
  {
    std::string retVal;
    retVal.append(viewName)
        .append(".")
        .append(m_property)
        .append(" ")
        .append(m_operator)
        .append(" ")
        .append(toWhatString(m_toWhat, database));

    return retVal;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

namespace
{
using value2str_t = std::function<std::string(const std::any&, const std::string)>;

struct TypeConv
{
  value2str_t convert;
  std::string name;
  bool is_vector = false;
};

// Escape a request-controlled string so it can be safely embedded as an SQL
// string literal. Doubling single quotes is the standard escape for both Oracle
// and PostgreSQL (with standard conforming strings) and prevents SQL injection
// via WFS stored-query string values.
std::string escapeSqlStringLiteral(const std::string& value)
{
  std::string result;
  result.reserve(value.size() + 2);
  for (const char c : value)
  {
    if (c == '\'')
      result += "''";
    else
      result += c;
  }
  return result;
}

template <typename ValueType>
std::string value_vect2str(const std::any& value, const std::string& database, value2str_t conv)
{
  std::vector<std::string> parts;
  const std::vector<ValueType>& args = std::any_cast<std::vector<ValueType> >(value);
  std::transform(args.begin(),
                 args.end(),
                 std::back_inserter(parts),
                 [&database, &conv](const ValueType& x) { return conv(x, database); });
  return "(" + Fmi::join(parts, ", ") + ")";
}

template <typename ValueType>
void add_type(Fmi::TypeMap<TypeConv>& type_map, const value2str_t& f, const std::string& type_name)
{
  type_map.add<ValueType>({f, type_name, false});
  type_map.add<std::vector<ValueType> >(
      {[f](const std::any& value, const std::string& database) -> std::string
       { return value_vect2str<ValueType>(value, database, f); },
       type_name,
       true});
}

template <typename ValueType>
void add_type(Fmi::TypeMap<TypeConv>& type_map, const std::string& type_name)
{
  const auto f = [](const std::any& value, const std::string&) -> std::string
  { return Fmi::to_string(std::any_cast<ValueType>(value)); };
  type_map.add<ValueType>({f, type_name, false});
  type_map.add<std::vector<ValueType> >(
      {[f](const std::any& value, const std::string& database) -> std::string
       { return value_vect2str<ValueType>(value, database, f); },
       type_name,
       true});
}

template <typename ValueType>
Fmi::TypeMap<TypeConv>& add_types(Fmi::TypeMap<TypeConv>& type_map, const std::string& type_name)
{
  add_type<ValueType>(type_map, type_name);
  return type_map;
}

template <typename ValueType, typename... RemainingTypes>
std::enable_if_t<(sizeof...(RemainingTypes) > 0), Fmi::TypeMap<TypeConv>&> add_types(
    Fmi::TypeMap<TypeConv>& type_map, const std::string& type_name)
{
  add_type<ValueType>(type_map, type_name);
  if (sizeof...(RemainingTypes) > 0)
  {
    add_types<RemainingTypes...>(type_map, type_name);
  }
  return type_map;
}

Fmi::TypeMap<TypeConv> create_value_to_string_converter()
{
  Fmi::TypeMap<TypeConv> conv;

  add_types<int16_t, uint16_t, int32_t, uint32_t, int64_t, uint64_t>(conv, "int");

  add_types<float>(conv, "float");

  add_types<double>(conv, "double");

  add_type<std::string>(
      conv,
      [](const std::any& value, const std::string&) -> std::string
      { return "'" + escapeSqlStringLiteral(std::any_cast<std::string>(value)) + "'"; },
      "string");

  add_type<Fmi::DateTime>(
      conv,
      [](const std::any& value, const std::string& database) -> std::string
      {
        if (database == "oracle")
          return "TO_DATE('" + Fmi::to_simple_string(std::any_cast<Fmi::DateTime>(value)) +
                 "','YYYY-MM-DD HH24:MI:SS')";
        // PostgreSQL
        return "'" + Fmi::to_simple_string(std::any_cast<Fmi::DateTime>(value)) + "'";
      },
      "Fmi::DateTime");
  return conv;
};

Fmi::TypeMap<TypeConv>& get_value_to_string_converter_map()
{
  static auto converter_map = create_value_to_string_converter();
  return converter_map;
}

}  // namespace

Base::NameType Base::toWhatString(const std::any& value,
                                  const std::string& database /*= "oracle"*/) const
{
  try
  {
    static auto converter_map = get_value_to_string_converter_map();

    value2str_t converter;

    try
    {
      const auto& conv_info = converter_map[value];
      converter = conv_info.convert;
    }
    catch (...)
    {
      throw Fmi::Exception::Trace(BCP,
                                  "Warning: " + METHOD_NAME + ": Unsupported data type " +
                                      Fmi::demangle_cpp_type_name(value.type().name()));
    }

    return converter(value, database);
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Base::NameType Base::getValueTypeString() const
{
  static auto converter_map = get_value_to_string_converter_map();

  try
  {
    return converter_map[m_toWhat].name;
  }
  catch (...)
  {
    return "unknown";
  }
}

void Base::set(const NameType& property, const std::any& toWhat, const NameType& op)
{
  // Verify that provided value (toWhat) is compatible with operation
  static auto converter_map = get_value_to_string_converter_map();
  const auto& conv_info = converter_map[toWhat];
  if (conv_info.is_vector ^ has_vector_argument())
  {
    throw Fmi::Exception(BCP,
                         std::string("Argument type conflict - required ") +
                             (has_vector_argument() ? "vector" : "scalar") + ", got " +
                             (conv_info.is_vector ? "vector" : "scalar"));
  }

  m_property = property;
  m_toWhat = toWhat;
  m_operator = op;
}

Base::NameType MinuteValueModuloIsEqualToZero::getExpression(
    const Base::NameType& viewName, const std::string& database /* = "oracle"*/) const
{
  try
  {
    Base::NameType retVal;
    if (database == "oracle")
      retVal.append("MOD(60*TO_CHAR(")
          .append(viewName)
          .append(".")
          .append(Base::getProperty())
          .append(",'HH24') + ")
          .append("TO_CHAR(")
          .append(viewName)
          .append(".")
          .append(Base::getProperty())
          .append(",'MI'), ")
          .append(toWhatString(Base::getToWhat()))
          .append(") ")
          .append(Base::getOperator())
          .append(" 0");
    else  // PostgreSQL
      retVal.append("MOD(60*EXTRACT(HOUR FROM ")
          .append(viewName)
          .append(".")
          .append(Base::getProperty())
          .append(") + ")
          .append(" EXTRACT(MINUTE FROM ")
          .append(viewName)
          .append(".")
          .append(Base::getProperty())
          .append("), ")
          .append(toWhatString(Base::getToWhat()))
          .append(") ")
          .append(Base::getOperator())
          .append(" 0");

    // (MOD(60*TO_CHAR(OBSERVATION_DATA_R1.DATA_TIME,'HH24') +
    // TO_CHAR(OBSERVATION_DATA_R1.DATA_TIME,'MI'), 10) = 0)

    return retVal;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

Base::NameType MinuteValueModuloIsEqualToZero::getValueTypeString() const
{
  try
  {
    if ((getToWhat()).type() == typeid(int16_t) or (getToWhat()).type() == typeid(int32_t) or
        (getToWhat()).type() == typeid(int64_t) or (getToWhat()).type() == typeid(uint16_t) or
        (getToWhat()).type() == typeid(uint32_t) or (getToWhat()).type() == typeid(uint64_t))
      return "Fmi::DateTime";

    return "unknown";
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Operation failed!");
  }
}

}  // namespace Property
}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
