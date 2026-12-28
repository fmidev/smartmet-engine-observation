#pragma once

#include <timeseries/TimeSeries.h>
#include <timeseries/TimeSeriesInclude.h>
#include <string>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
// For speeding up data retrieval we want to use enum switch instead of string comparisons
enum class FlashParam
{
  None,
  FlashId,
  Longitude,
  Latitude,
  Multiplicity,
  PeakCurrent,
  CloudIndicator,
  AngleIndicator,
  SignalIndicator,
  TimingIndicator,
  StrokeStatus,
  DataSource,
  Sensors,
  FreedomDegree,
  EllipseAngle,
  EllipseMajor,
  EllipseMinor,
  ChiSquare,
  RiseTime,
  PtzTime,
  StrokeTime,
  StrokeTimeFraction,
  Created,
  ModifiedLast
};

// From a lower case column name
FlashParam parse_flash_param(const std::string& name);

// The value of a FlashDataItem or a PackedFlash. The time stamps are not supported here, since the
// two have them in different types.
template <typename Flash>
TS::Value get_flash_value(const Flash& flash, FlashParam param)
{
  switch (param)
  {
    case FlashParam::FlashId:
      return static_cast<int>(flash.flash_id);
    case FlashParam::Longitude:
      return flash.longitude;
    case FlashParam::Latitude:
      return flash.latitude;
    case FlashParam::Multiplicity:
      return static_cast<int>(flash.multiplicity);
    case FlashParam::PeakCurrent:
      return static_cast<int>(flash.peak_current);
    case FlashParam::CloudIndicator:
      return static_cast<int>(flash.cloud_indicator);
    case FlashParam::AngleIndicator:
      return static_cast<int>(flash.angle_indicator);
    case FlashParam::SignalIndicator:
      return static_cast<int>(flash.signal_indicator);
    case FlashParam::TimingIndicator:
      return static_cast<int>(flash.timing_indicator);
    case FlashParam::StrokeStatus:
      return static_cast<int>(flash.stroke_status);
    case FlashParam::DataSource:
      return static_cast<int>(flash.data_source);
    case FlashParam::Sensors:
      return static_cast<int>(flash.sensors);
    case FlashParam::FreedomDegree:
      return static_cast<int>(flash.freedom_degree);
    case FlashParam::EllipseAngle:
      return flash.ellipse_angle;
    case FlashParam::EllipseMajor:
      return flash.ellipse_major;
    case FlashParam::EllipseMinor:
      return flash.ellipse_minor;
    case FlashParam::ChiSquare:
      return flash.chi_square;
    case FlashParam::RiseTime:
      return flash.rise_time;
    case FlashParam::PtzTime:
      return flash.ptz_time;
    default:
      return {};  // missing value
  }
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
