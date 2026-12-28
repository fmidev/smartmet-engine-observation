#include "FlashParam.h"

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
FlashParam parse_flash_param(const std::string& name)
{
  if (name == "flash_id")
    return FlashParam::FlashId;
  if (name == "longitude")
    return FlashParam::Longitude;
  if (name == "latitude")
    return FlashParam::Latitude;
  if (name == "multiplicity")
    return FlashParam::Multiplicity;
  if (name == "peak_current")
    return FlashParam::PeakCurrent;
  if (name == "cloud_indicator")
    return FlashParam::CloudIndicator;
  if (name == "angle_indicator")
    return FlashParam::AngleIndicator;
  if (name == "signal_indicator")
    return FlashParam::SignalIndicator;
  if (name == "timing_indicator")
    return FlashParam::TimingIndicator;
  if (name == "stroke_status")
    return FlashParam::StrokeStatus;
  if (name == "data_source")
    return FlashParam::DataSource;
  if (name == "sensors")
    return FlashParam::Sensors;
  if (name == "freedom_degree")
    return FlashParam::FreedomDegree;
  if (name == "ellipse_angle")
    return FlashParam::EllipseAngle;
  if (name == "ellipse_major")
    return FlashParam::EllipseMajor;
  if (name == "ellipse_minor")
    return FlashParam::EllipseMinor;
  if (name == "chi_square")
    return FlashParam::ChiSquare;
  if (name == "rise_time")
    return FlashParam::RiseTime;
  if (name == "ptz_time")
    return FlashParam::PtzTime;
  if (name == "stroke_time")
    return FlashParam::StrokeTime;
  if (name == "stroke_time_fraction")
    return FlashParam::StrokeTimeFraction;
  if (name == "created")
    return FlashParam::Created;
  if (name == "modified_last")
    return FlashParam::ModifiedLast;
  return FlashParam::None;
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
