#include "FlashDataItem.h"
#include <macgyver/Exception.h>
#include <macgyver/Hash.h>
#include <string>

namespace SmartMet
{
namespace Engine
{
namespace Observation
{
std::size_t FlashDataItem::hash_value() const
{
  try
  {
    std::size_t hash = Fmi::hash_value(stroke_time);
    Fmi::hash_combine(hash, Fmi::hash_value(stroke_time_fraction));
    Fmi::hash_combine(hash, Fmi::hash_value(longitude));
    Fmi::hash_combine(hash, Fmi::hash_value(latitude));
    Fmi::hash_combine(hash, Fmi::hash_value(flash_id));
    Fmi::hash_combine(hash, Fmi::hash_value(multiplicity));
    Fmi::hash_combine(hash, Fmi::hash_value(peak_current));
    Fmi::hash_combine(hash, Fmi::hash_value(sensors));
    Fmi::hash_combine(hash, Fmi::hash_value(freedom_degree));
    Fmi::hash_combine(hash, Fmi::hash_value(ellipse_angle));
    Fmi::hash_combine(hash, Fmi::hash_value(ellipse_major));
    Fmi::hash_combine(hash, Fmi::hash_value(ellipse_minor));
    Fmi::hash_combine(hash, Fmi::hash_value(chi_square));
    Fmi::hash_combine(hash, Fmi::hash_value(rise_time));
    Fmi::hash_combine(hash, Fmi::hash_value(ptz_time));
    Fmi::hash_combine(hash, Fmi::hash_value(cloud_indicator));
    Fmi::hash_combine(hash, Fmi::hash_value(angle_indicator));
    Fmi::hash_combine(hash, Fmi::hash_value(signal_indicator));
    Fmi::hash_combine(hash, Fmi::hash_value(timing_indicator));
    Fmi::hash_combine(hash, Fmi::hash_value(stroke_status));
    Fmi::hash_combine(hash, Fmi::hash_value(data_source));
    Fmi::hash_combine(hash, Fmi::hash_value(created));
    Fmi::hash_combine(hash, Fmi::hash_value(modified_last));
    Fmi::hash_combine(hash, Fmi::hash_value(modified_by));
    return hash;
  }
  catch (...)
  {
    throw Fmi::Exception::Trace(BCP, "Failed to get hash_value for FlashDataItem!");
  }
}

bool FlashDataItem::operator==(const FlashDataItem& other) const
{
  // The primary key of the stroke in the databases. All strokes of a flash have the same flash_id.
  return stroke_time == other.stroke_time && stroke_time_fraction == other.stroke_time_fraction &&
         flash_id == other.flash_id;
}

bool FlashDataItem::operator<(const FlashDataItem& other) const
{
  if (stroke_time != other.stroke_time)
    return stroke_time < other.stroke_time;
  if (stroke_time_fraction != other.stroke_time_fraction)
    return stroke_time_fraction < other.stroke_time_fraction;
  if (flash_id != other.flash_id)
    return flash_id < other.flash_id;
  return modified_last > other.modified_last;  // YES, WE WANT LATER OBS TO BE FIRST!
}

}  // namespace Observation
}  // namespace Engine
}  // namespace SmartMet
