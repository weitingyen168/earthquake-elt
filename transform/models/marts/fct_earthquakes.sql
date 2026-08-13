-- One row per earthquake event, enriched with a human-readable magnitude band.

select
    event_id,
    event_time,
    cast(event_time as date)                    as event_date,
    magnitude,
    case
        when magnitude < 2 then 'micro'
        when magnitude < 4 then 'minor'
        when magnitude < 6 then 'moderate'
        else 'strong'
    end                                          as magnitude_band,
    place,
    tsunami_flag,
    event_type,
    longitude,
    latitude,
    depth_km,
    significance
from {{ ref('stg_earthquakes') }}
