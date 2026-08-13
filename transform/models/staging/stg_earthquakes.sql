-- Clean + deduplicate raw earthquake events.
-- The raw table is append-only, so an event id can appear multiple times as the
-- USGS feed updates it. We keep the most recently updated version of each event.

with source as (

    select * from {{ source('seismic_raw', 'raw_earthquakes') }}

),

deduped as (

    select
        *,
        row_number() over (
            partition by id
            order by updated_ms desc, ingested_at desc
        ) as _row_num
    from source
    where id is not null

)

select
    id                                          as event_id,
    magnitude,
    place,
    to_timestamp(event_time_ms / 1000.0)        as event_time,
    to_timestamp(updated_ms / 1000.0)           as updated_time,
    coalesce(tsunami, 0) = 1                     as tsunami_flag,
    event_type,
    longitude,
    latitude,
    depth_km,
    felt,
    significance,
    ingested_at
from deduped
where _row_num = 1
  and magnitude is not null
