-- Daily seismicity summary: activity and severity per calendar day (UTC).

select
    event_date,
    count(*)                                             as event_count,
    round(avg(magnitude), 2)                             as avg_magnitude,
    max(magnitude)                                       as max_magnitude,
    count(*) filter (where magnitude_band = 'strong')    as strong_count,
    count(*) filter (where tsunami_flag)                 as tsunami_count
from {{ ref('fct_earthquakes') }}
group by event_date
order by event_date
