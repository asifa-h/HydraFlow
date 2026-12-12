select
    source,
    origin,
    cast(event_time as date) as valid_day,
    count(*) as revision_count,
    count(distinct logical_id) as logical_measurements,
    count_if(contains(flags, 'provisional')) as provisional_count,
    count_if(contains(flags, 'stale_at_ingestion')) as stale_count
from {{ ref('stg_revision_quality') }}
group by 1, 2, 3
