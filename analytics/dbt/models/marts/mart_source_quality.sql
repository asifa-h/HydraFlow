select
    source,
    origin,
    sum(revision_count) as revision_count,
    sum(logical_measurements) as logical_measurements,
    sum(provisional_count) as provisional_count,
    sum(stale_count) as stale_count,
    cast(sum(stale_count) as double) / nullif(sum(revision_count), 0) as stale_fraction
from {{ ref('int_source_day') }}
group by 1, 2
