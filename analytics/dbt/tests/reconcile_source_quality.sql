with silver as (
    select source, origin, count(*) as revisions, count(distinct logical_id) as logical_measurements
    from {{ source('silver', 'measurements') }}
    group by 1, 2
)
select s.source as silver_source, m.source as mart_source, s.origin, m.origin as mart_origin
from silver s full join {{ ref('mart_source_quality') }} m
    on s.source = m.source and s.origin = m.origin
where s.revisions is distinct from m.revision_count
   or s.logical_measurements is distinct from m.logical_measurements
