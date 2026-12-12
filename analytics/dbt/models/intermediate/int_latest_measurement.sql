{{ config(materialized='view') }}

with ranked as (
    select *,
        row_number() over (
            partition by logical_id
            order by case when source = 'usgs-continuous'
                          then from_iso8601_timestamp(revision) else received end desc,
                     received desc, event_id desc
        ) as revision_rank
    from {{ source('silver', 'measurements') }}
)
select event_id, logical_id, source, origin, site, kind, event_time, received, value, unit,
       latitude, longitude, json_extract_scalar(payload, '$.location.state') as state_name,
       json_extract_scalar(payload, '$.location.district') as district,
       coalesce(json_extract_scalar(payload, '$.metadata.resource_id'),
                json_extract_scalar(payload, '$.metadata.source_record_id')) as series_id,
       json_extract_scalar(payload, '$.measurement.reference_datum') as observed_datum
from ranked
where revision_rank = 1
