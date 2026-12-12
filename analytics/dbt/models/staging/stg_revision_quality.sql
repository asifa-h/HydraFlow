{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='merge') }}

select
    event_id,
    logical_id,
    source,
    origin,
    event_time,
    received,
    cast(json_extract(payload, '$.quality.flags') as array(varchar)) as flags
from {{ source('silver', 'measurements') }} s
{% if is_incremental() %}
where not exists (select 1 from {{ this }} t where t.event_id = s.event_id)
{% endif %}
