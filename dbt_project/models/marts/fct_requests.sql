{{
    config(
        materialized = 'incremental',   
        unique_key = 'request_id',             
        incremental_strategy = 'delete+insert'  
    )
}}
 {# the grain is one row per request#}
 {# replace changed rows, add new ones #}


-- FACT: one row per request, with business-friendly measures.
select
    request_id,
     request_id,
    1                                           as request_count,
       created_at,
    cast(created_at as date)                    as created_date,
    closed_at,
    agency_code,
    complaint_type,
    descriptor,
    status,
    borough,
    zip_code,
    latitude,
    longitude,
    closed_at is not null                       as is_closed,
    case
        when closed_at >= created_at
        then date_diff('minute', created_at, closed_at) / 60.0
    end                                         as resolution_hours,
    source_updated_at,
    loaded_at
from {{ ref('stg_nyc_311__requests') }}

{% if is_incremental() %}
-- Only on incremental runs: rows loaded after the newest row already in this table.
where loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}