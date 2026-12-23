-- STAGING: one clean, typed row per 311 request.
-- Raw is append-only, so the same request can appear in several batches
-- (e.g. Open on Monday, Closed on Friday). Keep the newest version, judged by
-- the SOURCE's update time -- not by when we happened to load it.

with successful_batches as (
    select batch_id
    from {{ source('raw', 'load_log') }}
    where status = 'SUCCESS'           -- ignore rows from failed/partial loads
),

raw as (
    select r.*
    from {{ source('raw', 'nyc_311_requests') }} r
    join successful_batches b on r._batch_id = b.batch_id
),

latest as (
    select
        *,
        row_number() over (
            partition by unique_key
            order by
                try_cast(replace(source_updated_at, 'Z', '') as timestamp) desc nulls last,  -- NYC's own "last changed" time
                _loaded_at desc                                                          -- tie-breaker / older rows
        ) as rn
    from raw
)

select
    cast(unique_key as bigint)                          as request_id,
    try_cast(created_date as timestamp)                 as created_at,
    try_cast(closed_date  as timestamp)                 as closed_at,
    upper(trim(agency))                                 as agency_code,
    trim(agency_name)                                   as agency_name,
    upper(trim(complaint_type))                         as complaint_type,  -- NYC mixes case (e.g. HEAT/HOT WATER vs Heat/Hot Water)
    trim(descriptor)                                    as descriptor,
    trim(status)                                        as status,
    resolution_description,
    coalesce(nullif(upper(trim(borough)), ''), 'UNSPECIFIED') as borough,
    nullif(trim(incident_zip), '')                      as zip_code,
    try_cast(latitude  as double)                       as latitude,
    try_cast(longitude as double)                       as longitude,
    try_cast(replace(source_updated_at, 'Z', '') as timestamp) as source_updated_at,
    _batch_id                                           as batch_id,
    _loaded_at                                          as loaded_at
from latest
where rn = 1
