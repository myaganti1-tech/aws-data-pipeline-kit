-- Silver layer: standardized and cleaned data
-- Applies type casting, null handling, deduplication, and column renaming.
-- No aggregations here. One clean row per source record.

with bronze as (

    select * from {{ ref('bronze_source_events') }}

),

cleaned as (

    select
        source_id                                           as event_id,
        upper(trim(event_type))                            as event_type,
        lower(trim(coalesce(user_id, 'unknown')))          as user_id,
        cast(event_timestamp as timestamp_ntz)             as event_at,
        cast(coalesce(amount, 0) as decimal(18, 2))        as amount,
        upper(trim(coalesce(currency, 'USD')))             as currency,
        trim(coalesce(status, 'PENDING'))                  as status,
        cast(payload as variant)                           as payload,
        _ingested_at,
        _dbt_run_id,
        _source_table

    from bronze

),

deduped as (

    select *
    from cleaned
    qualify row_number() over (
        partition by event_id
        order by event_at desc
    ) = 1

)

select * from deduped
