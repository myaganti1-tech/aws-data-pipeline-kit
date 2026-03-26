-- Bronze layer: raw ingestion model
-- Reads directly from the raw S3 landing zone (external table or stage)
-- No business logic here. Only schema enforcement and arrival metadata.

with raw_source as (

    select
        *,
        current_timestamp()         as _ingested_at,
        '{{ invocation_id }}'       as _dbt_run_id,
        '{{ this.name }}'           as _source_table

    from {{ source('raw_landing', 'source_events') }}

),

validated as (

    select
        *
    from raw_source

    -- Hard reject rows missing the primary key
    where source_id is not null

)

select * from validated
