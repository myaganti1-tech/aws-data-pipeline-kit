-- Gold layer: business-ready aggregations
-- Consumed directly by BI tools and downstream applications.
-- One row per user per day with key metrics.

with silver as (

    select * from {{ ref('silver_events') }}

),

daily_user_summary as (

    select
        user_id,
        date_trunc('day', event_at)                         as event_date,
        count(*)                                            as total_events,
        count(case when event_type = 'INSERT' then 1 end)   as insert_count,
        count(case when event_type = 'UPDATE' then 1 end)   as update_count,
        count(case when event_type = 'DELETE' then 1 end)   as delete_count,
        sum(case when status = 'SUCCESS' then amount end)   as total_amount_success,
        sum(amount)                                         as total_amount_all,
        count(distinct currency)                            as currencies_used,
        min(event_at)                                       as first_event_at,
        max(event_at)                                       as last_event_at,
        current_timestamp()                                 as _updated_at

    from silver
    where event_type in ('INSERT', 'UPDATE', 'DELETE')
    group by 1, 2

)

select * from daily_user_summary
