{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key=['event_date', 'channel', 'page']) }}
select
    event_ts::date as event_date,
    channel,
    page,
    count(*) as events,
    sum(value) as value
from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_ts::date >= (select max(event_date) from {{ this }})
{% endif %}
group by event_ts::date, channel, page
