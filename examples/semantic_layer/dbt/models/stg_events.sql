{{ config(materialized='view') }}
select event_ts, customer_id, channel, page, value
from {{ source('web', 'events') }}
