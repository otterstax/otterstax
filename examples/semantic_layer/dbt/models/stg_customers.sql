{{ config(materialized='view') }}
select customer_id, name, country, tier
from {{ source('shop', 'customers') }}
