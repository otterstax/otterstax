{{ config(materialized='view') }}
select
    o.order_id,
    o.customer_id,
    o.amount,
    o.status,
    o.created_at,
    c.country,
    c.tier,
    r.region
from {{ ref('stg_orders') }} o
left join {{ ref('stg_customers') }} c on o.customer_id = c.customer_id
left join {{ ref('country_regions') }} r on c.country = r.country
