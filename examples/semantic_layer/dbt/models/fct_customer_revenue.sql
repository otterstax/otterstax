{{ config(materialized='table') }}
select
    customer_id,
    country,
    region,
    date_trunc('month', created_at)::date as month,
    sum(amount) as revenue,
    count(*) as orders
from {{ ref('int_orders_enriched') }}
group by customer_id, country, region, date_trunc('month', created_at)::date
