{{ config(materialized='table') }}
select c.country, count(*) as orders, sum(o.amount) as revenue
from {{ ref('stg_orders') }} o join {{ source('shop', 'customers') }} c on c.customer_id = o.customer_id
group by c.country
