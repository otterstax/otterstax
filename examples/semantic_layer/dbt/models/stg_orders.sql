{{ config(materialized='view') }}
select
    order_id,
    customer_id,
    product_id,
    cast(amount as numeric(12,2)) as amount,
    status,
    cast(created_at as timestamp) as created_at
from {{ source('sales', 'sl_orders') }}
