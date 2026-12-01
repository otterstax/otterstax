{{ config(materialized='view') }}
select order_id, customer_id, amount, status from {{ source('sales', 'orders') }}
