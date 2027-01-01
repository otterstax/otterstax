{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='order_id') }}
select order_id, customer_id, amount, status from {{ source('sales', 'orders') }}
{% if is_incremental() %} where order_id > (select max(order_id) from {{ this }}) or status = 'paid' {% endif %}
