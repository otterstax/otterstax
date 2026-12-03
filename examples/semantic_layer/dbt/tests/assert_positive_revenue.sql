select * from {{ ref('fct_customer_revenue') }} where revenue < 0
