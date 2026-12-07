{{
  config(
    severity='error',
    tags=['gold', 'customers', 'clv', 'data_quality']
  )
}}

/*
  assert_customer_order_counts_consistent
  ───────────────────────────────────────
  Cross-model reconciliation between dim_customers and mart_customer_lifetime.
  dim_customers.lifetime_order_count counts all non-CANCELLED orders, whereas
  mart_customer_lifetime.lifetime_orders counts only DELIVERED (fulfilled) orders.
  Therefore, for every customer present in both tables, fulfilled lifetime_orders
  must never exceed non-cancelled lifetime_order_count.

  Returns failing rows (0 rows = pass).
*/

select
    m.customer_id,
    m.lifetime_orders       as fulfilled_lifetime_orders,
    d.lifetime_order_count  as non_cancelled_order_count
from {{ ref('mart_customer_lifetime') }} m
inner join {{ ref('dim_customers') }} d
    on m.customer_id = d.customer_id
where m.lifetime_orders > d.lifetime_order_count
   or d.lifetime_order_count < 0
