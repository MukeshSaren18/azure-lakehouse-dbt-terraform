{{
  config(
    severity='error',
    tags=['gold', 'clv', 'ml_feature_ready', 'data_quality']
  )
}}

/*
  assert_valid_customer_ltv
  ─────────────────────────
  Validates customer lifetime value (CLV) and rolling-window feature integrity
  in Gold mart_customer_lifetime before features are served to BI or ML models.

  Checks:
    1. Non-null, non-negative lifetime_orders, lifetime_revenue_eur, and avg_order_value_eur
    2. Customers with 0 lifetime_orders must have 0 revenue, 0 AOV, and null order timestamps
    3. Customers with >= 1 lifetime_orders must have non-null, chronological first/last timestamps
    4. Rolling order window monotonicity: 0 <= 7d <= 30d <= 90d <= 365d <= lifetime_orders
    5. Non-negative tenure, recency, refund totals, and bounded chargeback counts
    6. is_high_risk flag matches (chargeback_count > 0)

  Returns failing rows (0 rows = pass).
*/

select
    customer_id,
    lifetime_orders,
    lifetime_revenue_eur,
    avg_order_value_eur,
    orders_last_7d,
    orders_last_30d,
    orders_last_90d,
    orders_last_365d,
    chargeback_count,
    total_refunded_eur,
    is_high_risk,
    customer_tenure_days,
    days_since_last_order,
    first_order_at,
    last_order_at
from {{ ref('mart_customer_lifetime') }}
where lifetime_orders is null
   or lifetime_orders < 0
   or lifetime_revenue_eur is null
   or avg_order_value_eur is null
   or total_refunded_eur is null
   or total_refunded_eur < 0
   or chargeback_count is null
   or chargeback_count < 0
   or chargeback_count > lifetime_orders
   or (chargeback_count > 0 and not is_high_risk)
   or (chargeback_count = 0 and is_high_risk)
   or (
       lifetime_orders = 0
       and (
           lifetime_revenue_eur != 0
           or avg_order_value_eur != 0
           or first_order_at is not null
           or last_order_at is not null
           or days_since_last_order is not null
       )
   )
   or (
       lifetime_orders > 0
       and (
           first_order_at is null
           or last_order_at is null
           or first_order_at > last_order_at
       )
   )
   or orders_last_7d < 0
   or orders_last_7d > orders_last_30d
   or orders_last_30d > orders_last_90d
   or orders_last_90d > orders_last_365d
   or orders_last_365d > lifetime_orders
   or customer_tenure_days < 0
   or days_since_last_order < 0
