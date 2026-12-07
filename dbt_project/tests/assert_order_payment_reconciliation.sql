{{
  config(
    severity='error',
    tags=['gold', 'orders', 'data_quality']
  )
}}

/*
  assert_order_payment_reconciliation
  ───────────────────────────────────
  Verifies financial and state-flag consistency in Gold fct_orders:
    1. Non-negative transaction counts, paid amounts, and refunded amounts
    2. Orders with zero transactions cannot report paid amounts, refunds, or chargebacks
    3. net_revenue_eur matches (order_amount_eur - refunded_amount_eur) within rounding tolerance
    4. is_fulfilled strictly mirrors (order_status = 'DELIVERED')

  Returns failing rows (0 rows = pass).
*/

select
    order_id,
    order_status,
    is_fulfilled,
    order_amount_eur,
    transaction_count,
    paid_amount_eur,
    refunded_amount_eur,
    net_revenue_eur,
    has_chargeback
from {{ ref('fct_orders') }}
where transaction_count is null
   or transaction_count < 0
   or paid_amount_eur is null
   or paid_amount_eur < 0
   or refunded_amount_eur is null
   or refunded_amount_eur < 0
   or (
       transaction_count = 0
       and (
           paid_amount_eur > 0
           or refunded_amount_eur > 0
           or has_chargeback
       )
   )
   or abs(net_revenue_eur - (order_amount_eur - refunded_amount_eur)) > 0.01
   or (order_status = 'DELIVERED' and not is_fulfilled)
   or (order_status != 'DELIVERED' and is_fulfilled)
