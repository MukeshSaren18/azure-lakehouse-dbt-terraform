{{
  config(
    severity='error',
    tags=['gold', 'orders', 'data_quality']
  )
}}

/*
  assert_positive_order_amounts
  ─────────────────────────────
  Verifies that every order in Gold fct_orders has a strictly positive,
  non-null gross order amount (order_amount_eur > 0).

  Zero or negative gross order amounts indicate upstream ingestion corruption,
  missing currency conversion, or malformed test records leaking past Silver.
  Returns failing rows (0 rows = pass).
*/

select
    order_id,
    customer_id,
    order_date,
    order_status,
    order_amount_eur
from {{ ref('fct_orders') }}
where order_amount_eur is null
   or order_amount_eur <= 0
