{{
  config(
    severity='error',
    tags=['gold', 'products', 'data_quality']
  )
}}

/*
  assert_product_margin_consistency
  ─────────────────────────────────
  Verifies pricing, gross margin, and price-tier derivations in Gold dim_products:
    1. Non-negative unit_price_eur and unit_cost_eur
    2. gross_margin_eur equals round(unit_price_eur - unit_cost_eur, 2)
    3. gross_margin_pct is populated when unit_price_eur > 0 and null when unit_price_eur = 0
    4. price_tier classification aligns with unit_price_eur thresholds

  Returns failing rows (0 rows = pass).
*/

select
    product_id,
    sku,
    unit_price_eur,
    unit_cost_eur,
    gross_margin_eur,
    gross_margin_pct,
    price_tier
from {{ ref('dim_products') }}
where unit_price_eur is null
   or unit_price_eur < 0
   or unit_cost_eur is null
   or unit_cost_eur < 0
   or abs(gross_margin_eur - round(unit_price_eur - unit_cost_eur, 2)) > 0.01
   or (unit_price_eur > 0 and gross_margin_pct is null)
   or (unit_price_eur = 0 and gross_margin_pct is not null)
   or (unit_price_eur < 25 and price_tier != 'budget')
   or (unit_price_eur >= 25 and unit_price_eur < 150 and price_tier != 'mid_range')
   or (unit_price_eur >= 150 and unit_price_eur < 1000 and price_tier != 'premium')
   or (unit_price_eur >= 1000 and price_tier != 'luxury')
