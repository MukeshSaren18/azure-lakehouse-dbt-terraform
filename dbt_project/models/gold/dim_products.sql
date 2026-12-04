{# Delta Lake optimisation: Z-Order on product_id for point lookups #}
{{
  config(
    materialized='table',
    tags=['gold', 'dimension', 'products'],
    post_hook=[
      "OPTIMIZE {{ this }} ZORDER BY (product_id)",
      "ANALYZE TABLE {{ this }} COMPUTE STATISTICS FOR ALL COLUMNS"
    ]
  )
}}

/*
  dim_products — Gold product dimension
  ───────────────────────────────────────
  SCD Type 1 (latest values overwrite).
  Deduplicates raw Bronze product master records, normalises unit prices and
  costs into EUR using the currency_rates seed, and derives margin and
  price-tier attributes for analytics.
*/

with source as (
    select * from {{ source('bronze', 'raw_products') }}
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by product_id
            order by updated_at desc, _ingestion_timestamp desc
        ) as _row_num
    from source
),

currency_rates as (
    select
        currency_code,
        rate_to_eur
    from {{ ref('currency_rates') }}
    where is_active = true
),

normalised as (
    select
        cast(p.product_id as string)                                        as product_id,
        upper(trim(cast(p.sku as string)))                                  as sku,
        trim(cast(p.product_name as string))                                as product_name,
        initcap(trim(cast(p.category as string)))                           as category,
        initcap(trim(cast(p.sub_category as string)))                       as sub_category,
        trim(cast(p.brand as string))                                       as brand,
        coalesce(upper(trim(cast(p.currency_code as string))), 'EUR')       as source_currency_code,

        round(
            cast(p.unit_price as decimal(18, 2))
            * coalesce(cr.rate_to_eur, cast(1.0 as decimal(18, 6))),
            2
        )                                                                   as unit_price_eur,

        round(
            cast(p.unit_cost as decimal(18, 2))
            * coalesce(cr.rate_to_eur, cast(1.0 as decimal(18, 6))),
            2
        )                                                                   as unit_cost_eur,

        coalesce(cast(p.is_active as boolean), true)                        as is_active,
        cast(p.created_at as timestamp)                                     as created_at,
        cast(p.updated_at as timestamp)                                     as updated_at,
        cast(p._ingestion_timestamp as timestamp)                           as _ingestion_timestamp

    from deduplicated p
    left join currency_rates cr
        on coalesce(upper(trim(cast(p.currency_code as string))), 'EUR') = cr.currency_code
    where p._row_num = 1
      and p.product_id is not null
      and cast(p.product_id as string) != ''
),

final as (
    select
        -- Surrogate key (dbt_utils generates a deterministic hash)
        {{ dbt_utils.generate_surrogate_key(['product_id']) }}              as product_sk,

        -- Natural & business keys
        product_id,
        sku,

        -- Product attributes
        product_name,
        category,
        sub_category,
        brand,
        source_currency_code,

        -- Pricing & margin metrics (normalised to EUR)
        unit_price_eur,
        unit_cost_eur,
        round(unit_price_eur - unit_cost_eur, 2)                            as gross_margin_eur,
        round(
            {{ safe_divide('unit_price_eur - unit_cost_eur', 'unit_price_eur') }} * 100,
            2
        )                                                                   as gross_margin_pct,

        -- Derived price tier
        case
            when unit_price_eur < 25    then 'budget'
            when unit_price_eur < 150   then 'mid_range'
            when unit_price_eur < 1000  then 'premium'
            else 'luxury'
        end                                                                 as price_tier,

        -- Lifecycle & audit
        is_active,
        created_at,
        updated_at,
        _ingestion_timestamp,
        current_timestamp()                                                 as _dbt_loaded_at

    from normalised
)

select * from final
