{{
  config(
    severity='error',
    tags=['snapshots', 'scd2', 'customers', 'data_quality']
  )
}}

/*
  assert_snap_customers_scd2_integrity
  ──────────────────────────────────────
  Validates SCD Type 2 structural invariants on snapshots.snap_customers:
    1. At most one active version (dbt_valid_to is null) exists per customer_id.
    2. Closed versions always have dbt_valid_to >= dbt_valid_from.

  Returns failing rows (0 rows = pass).
*/

with duplicate_active_customers as (
    select
        customer_id,
        'multiple_active_versions' as violation_type,
        count(*)                   as violation_detail
    from {{ ref('snap_customers') }}
    where dbt_valid_to is null
    group by customer_id
    having count(*) > 1
),

invalid_validity_windows as (
    select
        customer_id,
        'invalid_valid_to_before_valid_from' as violation_type,
        1                                    as violation_detail
    from {{ ref('snap_customers') }}
    where dbt_valid_to is not null
      and dbt_valid_to < dbt_valid_from
)

select * from duplicate_active_customers
union all
select * from invalid_validity_windows
