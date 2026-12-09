{% snapshot snap_customers %}

{{
  config(
    target_schema='snapshots',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at',
    invalidate_hard_deletes=True,
    tags=['snapshots', 'scd2', 'customers']
  )
}}

/*
  snap_customers — SCD Type 2 snapshot for customer master
  ─────────────────────────────────────────────────────────
  Tracks historical changes to customer attributes (name, email, country,
  segment, and premium tier) over time using dbt's timestamp strategy.

  Source:        {{ ref('stg_customers') }} (deduplicated Silver view)
  Unique key:    customer_id
  Strategy:      timestamp (updated_at)
  Hard deletes:  invalidated (dbt_valid_to populated if customer disappears)

  dbt-managed SCD Type 2 columns:
    - dbt_scd_id      Unique surrogate key for each historical row version
    - dbt_updated_at  Timestamp when dbt captured the snapshot record
    - dbt_valid_from  Inclusive start timestamp for this attribute version
    - dbt_valid_to    Exclusive end timestamp (NULL for the current active row)

  PII Governance:
    email, first_name, and last_name are retained here for auditability and
    point-in-time reconstruction. Access to the snapshots schema is restricted
    via Unity Catalog RBAC; downstream Gold marts (dim_customers) mask email
    with SHA-256 hashing.
*/

select
    customer_id,
    first_name,
    last_name,
    full_name,
    email,
    country_code,
    customer_segment,
    is_premium_customer,
    created_at,
    updated_at,
    _ingestion_timestamp
from {{ ref('stg_customers') }}

{% endsnapshot %}
