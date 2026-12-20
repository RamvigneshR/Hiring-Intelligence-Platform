{% snapshot companies_snapshot %}

{{
    config(
      target_schema='dbt_dev',
      unique_key='company_id',
      strategy='check',
      check_cols=['company_name']
    )
}}

select
    company_id,
    company_name
from {{ ref('dim_companies') }}

{% endsnapshot %}