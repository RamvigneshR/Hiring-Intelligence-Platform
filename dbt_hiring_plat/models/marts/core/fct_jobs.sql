{{
    config(
        materialized='incremental',
        unique_key='job_id'
    )
}}

with stg_jobs as (
    select * from {{ ref('stg_jobs') }}
)

select
    -- Primary Natural Key
    job_id,

    -- Foreign Key referencing dim_companies
    md5(lower(trim(company_name))) as company_id,

    -- Job Attributes & Categorization
    job_title,
    seniority_level,
    experience_level,
    is_remote,
    location,
    city,
    state,
    country,
    source_url,

    -- Temporal Keys & Dates
    posted_date_key,
    posted_date,
    run_date,

    -- Audit Metadata
    dss_load_time

from stg_jobs

{% if is_incremental() %}

  -- Incremental filter: processes only rows newer than the latest run_date in PostgreSQL
  where run_date > (select coalesce(max(run_date), '1970-01-01'::date) from {{ this }})

{% endif %}