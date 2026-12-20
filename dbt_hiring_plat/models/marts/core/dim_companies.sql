{{ config(materialized='table') }}

with stg_jobs as (
    select * from {{ ref('stg_jobs') }}
),

distinct_companies as (
    select distinct
        md5(lower(trim(company_name))) as company_id,
        trim(company_name) as company_name
    from stg_jobs
    where company_name is not null
)

select * from distinct_companies