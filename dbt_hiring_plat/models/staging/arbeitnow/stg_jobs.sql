{{ config(materialized='view') }}

with source as (
    select * from {{ source('raw_stage', 'stage_jobs') }}
),

changes as (
    select 
        job_id::varchar as job_id,
        company_name::varchar as company_name,
        job_title::varchar as job_title,
        seniority_level::varchar as seniority_level,
        experience_level::varchar as experience_level,
        location::varchar as location,
        city::varchar as city,
        state::varchar as state,
        country::varchar as country,
        is_remote::boolean as is_remote,
        posted_time::date as posted_date,
        posted_date_key::integer as posted_date_key,
        job_description::varchar as job_description,
        source_url::varchar as source_url,
        run_date::date as run_date,
        dss_load_time::timestamptz as dss_load_time
    from source
    where job_id is not null
)

select * from changes