{{ config(materialized='view') }}

with source as (
    select * from {{ source('raw_stage', 'stage_jobs') }}
),

changes as (
    select 
        job_id::varchar as job_id,
        {{ clean_string('company_name') }} as company_name,
        {{ clean_string('job_title') }} as job_title,
        {{ clean_string('seniority_level') }} as seniority_level,
        {{ clean_string('experience_level') }} as experience_level,
        {{ clean_string('location') }} as location,
        {{ clean_string('city') }} as city,
        {{ clean_string('state') }} as state,
        {{ clean_string('country') }} as country,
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