-- Singular test: returns rows that fail the condition.
-- Passing result = 0 rows returned.

select
    job_id,
    posted_date
from {{ ref('fct_jobs') }}
where posted_date > current_date