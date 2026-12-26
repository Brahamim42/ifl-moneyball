-- Singular data quality test:
-- Guarantee ingested match dates never exceed the current calendar date.

select distinct
    f.match_id,
    d.full_date
from {{ ref('fact_match_appearances') }} f
join {{ ref('dim_dates') }} d
    on f.date_key = d.date_key
where d.full_date > current_date
