{{ config(materialized='table') }}

with

days as (

    select cast(series.day_value as date) as calendar_date
    from generate_series(date '2008-01-01', date '2010-12-31', interval '1 day') as series (day_value)

)

select
    calendar_date,
    cast(extract(year from calendar_date) as integer) as calendar_year,
    cast(extract(quarter from calendar_date) as integer) as calendar_quarter,
    cast(extract(month from calendar_date) as integer) as month_number,
    cast(trim(to_char(calendar_date, 'Month')) as text) as month_name,
    cast(to_char(calendar_date, 'YYYY-MM') as text) as year_month,
    cast(date_trunc('month', calendar_date) as date) as month_start_date,
    cast(extract(isodow from calendar_date) as integer) as iso_day_of_week,
    cast(trim(to_char(calendar_date, 'Day')) as text) as day_name,
    extract(isodow from calendar_date) in (6, 7) as is_weekend
from days
