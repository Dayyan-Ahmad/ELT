with dates as (
    SELECT DISTINCT order_date as full_date
    FROM {{ ref('stg_orders') }}
)
SELECT
    row_number() over (order by full_date) as date_key,
    full_date,
    extract(day from full_date)::integer as day,
    extract(month from full_date)::integer as month,
    extract(year from full_date)::integer as year
FROM dates

