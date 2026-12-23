SELECT
    row_number() over (order by customer_id) as customer_key,
    customer_id,
    person_id,
    store_id,
    territory_id
FROM {{ ref('stg_customers') }}