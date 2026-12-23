with cleaned as (
  SELECT
    customerid as customer_id,
    personid as person_id,
    storeid as store_id,
    territoryid as territory_id
  FROM {{ source('raw', 'customers') }}
  WHERE customerid is not null
),
deduped as (
  SELECT
   *, row_number() over (partition by customer_id order by customer_id) as rn 
  FROM cleaned
)
SELECT customer_id, person_id, store_id, territory_id
FROM deduped
WHERE rn = 1