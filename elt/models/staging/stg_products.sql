with cleaned as (
    SELECT
        productid as product_id,
        COALESCE(name, 'Unknown') as name,
        productnumber as product_number,
        COALESCE(color, 'Unknown') as color,
        modifieddate as modified_date
    FROM {{ source('raw', 'products') }}
    WHERE productid is not null AND productnumber is not null
),
deduped as (
    SELECT 
    *, row_number() over (partition by product_id order by product_id) as rn 
    FROM cleaned
)
SELECT product_id, name, product_number, color, modified_date
FROM deduped
WHERE rn = 1
