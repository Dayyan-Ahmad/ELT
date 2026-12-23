with cleaned as (
    SELECT
        soh.salesorderid as sales_order_id,
        sod.salesorderdetailid as sales_order_detail_id,
        sod.orderqty as order_qty,
        sod.unitprice as unit_price,
        soh.customerid as customer_id,
        sod.productid as product_id,
        soh.orderdate as order_date
    FROM {{ source('raw', 'orders_headers') }} as soh
    JOIN {{ source('raw', 'orders_details') }} as sod
    ON soh.salesorderid = sod.salesorderid
    WHERE 
    soh.salesorderid is not null 
    AND sod.salesorderdetailid is not null
    AND soh.orderdate is not null
    AND sod.productid is not null
    AND soh.customerid is not null
    AND sod.orderqty is not null
    AND sod.unitprice is not null
),
deduped as (
    SELECT
    *, row_number() over (partition by sales_order_id, sales_order_detail_id order by order_date desc) as rn
    FROM cleaned
)
SELECT sales_order_id, sales_order_detail_id, order_qty, unit_price, customer_id, product_id, order_date
FROM deduped
WHERE rn = 1