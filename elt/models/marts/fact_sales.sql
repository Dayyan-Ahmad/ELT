SELECT
    row_number() over (order by o.sales_order_id, o.sales_order_detail_id) as fact_key,
    o.sales_order_id,
    o.sales_order_detail_id,
    o.order_qty,
    o.unit_price,
    p.product_key,
    d.date_key,
    c.customer_key
FROM {{ ref('stg_orders')}} as o 
JOIN {{ ref('dim_product')}} as p 
    ON o.product_id = p.product_id 
     AND o.order_date >= p.valid_from
     AND (o.order_date < p.valid_to OR p.valid_to IS NULL)
JOIN {{ ref('dim_date')}} as d ON o.order_date = d.full_date
JOIN {{ ref('dim_customer')}} as c ON o.customer_id = c.customer_id