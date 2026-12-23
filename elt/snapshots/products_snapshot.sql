{% snapshot products_snapshot %}

{{
    config(
        unique_key= 'product_id',
        strategy= 'check',
        check_cols= ['name', 'product_number', 'color']
    )
}}

SELECT
    product_id,
    name,
    product_number,
    color,
    modified_date
FROM {{ ref('stg_products') }}

{% endsnapshot %}