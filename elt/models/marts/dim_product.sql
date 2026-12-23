with versions as (
    SELECT
        dbt_scd_id,
        product_id,
        name,
        product_number,
        color,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (
            partition by product_id
            order by dbt_valid_from
        ) as version_number
    from {{ ref('products_snapshot') }}
)

SELECT
    row_number() over (order by product_id, dbt_valid_from) as product_key,
    dbt_scd_id,
    product_id,
    name,
    product_number,
    color,
    case
        when version_number = 1 then to_timestamp_ntz('1900-01-01')
        else dbt_valid_from
    end as valid_from,
    dbt_valid_to as valid_to
FROM versions