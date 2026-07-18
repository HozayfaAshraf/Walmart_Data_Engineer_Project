SELECT
    -- Dimension Keys (IDs)
    order_item_id,
    order_id,
    customer_id,
    product_id,
    store_id,
    total_amount,
    quantity,
    unit_price,
    line_amount,
    CURRENT_TIMESTAMP() AS gold_processed_at

FROM {{ ref('obt_b') }}
