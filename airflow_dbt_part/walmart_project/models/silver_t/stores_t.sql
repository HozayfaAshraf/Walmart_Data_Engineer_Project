{{ 
    config(
        materialized='incremental',
        unique_key='store_id'
    )
}}

SELECT 
    *,
    CURRENT_TIMESTAMP() AS processed_at
FROM
    {{ source('walmart_databricks', 'stores') }} 

{% if is_incremental() %}
    -- Fixed: Added 'TIMESTAMP' literal to match data types in COALESCE
    WHERE updated_timestamp > (SELECT COALESCE(MAX(updated_timestamp), TIMESTAMP '1900-01-01 00:00:00') FROM {{ this }})
{% endif %}