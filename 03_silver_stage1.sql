use database flowbridge_dev_db;
use role sysadmin;
use schema silver_sch;
use warehouse flowbridge_pipeline_wh;

create or replace transient table silver_sch.dead_letter(
raw_data variant,
error_reason string,
file_name string,
file_row_number number,
rejected_at TIMESTAMP_NTZ default CURRENT_TIMESTAMP()
) comment = 'Dead letter table - rejected/bad records from bronze';

create or replace table silver_sch.stg_orders(
    ORDER_ID STRING COMMENT 'Unique order identifier',
    ORDER_DATE TIMESTAMP_NTZ COMMENT 'Order timestamp',
    ORDER_STATUS STRING COMMENT 'Current order status',
    
    CUSTOMER_ID STRING COMMENT 'Customer identifer',
    CUSTOMER_NAME STRING COMMENT 'Customer name',
    CUSTOMER_REGION STRING COMMENT 'Customer region',
    CUSTOMER_SEGMENT STRING COMMENT 'Customer segment',
    
    SUPPLIER_ID STRING COMMENT 'Supplier identifer',
    SUPPLIER_NAME STRING COMMENT 'Customer name',
    SUPPLIER_COUNTRY STRING COMMENT 'Supplier country',
    LEAD_TIME_DAYS NUMBER COMMENT 'Supplier lead time in days',
    PERFORMANCE_SCORE FLOAT COMMENT 'Supplier performance score',
    
    SHIPMENT_ID STRING COMMENT 'Shipment identifier',
    CARRIER STRING COMMENT 'Shipping carrier',
    SHIP_DATE TIMESTAMP_NTZ COMMENT 'Shipment date',
    ESTIMATED_DELIVERY DATE COMMENT 'Estimated delivery date',
    DELAY_DAYS NUMBER COMMENT 'Number of delay days',
    
    PRODUCT_ID STRING COMMENT 'Product identifier',
    PRODUCT_NAME STRING COMMENT 'Product name',
    CATEGORY STRING COMMENT 'Product category',
    QUANTITY NUMBER COMMENT 'Order quantity',
    UNIT_PRICE FLOAT COMMENT 'Unit price',
    
    TOTAL_AMOUNT FLOAT COMMENT 'Total order amout',
    PAYMENT_STATUS STRING COMMENT 'Payment status',
    
    WAREHOUSE_ID STRING COMMENT 'Wareouse identifier',
    WAREHOUSE_LOCATION STRING COMMENT 'Warehouse location',
    INVENTORY_LEVEL NUMBER COMMENT 'Current Inventory level',
    
    FILE_NAME STRING COMMENT 'Source file name',
    FILE_ROW_NUMBER NUMBER COMMENT 'Row number in source file',
    INGESTED_AT TIMESTAMP_NTZ COMMENT 'When record was ingested',
    TRANSFORMED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP() COMMENT 'When record was transformed'

) COMMENT = 'Silver stage 1 - flattened and cleaned supply chain orders'; 


CREATE OR REPLACE STREAM silver_sch.raw_orders_stream
ON TABLE flowbridge_dev_db.bronze_sch.raw_orders
append_only=true
show_initial_rows = true
comment = 'Stream on raw_orders - captures new data for silver processing';



CREATE OR REPLACE PROCEDURE silver_sch.sp_bronze_to_silver()
RETURNS STRING
LANGUAGE SQL
COMMENT = 'Routes bad records to dead_letter, merges clean records to stg_orders'
AS
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE silver_sch.stream_buffer (
        raw_data        VARIANT,
        file_name       STRING,
        file_row_number NUMBER,
        ingested_at     TIMESTAMP_NTZ,
        error_reason    STRING
    );

    BEGIN TRANSACTION;

    -- 1. Capture new rows and validate them once
    INSERT INTO silver_sch.stream_buffer
        (raw_data, file_name, file_row_number, ingested_at, error_reason)
    SELECT
        s.raw_data,
        s.file_name,
        s.file_row_number,
        s.ingested_at,
        CASE
            -- Order level
            WHEN s.raw_data:order_id::STRING IS NULL
                THEN 'Missing order_id'
            WHEN COALESCE(
                    TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING),
                    TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING, 'DD-MM-YYYY')
                 ) IS NULL
                THEN 'Invalid or missing order_date: ' || COALESCE(s.raw_data:order_date::STRING, 'NULL')
            WHEN COALESCE(UPPER(TRIM(s.raw_data:order_status::STRING)), '') NOT IN
                    ('PENDING', 'PROCESSING', 'SHIPPED', 'IN TRANSIT', 'DELIVERED', 'CANCELLED')
                THEN 'Invalid order_status: ' || COALESCE(s.raw_data:order_status::STRING, 'NULL')

            -- Customer level
            WHEN s.raw_data:customer.customer_id::STRING IS NULL
                THEN 'Missing customer_id'

            -- Supplier level
            WHEN s.raw_data:supplier.supplier_id::STRING IS NULL
                THEN 'Missing supplier_id'
            WHEN TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING) > 100
              OR TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING) < 0
                THEN 'Invalid performance_score (must be 0-100): ' || s.raw_data:supplier.performance_score::STRING
            WHEN TRY_TO_NUMBER(s.raw_data:supplier.lead_time_days::STRING) < 0
                THEN 'Invalid lead_time_days < 0: ' || s.raw_data:supplier.lead_time_days::STRING

            -- Product level
            WHEN s.raw_data:items[0].product_id::STRING IS NULL
                THEN 'Missing product_id'
            WHEN COALESCE(TRY_TO_NUMBER(s.raw_data:items[0].quantity::STRING), 0) <= 0
                THEN 'Invalid quantity: ' || COALESCE(s.raw_data:items[0].quantity::STRING, 'NULL')
            WHEN COALESCE(TRY_TO_DOUBLE(s.raw_data:items[0].unit_price::STRING), -1) < 0
                THEN 'Invalid unit_price: ' || COALESCE(s.raw_data:items[0].unit_price::STRING, 'NULL')

            -- Financial level
            WHEN COALESCE(TRY_TO_DOUBLE(s.raw_data:financials.total_amount::STRING), -1) < 0
                THEN 'Invalid total_amount: ' || COALESCE(s.raw_data:financials.total_amount::STRING, 'NULL')

            -- Warehouse level
            WHEN TRY_TO_NUMBER(s.raw_data:warehouse.inventory_level::STRING) < 0
                THEN 'Invalid inventory_level < 0: ' || s.raw_data:warehouse.inventory_level::STRING
        END AS error_reason
    FROM silver_sch.raw_orders_stream AS s
    WHERE s.METADATA$ACTION = 'INSERT';


    -- 2. Bad records go to dead_letter
    INSERT INTO silver_sch.dead_letter (raw_data, error_reason, file_name, file_row_number)
    SELECT raw_data, error_reason, file_name, file_row_number
    FROM silver_sch.stream_buffer
    WHERE error_reason IS NOT NULL;


    -- 3. Clean records are merged into stg_orders
    MERGE INTO silver_sch.stg_orders AS tgt
    USING (
        SELECT
            -- Order
            UPPER(TRIM(s.raw_data:order_id::STRING))     AS order_id,
            COALESCE(
                TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING),
                TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING, 'DD-MM-YYYY')
            )                                            AS order_date,
            UPPER(TRIM(s.raw_data:order_status::STRING)) AS order_status,

            -- Customer
            UPPER(TRIM(s.raw_data:customer.customer_id::STRING))                        AS customer_id,
            COALESCE(UPPER(TRIM(s.raw_data:customer.customer_name::STRING)), 'UNKNOWN') AS customer_name,
            COALESCE(UPPER(TRIM(s.raw_data:customer.region::STRING)), 'UNKNOWN')        AS customer_region,
            COALESCE(UPPER(TRIM(s.raw_data:customer.segment::STRING)), 'UNKNOWN')       AS customer_segment,

            -- Supplier
            UPPER(TRIM(s.raw_data:supplier.supplier_id::STRING))                        AS supplier_id,
            COALESCE(UPPER(TRIM(s.raw_data:supplier.supplier_name::STRING)), 'UNKNOWN') AS supplier_name,
            COALESCE(UPPER(TRIM(s.raw_data:supplier.country::STRING)), 'UNKNOWN')       AS supplier_country,
            COALESCE(TRY_TO_NUMBER(s.raw_data:supplier.lead_time_days::STRING), 0)      AS lead_time_days,
            COALESCE(TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING), 0)   AS performance_score,

            -- Shipment
            COALESCE(UPPER(TRIM(s.raw_data:shipment.shipment_id::STRING)), 'UNKNOWN')   AS shipment_id,
            COALESCE(UPPER(TRIM(s.raw_data:shipment.carrier::STRING)), 'UNKNOWN')       AS carrier,
            TRY_TO_TIMESTAMP_NTZ(s.raw_data:shipment.ship_date::STRING)                 AS ship_date,
            TRY_TO_DATE(s.raw_data:shipment.estimated_delivery::STRING)                 AS estimated_delivery,
            GREATEST(COALESCE(TRY_TO_NUMBER(s.raw_data:shipment.delay_days::STRING), 0), 0) AS delay_days,

            -- Product (first array element)
            UPPER(TRIM(s.raw_data:items[0].product_id::STRING))                         AS product_id,
            COALESCE(UPPER(TRIM(s.raw_data:items[0].product_name::STRING)), 'UNKNOWN')  AS product_name,
            COALESCE(UPPER(TRIM(s.raw_data:items[0].category::STRING)), 'UNKNOWN')      AS category,
            TRY_TO_NUMBER(s.raw_data:items[0].quantity::STRING)                         AS quantity,
            TRY_TO_DOUBLE(s.raw_data:items[0].unit_price::STRING)                       AS unit_price,

            -- Financials
            TRY_TO_DOUBLE(s.raw_data:financials.total_amount::STRING)                      AS total_amount,
            COALESCE(UPPER(TRIM(s.raw_data:financials.payment_status::STRING)), 'UNKNOWN') AS payment_status,

            -- Warehouse
            COALESCE(UPPER(TRIM(s.raw_data:warehouse.warehouse_id::STRING)), 'UNKNOWN')       AS warehouse_id,
            COALESCE(UPPER(TRIM(s.raw_data:warehouse.warehouse_location::STRING)), 'UNKNOWN') AS warehouse_location,
            COALESCE(TRY_TO_NUMBER(s.raw_data:warehouse.inventory_level::STRING), 0)          AS inventory_level,

            -- Metadata
            s.file_name,
            s.file_row_number,
            s.ingested_at
        FROM silver_sch.stream_buffer AS s
        WHERE s.error_reason IS NULL
        -- Keep only the latest row per order
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(s.raw_data:order_id::STRING))
            ORDER BY s.ingested_at DESC, s.file_row_number DESC
        ) = 1
    ) AS src
    ON tgt.order_id = src.order_id

    WHEN MATCHED THEN UPDATE SET
        tgt.order_status       = src.order_status,
        tgt.carrier            = src.carrier,
        tgt.ship_date          = src.ship_date,
        tgt.estimated_delivery = src.estimated_delivery,
        tgt.delay_days         = src.delay_days,
        tgt.inventory_level    = src.inventory_level,
        tgt.payment_status     = src.payment_status,
        tgt.customer_name      = src.customer_name,
        tgt.customer_region    = src.customer_region,
        tgt.supplier_name      = src.supplier_name,
        tgt.performance_score  = src.performance_score,
        tgt.warehouse_id       = src.warehouse_id,
        tgt.warehouse_location = src.warehouse_location,
        tgt.transformed_at     = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        file_name, file_row_number, ingested_at
    ) VALUES (
        src.order_id, src.order_date, src.order_status,
        src.customer_id, src.customer_name, src.customer_region, src.customer_segment,
        src.supplier_id, src.supplier_name, src.supplier_country, src.lead_time_days, src.performance_score,
        src.shipment_id, src.carrier, src.ship_date, src.estimated_delivery, src.delay_days,
        src.product_id, src.product_name, src.category, src.quantity, src.unit_price,
        src.total_amount, src.payment_status,
        src.warehouse_id, src.warehouse_location, src.inventory_level,
        src.file_name, src.file_row_number, src.ingested_at
    );

    COMMIT;

    DROP TABLE IF EXISTS silver_sch.stream_buffer;

    RETURN 'sp_bronze_to_silver completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;

END;


CREATE OR REPLACE TASK silver_sch.bronze_to_silver_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE = '1 minute'
    COMMENT = 'Task which calls sp_bronze_to_silver every minute when raw orders stream has data'
    WHEN system$stream_has_data('silver_sch.raw_orders_stream')
AS
    CALL silver_sch.sp_bronze_to_silver();


ALTER TASK silver_sch.bronze_to_silver_task RESUME;


show tables;

select * from silver_sch.dead_letter;

