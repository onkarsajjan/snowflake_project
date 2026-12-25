USE ROLE accountadmin;

CREATE OR REPLACE SCHEMA flowbridge_prod_db.bronze_sch
CLONE flowbridge_dev_db.bronze_sch;

CREATE OR REPLACE SCHEMA flowbridge_prod_db.silver_sch
CLONE flowbridge_dev_db.silver_sch;

CREATE OR REPLACE SCHEMA flowbridge_prod_db.gold_sch
CLONE flowbridge_dev_db.gold_sch;

CREATE OR REPLACE SCHEMA flowbridge_prod_db.serving_sch
CLONE flowbridge_dev_db.serving_sch;

SHOW SCHEMAS;

GRANT OWNERSHIP ON SCHEMA flowbridge_prod_db.bronze_sch TO ROLE sysadmin COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA flowbridge_prod_db.silver_sch TO ROLE sysadmin COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA flowbridge_prod_db.gold_sch TO ROLE sysadmin COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA flowbridge_prod_db.serving_sch TO ROLE sysadmin COPY CURRENT GRANTS;

DESCRIBE INTEGRATION flowbridge_adls_integration;

USE ROLE sysadmin;
USE DATABASE flowbridge_prod_db;
USE SCHEMA bronze_sch;
USE WAREHOUSE flowbridge_pipeline_wh;

create stage if not exists bronze_sch.adls_raw_stage_prod
url = 'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-prod/'
storage_integration = flowbridge_adls_integration
file_format = bronze_sch.json_file_format
comment = 'External stage - ADLS Gen2 PROD container';

list @bronze_sch.adls_raw_stage_prod;


TRUNCATE TABLE FLOWBRIDGE_PROD_DB.BRONZE_SCH.RAW_ORDERS ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DEAD_LETTER ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DIM_CUSTOMER ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DIM_PRODUCT ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DIM_SHIPMENT ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DIM_SUPPLIER ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.DIM_WAREHOUSE ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.FACT_ORDERS ;
TRUNCATE TABLE FLOWBRIDGE_PROD_DB.SILVER_SCH.STG_ORDERS ;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_BASE REFRESH;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_INVENTORY_TURNOVER REFRESH;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_ORDER_FULFILLMENT REFRESH;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SHIPMENT_DELAYS REFRESH;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SUPPLIER_PERFORMANCE REFRESH;

SELECT 'AGG_BASE' AS table_name, COUNT(*) AS row_count FROM FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_BASE
UNION ALL
SELECT 'AGG_INVENTORY_TURNOVER', COUNT(*) FROM FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_INVENTORY_TURNOVER
UNION ALL
SELECT 'AGG_ORDER_FULFILLMENT', COUNT(*) FROM FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_ORDER_FULFILLMENT
UNION ALL
SELECT 'AGG_SHIPMENT_DELAYS', COUNT(*) FROM FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SHIPMENT_DELAYS
UNION ALL
SELECT 'AGG_SUPPLIER_PERFORMANCE', COUNT(*) FROM FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SUPPLIER_PERFORMANCE;


create or replace pipe bronze_sch.supply_chain_pipe_prod
auto_ingest = true
integration = flowbridge_azure_notification_int
comment = 'Snowpipe - auto ingest json files from ADLS Gen2'
as
copy into flowbridge_prod_db.bronze_sch.raw_orders(
 raw_data,
 file_name,
 file_row_number
) from 
(
select $1,
metadata$filename,
metadata$file_row_number
from @flowbridge_prod_db.bronze_sch.adls_raw_stage_prod
) file_format = (format_name = 'bronze_sch.json_file_format');

DROP PIPE FLOWBRIDGE_PROD_DB.BRONZE_SCH.SUPPLY_CHAIN_PIPE;

SELECT system$pipe_status('bronze_sch.supply_chain_pipe_prod');


CREATE OR REPLACE STREAM flowbridge_prod_db.silver_sch.raw_orders_stream
ON TABLE flowbridge_prod_db.bronze_sch.raw_orders
APPEND_ONLY = true
SHOW_INITIAL_ROWS = true
COMMENT = 'Stream on raw_orders - Captures new data for silver processing.';

CREATE OR REPLACE STREAM flowbridge_prod_db.silver_sch.stg_orders_stream
ON TABLE flowbridge_prod_db.silver_sch.stg_orders
show_initial_rows = true
COMMENT = 'Stream on stg_orders';

SHOW STREAMS IN DATABASE flowbridge_prod_db;




CREATE OR REPLACE PROCEDURE flowbridge_prod_db.silver_sch.sp_bronze_to_silver()
RETURNS STRING
LANGUAGE SQL
COMMENT = 'Routes bad records to dead_letter, merges clean records to stg_orders'
AS
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE flowbridge_prod_db. silver_sch.stream_buffer (
        raw_data        VARIANT,
        file_name       STRING,
        file_row_number NUMBER,
        ingested_at     TIMESTAMP_NTZ,
        error_reason    STRING
    );

    BEGIN TRANSACTION;

    -- 1. Capture new rows and validate them once
    INSERT INTO flowbridge_prod_db.silver_sch.stream_buffer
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
    FROM flowbridge_prod_db.silver_sch.raw_orders_stream AS s
    WHERE s.METADATA$ACTION = 'INSERT';


    -- 2. Bad records go to dead_letter
    INSERT INTO silver_sch.dead_letter (raw_data, error_reason, file_name, file_row_number)
    SELECT raw_data, error_reason, file_name, file_row_number
    FROM silver_sch.stream_buffer
    WHERE error_reason IS NOT NULL;


    -- 3. Clean records are merged into stg_orders
    MERGE INTO flowbridge_prod_db.silver_sch.stg_orders AS tgt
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

    DROP TABLE IF EXISTS flowbridge_prod_db.silver_sch.stream_buffer;

    RETURN 'sp_bronze_to_silver completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;

END;






 
CREATE OR REPLACE PROCEDURE flowbridge_prod_db.silver_sch.sp_silver_to_star()
    RETURNS STRING
    LANGUAGE SQL
    COMMENT = 'Loads dimensions and fact_orders from stg_orders'
AS
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE flowbridge_prod_db.silver_sch.tmp_stream_data
        LIKE flowbridge_prod_db.silver_sch.stg_orders;

    BEGIN TRANSACTION;

    -- Part 1: capture new and changed rows
    INSERT INTO flowbridge_prod_db.silver_sch.tmp_stream_data (
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        ingested_at
    )
    SELECT
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        ingested_at
    FROM flowbridge_prod_db.silver_sch.stg_orders_stream
    WHERE METADATA$ACTION = 'INSERT';


    -- Part 2: dim_customer (SCD1)
    MERGE INTO flowbridge_prod_db.silver_sch.dim_customer AS tgt
    USING (
        SELECT
            UPPER(customer_id)      AS customer_id,
            UPPER(customer_name)    AS customer_name,
            UPPER(customer_region)  AS customer_region,
            UPPER(customer_segment) AS customer_segment
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(customer_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.customer_id = src.customer_id
    WHEN MATCHED THEN UPDATE SET
        tgt.customer_name    = src.customer_name,
        tgt.customer_region  = src.customer_region,
        tgt.customer_segment = src.customer_segment,
        tgt.is_active        = TRUE,
        tgt.updated_at       = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (customer_id, customer_name, customer_region, customer_segment)
    VALUES
        (src.customer_id, src.customer_name, src.customer_region, src.customer_segment);


    -- Part 3: dim_product (SCD1)
    MERGE INTO flowbridge_prod_db.silver_sch.dim_product AS tgt
    USING (
        SELECT
            UPPER(product_id)   AS product_id,
            UPPER(product_name) AS product_name,
            UPPER(category)     AS category,
            unit_price
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(product_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.product_id = src.product_id
    WHEN MATCHED THEN UPDATE SET
        tgt.product_name = src.product_name,
        tgt.category     = src.category,
        tgt.unit_price   = src.unit_price,
        tgt.is_active    = TRUE,
        tgt.updated_at   = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (product_id, product_name, category, unit_price)
    VALUES
        (src.product_id, src.product_name, src.category, src.unit_price);


    -- Part 4: dim_supplier (SCD1)
    MERGE INTO flowbridge_prod_db.silver_sch.dim_supplier AS tgt
    USING (
        SELECT
            UPPER(supplier_id)      AS supplier_id,
            UPPER(supplier_name)    AS supplier_name,
            UPPER(supplier_country) AS supplier_country,
            lead_time_days,
            performance_score
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(supplier_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.supplier_id = src.supplier_id
    WHEN MATCHED THEN UPDATE SET
        tgt.supplier_name     = src.supplier_name,
        tgt.supplier_country  = src.supplier_country,
        tgt.lead_time_days    = src.lead_time_days,
        tgt.performance_score = src.performance_score,
        tgt.is_active         = TRUE,
        tgt.updated_at        = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (supplier_id, supplier_name, supplier_country, lead_time_days, performance_score)
    VALUES
        (src.supplier_id, src.supplier_name, src.supplier_country, src.lead_time_days, src.performance_score);


    -- Part 5: dim_warehouse (SCD1)
    MERGE INTO flowbridge_prod_db.silver_sch.dim_warehouse AS tgt
    USING (
        SELECT
            UPPER(warehouse_id)       AS warehouse_id,
            UPPER(warehouse_location) AS warehouse_location
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(warehouse_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.warehouse_id = src.warehouse_id
    WHEN MATCHED THEN UPDATE SET
        tgt.warehouse_location = src.warehouse_location,
        tgt.is_active          = TRUE,
        tgt.updated_at         = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (warehouse_id, warehouse_location)
    VALUES
        (src.warehouse_id, src.warehouse_location);


    -- Part 6: dim_shipment (SCD1)
    MERGE INTO flowbridge_prod_db.silver_sch.dim_shipment AS tgt
    USING (
        SELECT
            UPPER(shipment_id) AS shipment_id,
            UPPER(carrier)     AS carrier,
            ship_date,
            estimated_delivery
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data
        WHERE UPPER(shipment_id) <> 'UNKNOWN'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(shipment_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.shipment_id = src.shipment_id
    WHEN MATCHED THEN UPDATE SET
        tgt.carrier            = src.carrier,
        tgt.ship_date          = src.ship_date,
        tgt.estimated_delivery = src.estimated_delivery,
        tgt.is_active          = TRUE,
        tgt.updated_at         = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (shipment_id, carrier, ship_date, estimated_delivery)
    VALUES
        (src.shipment_id, src.carrier, src.ship_date, src.estimated_delivery);


    -- Part 7: fact_orders
    MERGE INTO flowbridge_prod_db.silver_sch.fact_orders AS tgt
    USING (
        SELECT
            UPPER(s.order_id)              AS order_id,
            dc.customer_sk,
            dp.product_sk,
            ds.supplier_sk,
            dw.warehouse_sk,
            COALESCE(dsh.shipment_sk, -1)  AS shipment_sk,
            s.order_date,
            UPPER(s.order_status)          AS order_status,
            UPPER(s.payment_status)        AS payment_status,
            s.quantity,
            s.unit_price,
            s.total_amount,
            s.delay_days,
            s.inventory_level,
            s.ingested_at
        FROM flowbridge_prod_db.silver_sch.tmp_stream_data AS s
        INNER JOIN silver_sch.dim_customer  AS dc  ON dc.customer_id  = UPPER(s.customer_id)
        INNER JOIN silver_sch.dim_product   AS dp  ON dp.product_id   = UPPER(s.product_id)
        INNER JOIN silver_sch.dim_supplier  AS ds  ON ds.supplier_id  = UPPER(s.supplier_id)
        INNER JOIN silver_sch.dim_warehouse AS dw  ON dw.warehouse_id = UPPER(s.warehouse_id)
        LEFT JOIN  silver_sch.dim_shipment  AS dsh ON dsh.shipment_id = UPPER(s.shipment_id)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(s.order_id) ORDER BY s.order_date DESC) = 1
    ) AS src
    ON tgt.order_id = src.order_id
    WHEN MATCHED THEN UPDATE SET
        tgt.customer_sk     = src.customer_sk,
        tgt.product_sk      = src.product_sk,
        tgt.supplier_sk     = src.supplier_sk,
        tgt.warehouse_sk    = src.warehouse_sk,
        tgt.shipment_sk     = src.shipment_sk,
        tgt.order_date      = src.order_date,
        tgt.order_status    = src.order_status,
        tgt.payment_status  = src.payment_status,
        tgt.quantity        = src.quantity,
        tgt.unit_price      = src.unit_price,
        tgt.total_amount    = src.total_amount,
        tgt.delay_days      = src.delay_days,
        tgt.inventory_level = src.inventory_level,
        tgt.ingested_at     = src.ingested_at,
        tgt.updated_at      = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        order_id, customer_sk, product_sk, supplier_sk, warehouse_sk, shipment_sk,
        order_date, order_status, payment_status,
        quantity, unit_price, total_amount, delay_days, inventory_level, ingested_at
    ) VALUES (
        src.order_id, src.customer_sk, src.product_sk, src.supplier_sk, src.warehouse_sk, src.shipment_sk,
        src.order_date, src.order_status, src.payment_status,
        src.quantity, src.unit_price, src.total_amount, src.delay_days, src.inventory_level, src.ingested_at
    );

    COMMIT;

    DROP TABLE IF EXISTS flowbridge_prod_db.silver_sch.tmp_stream_data;

    RETURN 'sp_silver_to_star completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;

END;




CREATE OR REPLACE TASK flowbridge_prod_db.silver_sch.bronze_to_silver_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE = '1 minute'
    COMMENT = 'Task which calls sp_bronze_to_silver every minute when raw orders stream has data'
    WHEN system$stream_has_data('flowbridge_prod_db.silver_sch.raw_orders_stream')
AS
    CALL flowbridge_prod_db.silver_sch.sp_bronze_to_silver();


CREATE OR REPLACE TASK flowbridge_prod_db.silver_sch.silver_to_star_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE = '1 minute'
    WHEN system$stream_has_data('flowbridge_prod_db.silver_sch.stg_orders_stream')
AS
    CALL flowbridge_prod_db.silver_sch.sp_silver_to_star();

    
show tasks in database flowbridge_prod_db;


USE ROLE accountadmin;

CREATE OR REPLACE ALERT flowbridge_prod_db.bronze_sch.pipeline_health_alert
WAREHOUSE = flowbridge_pipeline_wh
SCHEDULE = '5 minute'
if(exists(

select 1 from table(information_schema.copy_history(
 table_name = 'RAW_ORDERS',
 start_time = dateadd(hour,-1,current_timestamp())
)) where status ilike 'load failed'                                  
and last_load_time > dateadd(minute,-5,current_timestamp())          

union all

select 1 from table(information_schema.task_history(
scheduled_time_range_start => dateadd(hour,-1, current_timestamp())
)) where state = 'FAILED'                                            
and database_name = 'FLOWBRIDGE_PROD_DB'                              
and completed_time > dateadd(minute,-5,current_timestamp())          

union all

select 1 from table(information_schema.dynamic_table_refresh_history(
error_only => true                                                   
))
where schema_name = 'GOLD_SCH'
and database_name = 'FLOWBRIDGE_PROD_DB'                              
and state = 'FAILED'
and refresh_end_time > dateadd(minute,-5,current_timestamp())         

))
then call system$send_email(
'email_notification_int',
'osajjanshetty88@gmail.com',
'Pipeline Alert! - Flowbridge Project!',
'Something went wrong in the pipeline. Check the Bronze, Silver and Gold layers in Snowsight (Task History, Copy History, Dynamic Tables).'
);


ALTER ALERT flowbridge_prod_db.bronze_sch.pipeline_health_alert RESUME;


CREATE OR REPLACE SHARE flowbridge_prod_share
COMMENT = 'Flowbridge share for serving views';

GRANT USAGE ON DATABASE flowbridge_prod_db
TO SHARE flowbridge_prod_share;

GRANT USAGE ON SCHEMA flowbridge_prod_db.serving_sch
TO SHARE flowbridge_prod_share;

GRANT SELECT ON VIEW  flowbridge_prod_db.serving_sch.vw_order_fulfillment
TO SHARE flowbridge_prod_share;

GRANT SELECT ON VIEW  flowbridge_prod_db.serving_sch.vw_inventory_turnover
TO SHARE flowbridge_prod_share;

GRANT SELECT ON VIEW  flowbridge_prod_db.serving_sch.vw_shipment_delays
TO SHARE flowbridge_prod_share;

GRANT SELECT ON VIEW  flowbridge_prod_db.serving_sch.vw_supplier_performance
TO SHARE flowbridge_prod_share;

DESCRIBE SHARE flowbridge_prod_share;
SHOW GRANTS ON SHARE flowbridge_prod_share;



SET reader_admin_name = 'flowbridge_admin';
SET reader_admin_password = '';

CREATE MANAGED ACCOUNT IF NOT EXISTS flowbridge_partner_acc 
admin_name = $reader_admin_name
admin_password = $reader_admin_password
type = reader
comment = "Reader account for Flowbridge Logistics Partner - Access to Prod KPIs only.";

SHOW MANAGED ACCOUNTS;

ALTER SHARE flowbridge_prod_share ADD ACCOUNTS = "TH01482";

GRANT OWNERSHIP ON STREAM FLOWBRIDGE_PROD_DB.SILVER_SCH.RAW_ORDERS_STREAM TO ROLE SYSADMIN COPY CURRENT GRANTS;

USE ROLE SYSADMIN;

CALL FLOWBRIDGE_PROD_DB.SILVER_SCH.SP_BRONZE_TO_SILVER();
CALL FLOWBRIDGE_PROD_DB.SILVER_SCH.SP_SILVER_TO_STAR();

ALTER TASK FLOWBRIDGE_PROD_DB.SILVER_SCH.BRONZE_TO_SILVER_TASK RESUME;
ALTER TASK FLOWBRIDGE_PROD_DB.SILVER_SCH.SILVER_TO_STAR_TASK RESUME;

ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_BASE RESUME;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_INVENTORY_TURNOVER RESUME;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_ORDER_FULFILLMENT RESUME;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SHIPMENT_DELAYS RESUME;
ALTER DYNAMIC TABLE FLOWBRIDGE_PROD_DB.GOLD_SCH.AGG_SUPPLIER_PERFORMANCE RESUME;

