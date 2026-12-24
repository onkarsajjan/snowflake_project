USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA silver_sch;
USE WAREHOUSE flowbridge_pipeline_wh;

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_customer_sk_seq
START = 1
INCREMENT = 1;

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_product_sk_seq
START = 1
INCREMENT = 1;

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_supplier_sk_seq
START = 1
INCREMENT = 1;

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_warehouse_sk_seq
START = 1
INCREMENT = 1;

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_shipment_sk_seq
START = 1
INCREMENT = 1;

CREATE SEQUENCE IF NOT EXISTS silver_sch.fact_orders_sk_seq
START = 1
INCREMENT = 1;


CREATE OR REPLACE TABLE silver_sch.dim_customer (
customer_sk number default dim_customer_sk_seq.nextval,
customer_id string not null,
customer_name string not null,
customer_region string not null,
customer_segment string not null,
is_active boolean default true,
created_at timestamp_ntz default current_timestamp(),
updated_at timestamp_ntz default 
current_timestamp() 
) COMMENT = 'Customer dimension for star schema';


CREATE OR REPLACE TABLE silver_sch.dim_product (
product_sk number default dim_product_sk_seq.nextval,
product_id string not null, 
product_name string not null,
category string not null,
unit_price float not null,
is_active boolean default true,
created_at timestamp_ntz default current_timestamp(),
updated_at timestamp_ntz default 
current_timestamp() 
) COMMENT = 'Product dimension for star schema';

CREATE OR REPLACE TABLE silver_sch.dim_supplier(
supplier_sk number default dim_supplier_sk_seq.nextval,
supplier_id string not null, 
supplier_name string not null,
supplier_country string not null,
lead_time_days number not null,
performance_score float not null,
is_active boolean default true,
created_at timestamp_ntz default current_timestamp(),
updated_at timestamp_ntz default 
current_timestamp() 
)COMMENT = 'Supplier dimension for star schema';


CREATE OR REPLACE TABLE dim_warehouse(
warehouse_sk number default dim_warehouse_sk_seq.nextval,
warehouse_id string not null,
warehouse_location string not null,
is_active boolean default true,
created_at timestamp_ntz default current_timestamp(),
updated_at timestamp_ntz default 
current_timestamp() 
)COMMENT = 'Warehouse dimension for star schema';

CREATE OR REPLACE TABLE dim_shipment (
shipment_sk number default dim_shipment_sk_seq.nextval,
shipment_id string not null,
carrier string not null,
ship_date timestamp_ntz,
estimated_delivery date,
is_active boolean default true,
created_at timestamp_ntz default current_timestamp(),
updated_at timestamp_ntz default 
current_timestamp() 
)COMMENT = 'Shipment dimension for star schema';

CREATE OR REPLACE TABLE silver_sch.fact_orders(
order_sk number default fact_orders_sk_seq.nextval,
order_id string not null,
customer_sk number not null,
product_sk number not null,
supplier_sk number not null,
warehouse_sk number not null,
shipment_sk number not null,

order_date timestamp_ntz not null,
order_status string not null,
payment_status string not null,

quantity number not null,
unit_price float not null,
total_amount float not null,
delay_days number not null,
inventory_level number not null,

created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
ingested_at timestamp_ntz
)COMMENT = 'Fact table - one row per order. 5 dim FKs & Measure';

CREATE OR REPLACE STREAM silver_sch.stg_orders_stream
ON TABLE silver_sch.stg_orders
show_initial_rows = true
COMMENT = 'Stream on stg_orders';



CREATE OR REPLACE PROCEDURE silver_sch.sp_silver_to_star()
    RETURNS STRING
    LANGUAGE SQL
    COMMENT = 'Loads dimensions and fact_orders from stg_orders'
AS
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE silver_sch.tmp_stream_data
        LIKE silver_sch.stg_orders;

    BEGIN TRANSACTION;

    -- Part 1: capture new and changed rows
    INSERT INTO silver_sch.tmp_stream_data (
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
    FROM silver_sch.stg_orders_stream
    WHERE METADATA$ACTION = 'INSERT';


    -- Part 2: dim_customer (SCD1)
    MERGE INTO silver_sch.dim_customer AS tgt
    USING (
        SELECT
            UPPER(customer_id)      AS customer_id,
            UPPER(customer_name)    AS customer_name,
            UPPER(customer_region)  AS customer_region,
            UPPER(customer_segment) AS customer_segment
        FROM silver_sch.tmp_stream_data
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
    MERGE INTO silver_sch.dim_product AS tgt
    USING (
        SELECT
            UPPER(product_id)   AS product_id,
            UPPER(product_name) AS product_name,
            UPPER(category)     AS category,
            unit_price
        FROM silver_sch.tmp_stream_data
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
    MERGE INTO silver_sch.dim_supplier AS tgt
    USING (
        SELECT
            UPPER(supplier_id)      AS supplier_id,
            UPPER(supplier_name)    AS supplier_name,
            UPPER(supplier_country) AS supplier_country,
            lead_time_days,
            performance_score
        FROM silver_sch.tmp_stream_data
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
    MERGE INTO silver_sch.dim_warehouse AS tgt
    USING (
        SELECT
            UPPER(warehouse_id)       AS warehouse_id,
            UPPER(warehouse_location) AS warehouse_location
        FROM silver_sch.tmp_stream_data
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
    MERGE INTO silver_sch.dim_shipment AS tgt
    USING (
        SELECT
            UPPER(shipment_id) AS shipment_id,
            UPPER(carrier)     AS carrier,
            ship_date,
            estimated_delivery
        FROM silver_sch.tmp_stream_data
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
    MERGE INTO silver_sch.fact_orders AS tgt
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
        FROM silver_sch.tmp_stream_data AS s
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

    DROP TABLE IF EXISTS silver_sch.tmp_stream_data;

    RETURN 'sp_silver_to_star completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;

END;



CREATE OR REPLACE TASK silver_sch.silver_to_star_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE = '1 minute'
    WHEN system$stream_has_data('silver_sch.stg_orders_stream')
AS
    CALL silver_sch.sp_silver_to_star();


ALTER TASK silver_sch.silver_to_star_task RESUME;


SELECT system$stream_has_data('silver_sch.stg_orders_stream');
select * from silver_sch.fact_orders;