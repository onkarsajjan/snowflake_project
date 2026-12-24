---------------- DATABASES ----------------------

create or replace database flowbridge_dev_db
comment = 'Flowbridge Supply chian - devlopment database';

create or replace database flowbridge_prod_db
comment = 'Flowbridge Supply chian - production database';

--------------- DEV SCHEMAS -------------------------

create schema if not exists flowbridge_dev_db.bronze_sch
comment = "raw ingestion layer";

create schema if not exists flowbridge_dev_db.silver_sch
comment = "Transformation layer";

create schema if not exists flowbridge_dev_db.gold_sch
comment = "Aggregation layer";

create schema if not exists flowbridge_dev_db.serving_sch
comment = "Serving layer";

-------------- PROD SCHEMAS --------------------

create schema if not exists flowbridge_prod_db.bronze_sch
comment = "raw ingestion layer";

create schema if not exists flowbridge_prod_db.silver_sch
comment = "Transformation layer";

create schema if not exists flowbridge_prod_db.gold_sch
comment = "Aggregation layer";

create schema if not exists flowbridge_prod_db.serving_sch
comment = "Serving layer";

------------------ WAREHOUSES --------------------

create warehouse if not exists flowbridge_pipeline_wh
warehouse_size = 'x-small'
auto_suspend = 60
auto_resume = true
comment = 'Pipeline workloads - ingestion + transfomation';

create warehouse if not exists flowbridge_analytics_wh
warehouse_size = 'x-small'
auto_suspend = 60
auto_resume = true
comment = 'Analytics workloads -  streamlit + data sharing';

---------------- RESOURCE MONITORS -----------------

create or replace resource monitor flowbridge_pipeline_rm
with credit_quota = 20
frequency = monthly
start_timestamp = immediately
triggers 
    on 75 percent do notify
    on 90 percent do notify
    on 100 percent do suspend;


create or replace resource monitor flowbridge_analytics_rm
with credit_quota = 20
frequency = monthly
start_timestamp = immediately
triggers 
    on 75 percent do notify
    on 90 percent do notify
    on 100 percent do suspend;

alter warehouse flowbridge_pipeline_wh set resource_monitor  = flowbridge_pipeline_rm;

alter warehouse flowbridge_analytics_wh set resource_monitor  = flowbridge_analytics_rm;


------------- GRANT PRIVELEGES ------------------

use role accountadmin;

grant execute task on account to role sysadmin;

grant usage on warehouse flowbridge_pipeline_wh to role sysadmin;

grant usage on warehouse flowbridge_analytics_wh to role sysadmin;

grant all privileges on database flowbridge_dev_db to role sysadmin;

grant all privileges on database flowbridge_prod_db to role sysadmin;

grant all privileges on all schemas 
in database flowbridge_dev_db to role sysadmin;

grant all privileges on all schemas 
in database flowbridge_prod_db to role sysadmin;


