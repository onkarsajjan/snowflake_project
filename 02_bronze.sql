create or replace storage integration flowbridge_adls_integration
type = external_stage
storage_provider = 'azure'
enabled = true
azure_tenant_id = 'e265df5c-0bff-4eb8-a20a-d93c461f19a9'
storage_allowed_locations = (
'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-dev/',
'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-prod/'
);

desc storage integration flowbridge_adls_integration;

grant usage on integration flowbridge_adls_integration to role sysadmin;

create or replace notification integration flowbridge_azure_notification_int
enabled = true
type = queue
notification_provider = azure_storage_queue
azure_storage_queue_primary_uri = 'https://flowbridgeprojectadls2.queue.core.windows.net/flowbridge-supply-chain-queue'
azure_tenant_id = 'e265df5c-0bff-4eb8-a20a-d93c461f19a9';

describe notification integration flowbridge_azure_notification_int;

grant usage on integration flowbridge_azure_notification_int to role sysadmin;


use role sysadmin;
use database flowbridge_dev_db;
use schema flowbridge_dev_db.bronze_sch;
use warehouse FLOWBRIDGE_PIPELINE_WH;


create file format if not exists bronze_sch.json_file_format
type = 'json'
strip_outer_array = true
comment = 'JSON file format for Flowbridge Project';

describe file format bronze_sch.json_file_format;


create stage if not exists bronze_sch.adls_raw_stage
url = 'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-dev/'
storage_integration = flowbridge_adls_integration
file_format = bronze_sch.json_file_format
comment = 'External stage - ADLS Gen2 DEV container';

list @bronze_sch.adls_raw_stage;


create or replace transient table bronze_sch.raw_orders (
raw_data variant,
ingested_at timestamp_ntz default current_timestamp(),
file_name string,
file_row_number number,
load_id string default uuid_string()
) comment = 'Bronze Layer - raw JSON supply chain orders for flowbridge';

select * from bronze_sch.raw_orders;

create or replace pipe bronze_sch.supply_chain_pipe 
auto_ingest = true
integration = flowbridge_azure_notification_int
comment = 'Snowpipe - auto ingest json files from ADLS Gen2'
as
copy into bronze_sch.raw_orders(
 raw_data,
 file_name,
 file_row_number
) from 
(
select $1,
metadata$filename,
metadata$file_row_number
from @bronze_sch.adls_raw_stage
) file_format = (format_name = 'bronze_sch.json_file_format');

select system$pipe_status('bronze_sch.supply_chain_pipe');

alter pipe bronze_sch.supply_chain_pipe refresh;

select * from bronze_sch.raw_orders;

select * from table(information_schema.copy_history(
table_name => 'raw_orders',
start_time => dateadd(hours,-1,current_timestamp())
));


