USE ROLE accountadmin;
USE DATABASE flowbridge_dev_db;
USE WAREHOUSE flowbridge_pipeline_wh;

CREATE NOTIFICATION INTEGRATION IF NOT EXISTS email_notification_int
TYPE = email 
ENABLED = true
COMMENT = 'Email notification integration for pipeline health alerts';

SELECT SYSTEM$START_USER_EMAIL_VERIFICATION('ONKAR267');

CALL system$send_email(
'email_notification_int',
'omsajjanshetty@gmail.com, osajjanshetty88@gmail.com',
'Flowbridge Project - Snowflake',
'Testing Purpose'
);



CREATE OR REPLACE ALERT bronze_sch.pipeline_health_alert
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
and database_name = 'FLOWBRIDGE_DEV_DB'                              
and completed_time > dateadd(minute,-5,current_timestamp())          

union all

select 1 from table(information_schema.dynamic_table_refresh_history(
error_only => true                                                   
))
where schema_name = 'GOLD_SCH'
and database_name = 'FLOWBRIDGE_DEV_DB'                              
and state = 'FAILED'
and refresh_end_time > dateadd(minute,-5,current_timestamp())         

))
then call system$send_email(
'email_notification_int',
'osajjanshetty88@gmail.com',
'Pipeline Alert! - Flowbridge Project!',
'Something went wrong in the pipeline. Check the Bronze, Silver and Gold layers in Snowsight (Task History, Copy History, Dynamic Tables).'
);

ALTER ALERT bronze_sch.pipeline_health_alert RESUME;                

SELECT * FROM TABLE(information_schema.alert_history(
scheduled_time_range_start => dateadd(hour,-1,current_timestamp())
))
order by scheduled_time desc
limit 10;





