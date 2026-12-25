USE ROLE SYSADMIN;
USE WAREHOUSE flowbridge_analytics_wh;
USE DATABASE  flowbridge_dev_db;
USE SCHEMA serving_sch;

CREATE OR REPLACE SECURE VIEW serving_sch.vw_order_fulfillment
COMMENT = 'Secure view for Gold_sch.agg_order_fulfillment'
as
select 
customer_region,
customer_segment, 
total_orders,
delivered_orders,
pending_orders,
cancelled_orders,
in_transit_orders,
fulfillment_rate_pct,
total_revenue,
avg_order_value,
paid_orders,
payment_pending_orders,
overdue_orders
from gold_sch.agg_order_fulfillment;



create or replace secure view serving_sch.vw_supplier_performance
comment = 'Secure view for Gold_sch.Agg_supplier_performance'
as 
select 
supplier_id,
supplier_name,
supplier_country,
total_orders,
avg_performance_score,
avg_lead_time_days,
total_revenue,
avg_order_value,
on_time_orders,
delayed_orders,
on_time_rate_pct,
avg_delay_days
from gold_sch.agg_supplier_performance;


create or replace secure view serving_sch.vw_inventory_turnover
comment = 'Secure view for gold_sch.agg_inventory_turnover'
as
select
warehouse_id,
warehouse_location,
category,
total_orders,
total_quantity_ordered,
avg_inventory_level,
min_inventory_level,
max_inventory_level,
total_revenue,
inventory_turnover_ratio
from gold_sch.agg_inventory_turnover;

create or replace secure view serving_sch.vw_shipment_delays
comment = 'Secure view for gold_sch.agg_shipment_delays'
as 
select 
carrier,
customer_region,
total_shipments,
on_time_shipments,
delayed_shipments,
on_time_rate_pct,
avg_delay_days,
max_delay_days,
total_revenue,
from gold_sch.agg_shipment_delays;