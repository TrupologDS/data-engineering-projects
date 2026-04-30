select
  settlement_year,
  settlement_month,
  count(*)                   as rows_cnt,
  count(distinct courier_id) as uniq_couriers
from cdm.dm_courier_ledger
group by settlement_year, settlement_month
order by settlement_year desc, settlement_month desc;

select
  min(orders_total_sum)      as min_sum,
  min(order_processing_fee)  as min_fee,
  min(courier_order_sum)     as min_pay,
  min(courier_tips_sum)      as min_tips,
  min(courier_reward_sum)    as min_reward
from cdm.dm_courier_ledger;

with p as (
  select max(make_date(settlement_year, settlement_month, 1)) as from_dt
  from cdm.dm_courier_ledger
),
p2 as (select from_dt, from_dt + interval '1 month' as to_dt from p)
select
  (select sum(orders_count) from cdm.dm_courier_ledger cl join p on true) as ledger_orders,
  (select count(distinct fd.order_id)
     from dds.fct_deliveries fd join p2 on fd.order_ts >= p2.from_dt and fd.order_ts < p2.to_dt) as dds_orders;

select count(*) as bad_fee_rows
from cdm.dm_courier_ledger
where abs(order_processing_fee - round(orders_total_sum * 0.25, 2)) > 0.01;

select count(*) as bad_reward_rows
from cdm.dm_courier_ledger
where abs(courier_reward_sum - (courier_order_sum + round(courier_tips_sum * 0.95, 2))) > 0.01;
