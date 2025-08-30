-- vehicles_analysis.sql
with base_data as (
    select
        order_id,
        battery_level,
        captain_id,
        current_status,
        vehicle_type,
        latest_ts,
        -- تصنيف حالة المركبة بناءً على حالة الـ current_status
        case
            when current_status = 'PICKED_UP' then 'Picked Up'
            when current_status = 'DELIVERED' then 'Delivered'
            when current_status = 'PENDING' then 'Pending'
            else 'Unknown'
        end as delivery_status,
        -- حساب ما إذا كانت البطارية في مستوى آمن (مثال: إذا كانت أعلى من 20%)
        case
            when battery_level >= 20 then 'Battery Safe'
            else 'Battery Low'
        end as battery_status
    from
        {{ source('public', 'tracking') }}  -- تأكد من أن المصدر معرف بشكل صحيح في DBT
)

select
    order_id,
    battery_level,
    captain_id,
    current_status,
    vehicle_type,
    latest_ts,
    delivery_status,
    battery_status
from
    base_data
