-- orders_analysis.sql
with base_data as (
    select
        order_id,
        user_id,
        restaurant_id,
        status,
        created_at,
        delivered_at,
        currency,
        payment_method,
        delivery_address,
        -- التعامل مع عمود notes إذا كانت فارغة أو null
        COALESCE(NULLIF(notes, ''), 'No Notes') as notes,  -- استبدال القيم الفارغة أو null بـ 'No Notes'
        amount,  -- المبلغ
        -- تحويل الحقول إلى timestamp إذا كانت من نوع نص
        CAST(created_at AS timestamp) as created_at_ts,
        CAST(delivered_at AS timestamp) as delivered_at_ts, 
        -- حساب الفارق بين وقت الإنشاء ووقت التسليم بالثواني
        EXTRACT(EPOCH FROM (CAST(delivered_at AS timestamp) - CAST(created_at AS timestamp))) as delivery_time_seconds
    from
        {{ source('public', 'orders') }}  -- تأكد من أن المصدر معرف بشكل صحيح في DBT
)

select
    order_id,
    user_id,
    restaurant_id,
    status,
    created_at_ts,   
    delivered_at_ts, 
    currency,
    payment_method,
    delivery_address,
    notes,  -- الآن notes تحتوي على قيمة بديلة إذا كانت فارغة
    delivery_time_seconds,
    amount,
    -- تصنيف حالة الطلب
    case
        when status = 'DELIVERED' then 'Completed'
        when status = 'PENDING' then 'Pending'
        when status = 'CANCELLED' then 'Cancelled'
        else 'Unknown Status'
    end as order_status,
    -- تحويل العملة الى EGP (أو أي حسابات خاصة بالعملة)
    case
        when currency = 'EGP' then amount  -- إذا كانت العملة EGP، لا تغيير
        when currency = 'USD' then amount * 15.7  -- مثال على تحويل العملات
        else amount
    end as total_amount_in_egp
from
    base_data
