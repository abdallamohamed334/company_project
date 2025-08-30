-- payments_analysis.sql
with base_data as (
    select
        order_id,
        payment_id,
        amount,
        currency,
        gateway,
        method,
        status,
        timestamp,
        transaction_ref,
        -- تحويل المبلغ إذا كانت العملة غير EGP (على سبيل المثال، من USD إلى EGP)
        case
            when currency = 'EGP' then amount  -- لا تحويل إذا كانت العملة هي EGP
            when currency = 'USD' then amount * 15.7  -- افتراض تحويل USD إلى EGP
            else amount
        end as amount_in_egp
    from
        {{ source('public', 'payments') }}  -- تأكد من أن المصدر معرف بشكل صحيح في DBT
)

select
    order_id,
    payment_id,
    amount,
    currency,
    gateway,
    method,
    status,
    timestamp,
    transaction_ref,
    amount_in_egp,
    -- تصنيف حالة الدفع
    case
        when status = 'SUCCESS' then 'Payment Successful'
        when status = 'FAILED' then 'Payment Failed'
        when status = 'PENDING' then 'Payment Pending'
        else 'Unknown Status'
    end as payment_status
from
    base_data
