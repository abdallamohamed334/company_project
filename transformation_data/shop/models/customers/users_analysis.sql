-- users_analysis.sql
with base_data as (
    select
        user_id,
        name,
        birthdate,
        city,
        country,
        email,
        gender,
        is_active,
        loyalty_points,
        phone,
        preferred_language,
        registered_at,
        age,
        -- تحويل birthdate إلى تاريخ ثم حساب العمر
        EXTRACT(YEAR FROM age(TO_DATE(birthdate, 'YYYY-MM-DD'))) as calculated_age
    from 
        {{ source('public', 'customers') }}  -- تأكد من أن المصدر معرف بشكل صحيح في DBT
)

select
    user_id,
    name,
    birthdate,
    city,
    country,
    email,
    gender,
    is_active,
    loyalty_points,
    phone,
    preferred_language,
    registered_at,
    age,
    calculated_age,
    case
        when calculated_age < 18 then 'Underage'
        when calculated_age >= 18 and calculated_age <= 30 then 'Young Adult'
        when calculated_age > 30 and calculated_age <= 60 then 'Adult'
        when calculated_age > 60 then 'Senior'
        else 'Unknown'
    end as age_group,
    case
        when is_active = true then 'Active'
        when is_active = false then 'Inactive'
        else 'Unknown'
    end as status
from
    base_data
