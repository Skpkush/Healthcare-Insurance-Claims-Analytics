with

train as (

    select
        {{ clean_text('provider') }} as provider_id,
        case {{ clean_text('potentialfraud') }}
            when 'Yes' then true
            when 'No' then false
        end as is_flagged,
        'train' as dataset_split
    from {{ source('kaggle', 'train_providers') }}

),

test as (

    select
        {{ clean_text('provider') }} as provider_id,
        cast(null as boolean) as is_flagged,
        'test' as dataset_split
    from {{ source('kaggle', 'test_providers') }}

)

select * from train
union all
select * from test
