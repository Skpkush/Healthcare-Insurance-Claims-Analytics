{% for split in ['train', 'test'] %}
    select
        {{ stg_claim_columns() }}
        cast({{ clean_text('admissiondt') }} as date) as admission_date,
        cast({{ clean_text('dischargedt') }} as date) as discharge_date,
        {{ clean_code('diagnosisgroupcode') }} as diagnosis_group_code,
        '{{ split }}' as dataset_split
    from {{ source('kaggle', split ~ '_inpatient') }}
    {% if not loop.last %}union all{% endif %}
{% endfor %}
