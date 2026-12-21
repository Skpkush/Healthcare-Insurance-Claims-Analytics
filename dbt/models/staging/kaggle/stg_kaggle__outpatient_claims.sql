{% for split in ['train', 'test'] %}
    select
        {{ stg_claim_columns() }}
        '{{ split }}' as dataset_split
    from {{ source('kaggle', split ~ '_outpatient') }}
    {% if not loop.last %}union all{% endif %}
{% endfor %}
