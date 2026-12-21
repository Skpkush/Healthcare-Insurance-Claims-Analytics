select
    provider_id,
    is_flagged
from {{ ref('stg_kaggle__providers') }}
where dataset_split = 'train'
