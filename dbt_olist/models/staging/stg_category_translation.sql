select distinct * from {{ source('bronze', 'category_translation') }}
