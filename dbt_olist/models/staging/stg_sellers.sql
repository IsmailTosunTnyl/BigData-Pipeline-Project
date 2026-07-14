select distinct * from {{ source('bronze', 'sellers') }}
