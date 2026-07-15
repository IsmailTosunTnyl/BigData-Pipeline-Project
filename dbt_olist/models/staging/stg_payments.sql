select distinct * from {{ source('bronze', 'payments') }}
