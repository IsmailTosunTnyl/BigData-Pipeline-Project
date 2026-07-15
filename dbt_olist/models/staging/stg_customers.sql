select distinct * from {{ source('bronze', 'customers') }}
