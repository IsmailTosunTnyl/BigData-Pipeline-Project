-- Silver: reviews, DEDUPLICATED to one row per order.
--
-- The raw data has two quality problems (measured in the Phase 2 study):
--   1. the same review_id can be attached to several orders,
--   2. an order can have several reviews (re-reviews after a survey resend).
-- For analytics we want the customer's final verdict on an order, so we keep
-- the most recent review per order (latest answer, then creation timestamp).

with ranked as (
    select
        review_id,
        order_id,
        review_score,
        review_comment_title,
        review_comment_message,
        review_creation_date,
        review_answer_timestamp,
        row_number() over (
            partition by order_id
            order by review_answer_timestamp desc nulls last,
                     review_creation_date desc nulls last
        ) as rn
    from {{ source('raw', 'order_reviews') }}
    where order_id is not null
)

select
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp
from ranked
where rn = 1
