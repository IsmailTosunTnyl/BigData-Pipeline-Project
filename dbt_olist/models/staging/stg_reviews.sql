-- Aynı review_id birden çok kez tekrar edebiliyor (yeniden gönderim/güncelleme);
-- en güncel review_answer_timestamp'e sahip kaydı tutuyoruz.
select * exclude (rn) from (
    select *, row_number() over (
        partition by review_id
        order by review_answer_timestamp desc
    ) as rn
    from {{ source('bronze', 'reviews') }}
) where rn = 1
