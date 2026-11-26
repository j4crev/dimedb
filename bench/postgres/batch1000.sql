-- As batch100.sql, with 1000 debits.
\set r random(1, 9000000000000000)
with d as (
    update account set balance = balance - 1000 where id = 1 and balance >= 1000 returning balance
)
insert into request (id, account, amount, reply)
select :r::bigint * 1000 + g, 1, 1, d.balance + 1000 - g from d, generate_series(0, 999) g;
