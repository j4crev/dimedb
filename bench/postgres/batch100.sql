-- 100 debits gathered by the application and applied together. All or nothing:
-- a shortfall or a repeated ID needs a slower path. The time measured leaves
-- out the wait to fill the batch.
\set r random(1, 90000000000000000)
with d as (
    update account set balance = balance - 100 where id = 1 and balance >= 100 returning balance
)
insert into request (id, account, amount, reply)
select :r::bigint * 100 + g, 1, 1, d.balance + 100 - g from d, generate_series(0, 99) g;
