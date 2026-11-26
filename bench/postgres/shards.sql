-- The balance split over 16 rows. Cheaper to contend for, but a debit can be
-- refused while other rows still have funds, unless it goes on to try them.
\set r random(1, 9000000000000000000)
\set a random(100, 115)
with d as (
    update account set balance = balance - 1 where id = :a and balance >= 1 returning balance
)
insert into request (id, account, amount, reply) select :r, :a, 1, balance from d;
