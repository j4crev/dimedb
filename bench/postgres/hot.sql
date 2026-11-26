-- One round trip, one transaction: check, debit and record the request.
\set r random(1, 9000000000000000000)
with d as (
    update account set balance = balance - 1 where id = 1 and balance >= 1 returning balance
)
insert into request (id, account, amount, reply) select :r, 1, 1, balance from d;
