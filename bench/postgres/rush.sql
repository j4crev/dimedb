-- Hold a random seat for a new buyer, if it is free and they have under four.
\set r random(1, 9000000000000000000)
\set s random(0, 499)
\set b random(1, 9000000000000000000)
with held as (
    update seat set buyer = :b, until = now() + interval '10 minutes'
    where id = :s
      and (buyer is null or until <= now())
      and (select count(*) from seat where buyer = :b and until > now()) < 4
    returning id
)
insert into request (id, account, amount, reply) select :r, id, 0, 0 from held;
