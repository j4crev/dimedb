-- One request / autocommitted statement, always the same two accounts.
-- IDs are disjoint across clients; the warm-up uses negative IDs.
\set seq :seq + :stride
\set id :phase * (:seq + :client_id)
with accepted as (
    insert into transfer (id, source, destination, amount) values (:id, 1, 2, 1)
    on conflict (id) do nothing returning source, destination, amount
), debited as (
    update account a set balance = a.balance - t.amount from accepted t
    where a.id = t.source returning t.destination, t.amount
)
update account a set balance = a.balance + d.amount from debited d
where a.id = d.destination;
