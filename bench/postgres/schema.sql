drop table if exists transfer, account, request, seat;

create table account (
    id      bigint primary key,
    balance bigint not null check (balance >= 0)
);
-- Every hot transfer moves one unit from account 1 to account 2.
insert into account values (1, :start), (2, :start);
create table transfer (
    id          bigint primary key,
    source      bigint not null references account,
    destination bigint not null references account check (source <> destination),
    amount      bigint not null check (amount > 0)
);

-- Receipts for the separate seat rush.
create table request (
    id      bigint primary key,
    account bigint not null,
    amount  bigint not null,
    reply   bigint not null
);

create table seat (
    id    int primary key,
    buyer bigint,
    until timestamptz
);
create index on seat (buyer);
insert into seat (id) select generate_series(0, 499);

vacuum analyze;
