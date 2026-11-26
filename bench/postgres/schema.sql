drop table if exists account, request, seat;

create table account (
    id      bigint primary key,
    balance bigint not null check (balance >= 0)
);
-- Row 1 is the hot account; rows 100..115 are one balance split in 16.
insert into account select 1, 1000000000000;
insert into account select g, 1000000000000 from generate_series(100, 115) g;

-- One row per accepted request: a repeated ID fails the whole statement.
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
