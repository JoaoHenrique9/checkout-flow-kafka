-- Banco do inventory-service. Executado uma vez, na criacao do container.

create table stock (
    sku       text primary key,
    available int not null check (available >= 0)
);

create table reservation (
    order_id text primary key,       -- a PK garante a idempotencia da reserva
    status   text not null,          -- PENDING | RESERVED | FAILED | RELEASED
    created_at timestamptz not null default now()
);

create table reservation_item (
    order_id text not null references reservation (order_id),
    sku      text not null,
    quantity int  not null,
    primary key (order_id, sku)
);

create table outbox (
    id             uuid primary key,
    aggregate_type text        not null,
    aggregate_id   text        not null,
    type           text        not null,
    topic          text        not null,
    payload        bytea       not null,
    created_at     timestamptz not null default now()
);

insert into stock (sku, available) values
    ('SKU-001', 100),
    ('SKU-002', 100),
    ('SKU-003', 100),
    ('SKU-004', 100),
    ('SKU-005', 100),
    ('SKU-RARE', 2);   -- use para provocar falha de estoque
