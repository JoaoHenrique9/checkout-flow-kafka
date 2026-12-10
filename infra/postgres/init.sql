-- Banco unico do checkout: um Postgres, um schema por servico (orders e inventory).
-- Executado uma vez, na criacao do volume pgdata.

create schema orders;
set search_path to orders;

create table orders (
    id            uuid primary key,
    customer_id   text        not null,
    total_cents   bigint      not null,
    status        text        not null,   -- PENDING | CONFIRMED | CANCELLED
    reason        text,
    created_at    timestamptz not null default now()
);

create table order_items (
    id               bigserial primary key,
    order_id         uuid   not null references orders (id),
    sku              text   not null,
    quantity         int    not null,
    unit_price_cents bigint not null
);

-- Tabela outbox lida pelo Debezium (EventRouter). Uma linha = um evento a publicar.
create table outbox (
    id             uuid primary key,
    aggregate_type text        not null,
    aggregate_id   text        not null,   -- vira a chave da mensagem no Kafka
    type           text        not null,
    topic          text        not null,   -- topico de destino
    payload        bytea       not null,   -- Avro no formato Confluent
    traceparent    text,                   -- TEL-02: W3C traceparent do span que gravou o evento (vira header Kafka)
    created_at     timestamptz not null default now()
);

-- Idempotencia do POST /orders. A chave vem do header Idempotency-Key (enviado pelo cliente).
-- A PK garante que so uma requisicao com a mesma chave cria o pedido; as demais recebem o order_id original.
create table idempotency_keys (
    key           text        primary key,
    request_hash  text        not null,   -- SHA-256 do payload: mesma chave + payload diferente = 422
    order_id      uuid        not null references orders (id) deferrable initially deferred,  -- checada no commit: a chave e gravada antes do pedido
    created_at    timestamptz not null default now()
);

create index idempotency_keys_created_at_idx on idempotency_keys (created_at);

create schema inventory;
set search_path to inventory;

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
    traceparent    text,                   -- TEL-02: W3C traceparent (vira header Kafka)
    created_at     timestamptz not null default now()
);

insert into stock (sku, available) values
    ('SKU-001', 100),
    ('SKU-002', 100),
    ('SKU-003', 100),
    ('SKU-004', 100),
    ('SKU-005', 100),
    ('SKU-RARE', 2);   -- use para provocar falha de estoque
