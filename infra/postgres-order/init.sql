-- Banco do order-service. Executado uma vez, na criacao do container.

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
    created_at     timestamptz not null default now()
);
