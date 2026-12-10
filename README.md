# checkout-flow-kafka

E-commerce em microsserviços, orientado a eventos, construído para praticar e demonstrar Kafka em nível sênior: saga, outbox, exactly-once, retry não bloqueante com DLT, evolução de schema e Kafka Streams. Tudo sobe com um único comando.

**Stack:** Java 25, Spring Boot 3.5, Spring Kafka, Kafka (KRaft), Schema Registry (Avro), Debezium, PostgreSQL, Kafka Streams.

## Subir

Pré-requisito: Docker (com Compose v2). O Maven roda dentro do build das imagens.

```bash
docker compose up --build
```

A primeira subida baixa imagens e dependências e leva alguns minutos. Máquina com pouca memória? Suba sem o Kafka UI e o analytics:

```bash
COMPOSE_PROFILES=light docker compose up --build     # PowerShell: $env:COMPOSE_PROFILES="light"; docker compose up --build
```

| O quê | Onde |
|---|---|
| order-service | http://localhost:8081 |
| inventory-service | http://localhost:8082 |
| payment-service | http://localhost:8083 |
| notification-service | http://localhost:8084 |
| analytics-service | http://localhost:8085 |
| Kafka UI (tópicos, schemas, conectores) | http://localhost:8080 |
| Schema Registry | http://localhost:8090 |
| Kafka Connect (Debezium) | http://localhost:8088 |
| Postgres `checkout` (schemas `orders` e `inventory`) | localhost:5433, usuário `postgres`/`postgres` |
| Prometheus (métricas e alertas) | http://localhost:9090 |
| Grafana (dashboard, usuário `admin`/`admin`) | http://localhost:3001 |

O Prometheus, o Grafana e o kafka-exporter ficam no perfil `full`. Como operar, o que cada painel e alerta significa e o lag de marcador transacional estão em [`docs/operacao.md`](docs/operacao.md).

As requisições de demo estão em [`requests.http`](requests.http) (extensão REST Client do VS Code ou HTTP Client do IntelliJ).

**`POST /orders` exige o header `Idempotency-Key`.** Repetir a mesma chave com o mesmo corpo devolve o mesmo `orderId` (sem novo pedido, reserva ou evento); a mesma chave com outro corpo devolve 422. Sem o header, a resposta é 400. As chaves expiram após 24 horas.

## Arquitetura

```
POST /orders ─▶ order ──order.created──▶ inventory
                 ▲                          │ inventory.reserved / inventory.failed
                 │                          ▼
   order.confirmed / order.cancelled ◀── payment (gateway simulado)
                 │                          │ payment.failed
                 │                          ▼
                 │                      inventory (devolve estoque)
                 ├──▶ notification (idempotente, retry topics + DLT)
                 └──▶ analytics (Kafka Streams: vendas por janela, latência de confirmação)
```

É uma **saga coreografada**: ninguém orquestra. Cada serviço reage a eventos e publica o próximo.

- **Caminho feliz:** pedido criado, estoque reservado, pagamento aprovado, pedido confirmado.
- **Falta de estoque:** `inventory.failed`, o pedido é cancelado.
- **Pagamento recusado:** `payment.failed`, o pedido é cancelado **e** o estoque é devolvido (compensação).

| Tópico | Produtor | Consumidores |
|---|---|---|
| `order.created` | order (outbox) | inventory, analytics |
| `inventory.reserved` | inventory (outbox) | payment |
| `inventory.failed` | inventory (outbox) | order |
| `inventory.released` | inventory (outbox) | ninguém ainda (fica como trilha de auditoria) |
| `payment.approved` / `payment.failed` | payment (transacional) | order (e inventory, para `payment.failed`) |
| `order.confirmed` | order (outbox) | notification, analytics |
| `order.cancelled` | order (outbox) | notification |
| `analytics.*` | analytics | consulta/inspeção |

Todas as mensagens usam o `orderId` como **chave**: os eventos de um mesmo pedido caem na mesma partição e são processados em ordem.

## O que cada serviço demonstra

| Serviço | Conceito | Onde olhar |
|---|---|---|
| order | Transactional Outbox, transições de estado idempotentes | `OrderService`, `infra/postgres/init.sql` (schema `orders`) |
| inventory | Idempotência por PK, lock ordenado contra deadlock, compensação | `InventoryService` |
| payment | Exactly-once Kafka→Kafka (consume-process-produce transacional, `read_committed`) | `PaymentListener`, `application.yml` |
| notification | Retry não bloqueante com backoff exponencial e DLT, consumidor idempotente | `OrderConfirmedListener`, `NotificationSender` |
| analytics | Kafka Streams: janela tumbling, join stream-stream, interactive queries, EOS | `SalesTopology`, `SalesController` |
| infra | Debezium + EventRouter, Avro + Schema Registry, KRaft, auto-create desligado | `infra/`, `docker-compose.yml` |

## Cenários para explorar

Rode cada um e observe pelo Kafka UI e pelos logs (`docker compose logs -f order-service`).

1. **Caminho feliz.** Crie um pedido e consulte `GET /orders/{id}`: `PENDING`, e logo depois `CONFIRMED`. Veja o estoque cair em `GET :8082/stock`.
2. **Falta de estoque.** `SKU-RARE` tem 2 unidades. Peça 3: o pedido termina `CANCELLED` com motivo `ESTOQUE`.
3. **Compensação.** Pedido acima de R$ 10.000: o pagamento recusa, o pedido é cancelado e o estoque **volta** (confira `/stock` antes e depois).
4. **Retry e DLT.** Use `customerId` começando com `boom`. A notificação falha, vai para `order.confirmed-retry-0`, `-1`, `-2` (atrasos de 2s, 4s, 8s) e termina em `order.confirmed-dlt`. Durante isso, outras notificações continuam fluindo.
5. **Caos no pagamento.** `POST :8083/chaos` com `{"latencyMs":3000,"failureRate":0.3}`. Crie vários pedidos e observe o **lag** do grupo `payment-service` no Kafka UI e a mistura de confirmados e cancelados.
6. **Queda de serviço.** `docker compose stop payment-service`, crie pedidos (ficam `PENDING`, o lag cresce), `docker compose start payment-service`: ele consome o acumulado e a saga termina sozinha.
7. **Outbox na prática.** Pare o Kafka (`docker compose stop kafka`) e crie um pedido: a API responde `202` mesmo assim, porque só grava no banco. Ao religar, o Debezium entrega o evento. Isso é o que o outbox compra.
8. **Idempotência.** Reinicie o `order-service` no meio de uma carga: mensagens reentregues não geram eventos duplicados (veja `Confirmacao ignorada` nos logs).
9. **Analytics.** `GET :8085/analytics/sales-per-minute` mostra receita e quantidade por janela de 1 minuto; o tópico `analytics.confirmation-latency` traz o tempo entre criação e confirmação de cada pedido.

## Decisões e trade-offs

| Decisão | Por quê | O que se abre mão |
|---|---|---|
| Saga coreografada | Sem ponto central, serviços desacoplados | Fluxo espalhado em vários serviços; difícil de enxergar de ponta a ponta (a observabilidade do projeto 2 ajuda). Um orquestrador seria melhor com muitos passos |
| Outbox com Debezium (CDC), sem polling | Latência baixa, sem consulta repetida ao banco, sem perder ordem de commit | Mais peças de infra (Connect, replication slot, `wal_level=logical`) |
| Payload da outbox já em Avro (formato Confluent) | O mesmo contrato e o mesmo deserializer valem para quem consome | O Debezium só repassa bytes (`ByteArrayConverter`); o schema é registrado pelo serviço, não pelo Connect |
| Avro + Schema Registry | Contrato explícito, evolução com compatibilidade, mensagens compactas | Dependência de um serviço a mais e do formato Confluent |
| Um tópico por tipo de evento | Schemas simples (um por tópico), consumidores assinam só o que precisam | Sem ordem global entre tópicos; a saga tolera isso porque cada transição é idempotente e guardada por estado |
| EOS só no payment e no Streams | Mostra a técnica onde ela é viável (Kafka→Kafka) | Order e inventory tocam o banco, que está fora da transação do Kafka; ali a garantia vem de at-least-once + idempotência + outbox |
| Retry em tópicos separados | Não bloqueia a partição durante o backoff | A ordem por chave não vale durante o retry |
| Dinheiro em centavos (`long`) | Nunca usar ponto flutuante com valores monetários | Conversão na borda da API |
| Auto-create de tópicos desligado | Typo em nome de tópico falha em vez de criar um novo em silêncio | Exige o passo `kafka-init` |

## Perguntas de entrevista que este projeto ajuda a responder

- Como garantir que gravar no banco e publicar no Kafka aconteçam juntos? (dual write, outbox)
- Exactly-once existe? Onde ele vale e onde não vale? (`payment` versus `order`/`inventory`)
- Como lidar com mensagem duplicada? Mostre dois mecanismos. (`WHERE status = 'PENDING'` e PK em `reservation`)
- O que acontece quando um consumidor falha para sempre numa mensagem? (retry topics, DLT, e o custo na ordenação)
- Por que usar o `orderId` como chave? O que quebra se a chave mudar ou se aumentar o número de partições?
- Como evoluir um schema sem derrubar consumidores? (compatibilidade no Schema Registry)
- Saga coreografada ou orquestrada? Quando trocar?
- Como você diagnostica lag crescendo em um consumer group? (cenários 5 e 6)
- O que a janela do Streams faz com evento atrasado? (`ofSizeWithNoGrace`: descarta; o que mudaria com grace)

## Estrutura

```
events/             contratos Avro (uma classe Java gerada por schema)
outbox/             biblioteca: grava eventos Avro na tabela outbox, dentro da transação
order-service/      API de pedidos + participante da saga
inventory-service/  reserva e devolução de estoque
payment-service/    gateway simulado, transacional, com endpoint de caos
notification-service/ notificações com retry topics e DLT
analytics-service/  Kafka Streams
infra/              init dos bancos, criação de tópicos, conectores Debezium, Prometheus, alertas e Grafana
docs/               operação: subir a stack, métricas, alertas e lag de marcador transacional
```

## Limitações conhecidas e próximos passos

- **Mensagem corrompida (poison pill) no notification-service.** O `ErrorHandlingDeserializer` evita o loop, mas encaminhar bytes inválidos para a DLT exige um `KafkaTemplate<byte[], byte[]>` dedicado. Hoje a DLT cobre falhas de processamento, não de desserialização.
- **Limpeza da outbox.** As linhas ficam na tabela. Em produção: apagar na mesma transação do insert (o Debezium lê o WAL, então ainda captura) ou limpar por job.
- **Idempotência do notification em memória.** Some no restart. Em produção seria uma tabela ou cache persistente. (A criação de pedidos já é idempotente, com a tabela `idempotency_keys`.)
- **Sem autenticação nem TLS** no Kafka e nas APIs: é um ambiente de estudo.
- **Testes.** Há testes unitários da lógica pura. Faltam testes de integração com Testcontainers (Kafka, Postgres e Schema Registry).
- **Kubernetes.** Fora do escopo inicial, mas o projeto já está preparado: um Dockerfile, configuração por variáveis de ambiente e probes de liveness/readiness em `/actuator/health/**`. Próximo passo natural: Strimzi, Helm e HPA por lag.
- **Observabilidade.** Prometheus, Grafana, kafka-exporter e logs em JSON estão no repositório, com um dashboard mínimo e alertas básicos. Faltam traces distribuídos e alertas por SLO (o projeto 2, em repositório separado, cobre traces e SLO).

## Primeira execução: o que conferir

Este código foi escrito sem acesso ao Maven Central nem a um daemon Docker, então **ainda não foi compilado nem executado de ponta a ponta**. Na primeira subida, confira nesta ordem:

1. `docker compose up --build` compila tudo? (Java 25 com Spring Boot 3.5.x; se uma dependência reclamar da versão do Java, ajuste `java.version` no `pom.xml` raiz.)
2. Os conectores registraram? `curl localhost:8088/connectors` deve listar `checkout-outbox`.
3. Os schemas Avro foram registrados no primeiro pedido? `curl localhost:8090/subjects`.
4. Os cenários 1 a 3 funcionam de ponta a ponta?
