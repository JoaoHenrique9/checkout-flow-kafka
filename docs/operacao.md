# Operação do ambiente local

Guia para subir a stack, ver as métricas e entender os alertas. Projeto de estudo: senhas e portas expostas são intencionais.

## Subir a stack

```powershell
docker compose up -d --build
```

Perfis (`COMPOSE_PROFILES` no `.env`):

- `full` (padrão): tudo, inclusive Kafka UI, analytics-service e a observabilidade (Prometheus, Grafana, kafka-exporter).
- `light`: sem Kafka UI, analytics-service e observabilidade. Use em máquinas com pouca memória.

### Banco já existente

O `init.sql` do Postgres roda só na criação do volume. Há um único banco, `checkout`, com um schema por serviço (`orders` e `inventory`). Se a stack já existia com a versão anterior (dois bancos), recrie o ambiente com `docker compose down -v` e `docker compose up -d --build`. Isso apaga os dados locais de demo. Para migrar sem apagar dados, é preciso recriar os schemas à mão. O `init.sql` falha se os schemas já existem, então aplique só os trechos que faltam (a tabela `idempotency_keys` é o trecho novo mais recente) e troque o conector pelo `checkout-outbox.json`.

## Endereços

| Componente | URL | Observação |
|---|---|---|
| order-service | http://localhost:8081 | `POST /orders` exige `Idempotency-Key` |
| inventory-service | http://localhost:8082 | |
| payment-service | http://localhost:8083 | |
| notification-service | http://localhost:8084 | |
| analytics-service | http://localhost:8085 | |
| Prometheus | http://localhost:9090 | alertas em **Alerts** |
| Grafana | http://localhost:3001 | usuário `admin`, senha `admin`; dashboard "checkout-flow-kafka: visao minima" |
| kafka-exporter | http://localhost:9308/metrics | lag e throughput do Kafka |

A porta do Grafana no host é 3001 porque 3000 costuma estar ocupada no Windows. Dentro da rede Docker ele continua na 3000.

## Logs

Os serviços escrevem logs em JSON (formato ECS, nativo do Spring Boot). Cada linha tem `@timestamp`, `log.level`, `log.logger`, `service.name` e a mensagem. Exemplo para filtrar erros:

```powershell
docker logs checkout-flow-kafka-order-service-1 2>&1 | Select-String '"log.level":"ERROR"'
```

Os logs de requisição repetida mostram `Requisicao repetida (Idempotency-Key ...)`.

## Métricas e dashboard

O dashboard tem 6 painéis:

1. **Servicos no ar**: quantos dos 5 serviços respondem ao scrape do Prometheus.
2. **Throughput Kafka**: mensagens por segundo por tópico (offset do líder).
3. **Consumer lag por grupo e tópico**: diferença entre o fim do log e o offset consumido. Ver a seção de marcador transacional abaixo.
4. **Erros 5xx por serviço**.
5. **Latência p95 por endpoint**.
6. **Requisições por segundo por serviço**.

## Alertas

Definidos em `infra/prometheus/alerts.yml`:

| Alerta | Condição | Quando dispara |
|---|---|---|
| ConsumerLagAlto | lag > 10 por grupo e tópico | backlog real por 5 minutos |
| ErrosHttp5xx | mais de 0,1 erro 5xx/s por serviço | falha persistente de um endpoint |
| LatenciaP95Alta | p95 > 1 s | endpoint lento por 10 minutos |
| ServicoFora | `up == 0` por 1 minuto | serviço não responde ao scrape |

## Lag de marcador transacional (B-01)

O `payment-service` publica em `payment.failed` com produtor transacional (EOS). Cada transação gravada no log ocupa um offset extra, o **marcador de controle**, que o consumidor nunca recebe. Consequência: o grupo `inventory-service` fica com **lag 1** em `payment.failed` partição 0 mesmo sem mensagem pendente.

Verificado no ambiente:

```text
payment.failed p0: LOG-END 2, CURRENT 1, LAG 1
offset 0: a mensagem real (consumida)
offset 1: marcador de transação (nunca entregue)
```

Como interpretar:

- Lag de **1** persistente em `payment.failed` com `CURRENT` igual a `LOG-END - 1` é o marcador. Não há mensagem perdida nem atrasada.
- Ele some quando o próximo evento chega ao tópico e é consumido.
- Lag **maior** que 1, ou que cresce com o tempo, é backlog real: investigar.

Por isso o alerta `ConsumerLagAlto` usa limiar 10 com `for: 5m`. Um marcador isolado não dispara o alerta.

Para confirmar que um lag é marcador, compare os offsets:

```powershell
docker exec checkout-flow-kafka-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic payment.failed
docker exec checkout-flow-kafka-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic payment.failed --from-beginning --isolation-level read_committed --timeout-ms 6000
```

Se o `read_committed` retorna menos mensagens que o `LOG-END` indica, a diferença são marcadores.

## Idempotência de POST /orders

- `Idempotency-Key` é obrigatório. Sem ele, a resposta é 400.
- Mesma chave e mesmo payload: devolve o mesmo `orderId` (202), sem novo pedido, reserva ou evento.
- Mesma chave e payload diferente: 422.
- As chaves são apagadas após 24 horas (job `IdempotencyKeyCleanup`, a cada hora).
