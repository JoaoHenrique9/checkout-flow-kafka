#!/bin/sh
# Cria os topicos de forma explicita (auto-create esta desligado no broker, de proposito:
# um typo em nome de topico deve falhar, nao criar um topico novo em silencio).
set -e

KT=/opt/kafka/bin/kafka-topics.sh
BS=kafka:9092

# Topicos de dominio: 3 particoes. A chave de todas as mensagens e o orderId.
for t in order.created inventory.reserved inventory.failed inventory.released \
         payment.approved payment.failed order.confirmed order.cancelled; do
  $KT --bootstrap-server $BS --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done

# Saidas do Kafka Streams
for t in analytics.sales-per-minute analytics.confirmation-latency; do
  $KT --bootstrap-server $BS --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done

echo "Topicos criados:"
$KT --bootstrap-server $BS --list
