#!/bin/sh
# Registra (ou atualiza) os conectores Debezium. PUT em /config e idempotente.
set -e

until curl -sf http://connect:8083/connectors >/dev/null; do
  echo "aguardando o Kafka Connect..."
  sleep 3
done

for f in /connectors/*.json; do
  name=$(basename "$f" .json)
  echo "registrando conector $name"
  curl -sf -X PUT -H "Content-Type: application/json" --data @"$f" \
    "http://connect:8083/connectors/$name/config"
  echo
done

echo "conectores registrados"
