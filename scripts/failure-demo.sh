#!/usr/bin/env bash
set -euo pipefail

producer=${PRODUCER_URL:-http://127.0.0.1:18080}
east=${EAST_URL:-http://127.0.0.1:18090}

curl -fsS -X PUT -H 'Content-Type: application/json' --data '{"projection-failure":true}' "$east/v1/faults"
curl -fsS -X POST -H 'Content-Type: application/json' --data '{"uid":"billing-uid","namespace":"default","name":"billing","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"billing-1","host":"fixture-east","instance_generation":1}]}' "$producer/v1/services"
curl -fsS -X POST -H 'Content-Type: application/json' --data '{"peers":["consumer-east"]}' "$producer/v1/exports/billing-uid"
curl -fsS -X POST -H 'Content-Type: application/json' --data '{}' "$producer/v1/exchange/sync/consumer-east"
curl -fsS "$producer/v1/outbox/consumer-east"
curl -fsS -X PUT -H 'Content-Type: application/json' --data '{}' "$east/v1/faults"
curl -fsS -X POST -H 'Content-Type: application/json' --data '{}' "$east/v1/reconcile"
curl -fsS -X POST -H 'Content-Type: application/json' --data '{}' "$producer/v1/exchange/sync/consumer-east"
curl -fsS "$east/v1/imports/default/billing"
