#!/usr/bin/env bash
set -euo pipefail

producer=${PRODUCER_URL:-http://127.0.0.1:18080}
east=${EAST_URL:-http://127.0.0.1:18090}
west=${WEST_URL:-http://127.0.0.1:18100}

json_put() { curl -fsS -X PUT -H 'Content-Type: application/json' --data "$3" "$1$2"; }
json_post() { curl -fsS -X POST -H 'Content-Type: application/json' --data "$3" "$1$2"; }

json_put "$producer" /v1/peers/consumer-east '{"base_url":"http://consumer-east:8080","priority":100}'
json_put "$producer" /v1/peers/consumer-west '{"base_url":"http://consumer-west:8080","priority":100}'
json_post "$producer" /v1/services '{"uid":"catalog-uid","namespace":"default","name":"catalog","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"catalog-east-1","host":"fixture-east","instance_generation":1}]}'
json_post "$producer" /v1/exports/catalog-uid '{"peers":["consumer-east","consumer-west"]}'
json_post "$producer" /v1/exchange/sync/consumer-east '{}'
json_post "$producer" /v1/exchange/sync/consumer-west '{}'
curl -fsS "$east/v1/imports/default/catalog"
curl -fsS "$west/v1/imports/default/catalog"
json_post "$east" /v1/imports/default/catalog/probe '{}'
json_post "$west" /v1/imports/default/catalog/probe '{}'
curl -fsS "$producer/v1/state"
curl -fsS "$east/v1/state"
curl -fsS "$west/v1/state"
