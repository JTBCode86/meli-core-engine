#!/usr/bin/env bash
set -euo pipefail

network="melicore-alert-test-$$"
receiver=""
manager=""
prometheus=""
target=""
cleanup() {
  if [ -n "$prometheus" ]; then docker rm -f "$prometheus" >/dev/null; fi
  if [ -n "$target" ]; then docker rm -f "$target" >/dev/null; fi
  if [ -n "$manager" ]; then docker rm -f "$manager" >/dev/null; fi
  if [ -n "$receiver" ]; then docker rm -f "$receiver" >/dev/null; fi
  docker network rm "$network" >/dev/null
}
docker network create "$network" >/dev/null
trap cleanup EXIT

receiver=$(docker run -d --network "$network" --network-alias alert-receiver \
  -v "$PWD/observability/alert-receiver.js:/app/receiver.js:ro" \
  node:22-alpine node /app/receiver.js)
manager=$(docker run -d --network "$network" --network-alias alertmanager \
  -v "$PWD/observability/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro" \
  prom/alertmanager:v0.27.0 --config.file=/etc/alertmanager/alertmanager.yml)
prometheus=$(docker run -d --network "$network" \
  -v "$PWD/observability/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
  -v "$PWD/observability/alerts.yml:/etc/prometheus/alerts.yml:ro" \
  prom/prometheus:v2.53.0 --config.file=/etc/prometheus/prometheus.yml)

ready=false
for _ in $(seq 1 30); do
  if docker exec "$receiver" node -e 'fetch("http://alertmanager:9093/-/ready").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'; then
    ready=true
    break
  fi
  sleep 1
done
if [ "$ready" != true ]; then docker logs "$manager"; exit 1; fi

wait_for_log() {
  for _ in $(seq 1 150); do
    if docker logs "$receiver" 2>&1 | grep -q "\"name\":\"CheckoutTargetDown\",\"status\":\"$1\""; then return 0; fi
    sleep 1
  done
  docker logs "$prometheus"
  docker logs "$manager"
  docker logs "$receiver"
  return 1
}
wait_for_log firing
target=$(docker run -d --network "$network" --network-alias checkout-engine \
  node:22-alpine node -e 'require("http").createServer((req,res)=>{res.writeHead(200,{"Content-Type":"text/plain; version=0.0.4"});res.end("melicore_outbox_pending 0\n");}).listen(8080,"0.0.0.0")')
wait_for_log resolved
echo "Prometheus and Alertmanager delivered firing and resolved notifications."
