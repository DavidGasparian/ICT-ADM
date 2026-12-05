#!/usr/bin/env bash
set -euo pipefail

output="${1:-data/app-logs.ndjson}"
mkdir -p "$(dirname "$output")"
: > "$output"

levels=(INFO INFO INFO WARN ERROR)
services=(api-gateway auth-service orders-service payments-service inventory-service)
messages=(
  "request completed successfully"
  "user session refreshed"
  "database query completed"
  "slow downstream response detected"
  "database timeout while processing request"
  "payment provider rejected request"
  "inventory cache miss"
  "retrying message delivery"
)

now_epoch=$(date -u +%s)
for i in $(seq 1 40); do
  offset=$(( (40 - i) * 1800 ))
  event_epoch=$((now_epoch - offset))
  if date -u -r 0 +%Y >/dev/null 2>&1; then
    ts=$(date -u -r "$event_epoch" +%Y-%m-%dT%H:%M:%SZ)
  else
    ts=$(date -u -d "@$event_epoch" +%Y-%m-%dT%H:%M:%SZ)
  fi
  level=${levels[$((i % ${#levels[@]}))]}
  service=${services[$((i % ${#services[@]}))]}
  message=${messages[$((i % ${#messages[@]}))]}
  trace=$(printf "trace-%04d" "$i")
  printf '{"index":{}}\n' >> "$output"
  printf '{"timestamp":"%s","level":"%s","service":"%s","message":"%s","trace_id":"%s"}\n' \
    "$ts" "$level" "$service" "$message" "$trace" >> "$output"
done

echo "Generated 40 log events in $output"
