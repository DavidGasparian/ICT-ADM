#!/usr/bin/env bash
set -euo pipefail

echo "=== Full-text search: database timeout ==="
curl -fsS http://localhost:9200/app-logs/_search?pretty \
  -H 'Content-Type: application/json' \
  -d '{"query":{"match":{"message":"database timeout"}},"size":3}'

echo "=== ERROR logs in the last 7 days ==="
curl -fsS http://localhost:9200/app-logs/_search?pretty \
  -H 'Content-Type: application/json' \
  -d '{"query":{"bool":{"filter":[{"term":{"level":"ERROR"}},{"range":{"timestamp":{"gte":"now-7d","lte":"now"}}}]}},"size":3}'

echo "=== Exact trace_id ==="
curl -fsS http://localhost:9200/app-logs/_search?pretty \
  -H 'Content-Type: application/json' \
  -d '{"query":{"term":{"trace_id":"trace-0007"}}}'

echo "=== Aggregation by level ==="
curl -fsS http://localhost:9200/app-logs/_search?pretty \
  -H 'Content-Type: application/json' \
  -d '{"size":0,"aggs":{"logs_by_level":{"terms":{"field":"level"}}}}'
