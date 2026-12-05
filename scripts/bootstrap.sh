#!/usr/bin/env bash
set -euo pipefail

root_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root_dir"

echo "Waiting for Elasticsearch..."
until curl -fsS http://localhost:9200/_cluster/health >/dev/null; do sleep 2; done

curl -fsS -X PUT http://localhost:9200/_ilm/policy/app-logs-policy \
  -H 'Content-Type: application/json' --data-binary @elasticsearch/ilm-policy.json >/dev/null

curl -fsS -X PUT http://localhost:9200/_index_template/app-logs-template \
  -H 'Content-Type: application/json' --data-binary @elasticsearch/index-template.json >/dev/null

if ! curl -fsS http://localhost:9200/app-logs-000001 >/dev/null 2>&1; then
  curl -fsS -X PUT 'http://localhost:9200/app-logs-000001' \
    -H 'Content-Type: application/json' \
    -d '{"aliases":{"app-logs":{"is_write_index":true}}}' >/dev/null
fi

./scripts/generate-logs.sh data/app-logs.ndjson
curl -fsS -X POST 'http://localhost:9200/app-logs/_bulk?refresh=true' \
  -H 'Content-Type: application/x-ndjson' --data-binary @data/app-logs.ndjson \
  | grep -q '"errors":false'

echo "Creating Kibana objects..."
until curl -fsS http://localhost:5601/api/status >/dev/null; do sleep 2; done
if [[ -f kibana/saved-objects.ndjson ]]; then
  curl -fsS -X POST 'http://localhost:5601/api/saved_objects/_import?overwrite=true' \
    -H 'kbn-xsrf: true' -F file=@kibana/saved-objects.ndjson >/dev/null
else
  curl -fsS -X POST http://localhost:5601/api/data_views/data_view \
    -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
    -d '{"data_view":{"title":"app-logs-*","name":"Application logs","timeFieldName":"timestamp"},"override":true}' >/dev/null
fi

echo "Forcing demo rollover so the second index is visible..."
curl -fsS -X POST 'http://localhost:9200/app-logs/_rollover?pretty' \
  -H 'Content-Type: application/json' -d '{"conditions":{"max_docs":1}}'

# One replica intentionally demonstrates the expected yellow state on one node.
curl -fsS -X PUT 'http://localhost:9200/app-logs-*/_settings' \
  -H 'Content-Type: application/json' -d '{"index":{"number_of_replicas":1}}' >/dev/null

echo
echo "Cluster health:"
curl -fsS 'http://localhost:9200/_cluster/health?pretty'
echo
echo "Indices after rollover:"
curl -fsS 'http://localhost:9200/_cat/indices/app-logs-*?v'
