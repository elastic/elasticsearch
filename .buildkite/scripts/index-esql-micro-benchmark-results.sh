#!/bin/bash

# The results of the _nightly benchmarks of the esql module and of those that stay in :benchmarks. Each task writes its result file
# in its own project directory, and a file that is not there is skipped.
for result in "x-pack/plugin/esql/build/result.json" "benchmarks/build/result.json"; do
  if [[ ! -f "$result" ]]; then
    echo "No benchmark results in $result"
    continue
  fi
  jq -c '.[]' "$result" | while read -r doc; do
    doc=$(echo "$doc" | jq --argjson timestamp "$(date +%s000)" '. + {"@timestamp": $timestamp}')
    echo "Indexing $(echo "$doc" | jq -r '.benchmark')"
    curl -s -X POST "https://$PERF_METRICS_HOST/metrics-microbenchmarks-default/_doc" \
      -u "$PERF_METRICS_USERNAME:$PERF_METRICS_PASSWORD" \
      -H 'Content-Type: application/json' \
      -d "$doc"
  done
done
