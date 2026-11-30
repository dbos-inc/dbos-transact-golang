#!/usr/bin/env bash
# Fails unless every top-level test of the dbos package is listed in exactly one shard file.
# A test in no shard never runs in CI.
set -euo pipefail
cd "$(dirname "$0")"

listed=$(cat shard-*.txt | sort)
actual=$(grep -hoE '^func Test[A-Za-z0-9_]*\(' ../../dbos/*_test.go | sed -E 's/^func //; s/\($//' | grep -vx TestMain | sort)

duplicated=$(uniq -d <<<"$listed")
missing=$(comm -13 <(uniq <<<"$listed") <(echo "$actual"))
unknown=$(comm -23 <(uniq <<<"$listed") <(echo "$actual"))

status=0
if [ -n "$missing" ]; then
  echo "Tests in no shard. Add each to one of .github/test-shards/shard-*.txt:"
  echo "$missing" | sed 's/^/  /'
  status=1
fi
if [ -n "$duplicated" ]; then
  echo "Tests in more than one shard:"
  echo "$duplicated" | sed 's/^/  /'
  status=1
fi
if [ -n "$unknown" ]; then
  echo "Listed in a shard, but not a test of the dbos package. Remove them:"
  echo "$unknown" | sed 's/^/  /'
  status=1
fi
exit $status
