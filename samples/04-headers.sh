#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Message headers (metadata such as trace ids) alongside key and value.
# Input line format: header1:v1,header2:v2<TAB>key<TAB>value
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-events --partitions 1 --replication-factor 1

./kafka console-producer --topic s-events \
  --reader-property parse.headers=true \
  --reader-property parse.key=true < data/events-with-headers.txt

./kafka console-consumer --topic s-events --from-beginning --timeout-ms 5000 \
  --formatter-property print.headers=true \
  --formatter-property print.key=true || true
