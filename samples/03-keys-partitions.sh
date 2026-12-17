#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Keys decide the partition: same key -> same partition -> ordered per key.
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-keyed --partitions 3 --replication-factor 1

# data/orders.txt lines are "key:value"
./kafka console-producer --topic s-keyed \
  --reader-property parse.key=true \
  --reader-property key.separator=: < data/orders.txt

# Note user1 and user2 messages each land on a single partition
./kafka console-consumer --topic s-keyed --from-beginning --timeout-ms 5000 \
  --formatter-property print.key=true \
  --formatter-property print.partition=true \
  --formatter-property key.separator=" | " || true

# Messages per partition (end offsets)
./kafka get-offsets --topic s-keyed
