#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Per-topic config: retention, compaction, size limits; deleting old records.
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka configs --describe --entity-type topics --entity-name s-orders
./kafka configs --alter --entity-type topics --entity-name s-orders \
  --add-config retention.ms=3600000,max.message.bytes=2097152    # 1h, 2MB
./kafka configs --describe --entity-type topics --entity-name s-orders
./kafka configs --alter --entity-type topics --entity-name s-orders --delete-config max.message.bytes

# Compacted topic: keeps only the latest value per key (good for "current state")
./kafka topics --create --if-not-exists --topic s-user-profile --partitions 1 --replication-factor 1 \
  --config cleanup.policy=compact
printf 'u1:{"city":"Pune"}\nu1:{"city":"Delhi"}\nu2:{"city":"Goa"}\n' | \
  ./kafka console-producer --topic s-user-profile \
    --reader-property parse.key=true --reader-property key.separator=:
# A null value (tombstone) deletes the key on compaction.
# Compaction runs in the background on closed segments, so all values stay readable for a while.
printf 'u2:\n' | ./kafka console-producer --topic s-user-profile \
  --reader-property parse.key=true --reader-property key.separator=: \
  --reader-property null.marker=

# Delete records before an offset (data/delete-records.json: s-keyed p2, offsets < 1)
./kafka delete-records --offset-json-file /dev/stdin < data/delete-records.json
./kafka get-offsets --topic s-keyed --time earliest

# Broker-level settings (read-only peek)
./kafka configs --describe --entity-type brokers --entity-name 1 --all | grep -E "^  (log.retention.hours|num.partitions)="
