#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 07 - Topic settings, compacted topics, and deleting old records.
#
# Key ideas
#   Retention   Kafka doesn't delete a message when it is read. It deletes old
#               data by age (retention.ms) or size (retention.bytes).
#   Compaction  cleanup.policy=compact keeps only the LATEST message per key,
#               like a table of current values. A message with an empty (null)
#               value, a "tombstone", deletes its key.
set -euo pipefail
cd "$(dirname "$0")/.."

# --- Read and change topic settings ---------------------------------------
#   --entity-type topics      what kind of thing to configure: topics, brokers,
#                             clients, users, groups
#   --entity-name s-orders    which one
#   --describe                show settings overridden on it (not the defaults)
./kafka configs --describe --entity-type topics --entity-name s-orders

#   --alter --add-config k=v,k2=v2   set or change settings (comma-separated)
#     retention.ms=3600000        keep messages 1 hour
#     max.message.bytes=2097152   allow messages up to 2 MB (default about 1 MB)
./kafka configs --alter --entity-type topics --entity-name s-orders \
  --add-config retention.ms=3600000,max.message.bytes=2097152
./kafka configs --describe --entity-type topics --entity-name s-orders

#   --alter --delete-config k       remove the override; the broker default applies again
./kafka configs --alter --entity-type topics --entity-name s-orders --delete-config max.message.bytes

# --- Compacted topic ------------------------------------------------------
#   --config cleanup.policy=compact   keep latest value per key instead of deleting by age.
#                                     (cleanup.policy=delete is the default; "compact,delete" does both)
./kafka topics --create --if-not-exists --topic s-user-profile --partitions 1 --replication-factor 1 \
  --config cleanup.policy=compact

# u1 is written twice; after compaction only {"city":"Delhi"} remains for u1.
printf 'u1:{"city":"Pune"}\nu1:{"city":"Delhi"}\nu2:{"city":"Goa"}\n' | \
  ./kafka console-producer --topic s-user-profile \
    --reader-property parse.key=true --reader-property key.separator=:

# Tombstone for u2: a key with a null value.
#   --reader-property null.marker=   any field equal to this text (here: empty) is sent
#                                    as null, so "u2:" becomes key u2, value null.
# Compaction runs in the background on older log segments, so for a while
# consumers still see every value, including the tombstone (printed as "null").
printf 'u2:\n' | ./kafka console-producer --topic s-user-profile \
  --reader-property parse.key=true --reader-property key.separator=: \
  --reader-property null.marker=

# --- Delete records before an offset --------------------------------------
#   delete-records --offset-json-file F   delete everything BEFORE the given offset
#                                         in each listed partition. F looks like:
#   {"version":1,"partitions":[{"topic":"s-keyed","partition":2,"offset":1}]}
# The file is read from your machine through stdin (/dev/stdin in the container).
./kafka delete-records --offset-json-file /dev/stdin < data/delete-records.json

# The earliest offset in s-keyed partition 2 is now 1.
./kafka get-offsets --topic s-keyed --time earliest

# --- Broker settings (read-only look) -------------------------------------
#   --entity-type brokers --entity-name 1   broker with node id 1
#   --all                                   include defaults, not just overrides
./kafka configs --describe --entity-type brokers --entity-name 1 --all | \
  grep -E "^  (log.retention.hours|num.partitions)="
