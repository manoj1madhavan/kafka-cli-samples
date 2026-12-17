#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 01 - Topic admin: create, list, describe, add partitions, health checks.
#
# Key ideas
#   Topic      A named stream of messages, e.g. "orders".
#   Partition  A topic is split into partitions. Each partition is an ordered,
#              append-only log stored on a broker. Partitions are the unit of
#              parallelism: in one consumer group, each partition is read by
#              exactly one consumer, so 3 partitions = at most 3 busy consumers.
#              Order is guaranteed only inside one partition.
#   Replica    A copy of a partition on a broker. One replica is the "leader"
#              (serves reads and writes); the others are "followers" that copy it.
#              More replicas = data survives broker failures.
set -euo pipefail
cd "$(dirname "$0")/.."

# --- Create ---------------------------------------------------------------
#   --create                 create a topic
#   --topic s-basics         topic name (letters, digits, '.', '_', '-'; max 249 chars)
#   --partitions 3           split into 3 partitions (0, 1, 2). Can be increased later,
#                            never decreased. Default from broker: num.partitions (1).
#   --replication-factor 1   keep 1 copy of each partition. Must be <= number of
#                            brokers; this setup has 1 broker, so 1 is the maximum.
#                            Production usually uses 3.
#   --if-not-exists          do nothing (no error) if the topic already exists,
#                            so the script can be re-run
./kafka topics --create --if-not-exists --topic s-basics --partitions 3 --replication-factor 1

#   --config key=value       topic-level setting that overrides the broker default.
#                            Repeat --config for more. Common ones:
#                              retention.ms=86400000    keep messages 1 day (default 7 days)
#                              cleanup.policy=compact   keep only latest value per key (see 07)
#                              min.insync.replicas=2    writes with acks=all need 2 replicas
#                              max.message.bytes=...    largest message allowed
./kafka topics --create --if-not-exists --topic s-orders --partitions 3 --replication-factor 1 \
  --config retention.ms=86400000

# --- List -----------------------------------------------------------------
#   --list                   print topic names
#   --exclude-internal       hide Kafka's own topics such as __consumer_offsets
#                            (where consumer groups store their positions)
./kafka topics --list --exclude-internal

# --- Describe -------------------------------------------------------------
#   --describe --topic X     show partitions and where they live. Output fields:
#     PartitionCount / ReplicationFactor   what you set at create time
#     Configs        settings overridden on this topic
#     Partition      partition number
#     Leader         broker id that serves this partition
#     Replicas       broker ids holding a copy
#     Isr            "in-sync replicas": copies that are fully caught up.
#                    Isr shorter than Replicas = a follower is lagging or down
#     Elr / LastKnownElr  replicas eligible to become leader if the ISR shrinks
#                    (newer Kafka feature; empty on a single broker)
#   Leave out --topic to describe every topic.
./kafka topics --describe --topic s-orders

# --- Add partitions -------------------------------------------------------
#   --alter --partitions 6   grow to 6 partitions (only growing is allowed).
#                            Warning: key -> partition is hash(key) % partitions,
#                            so after this, existing keys may move to a new
#                            partition and per-key order across old/new data breaks.
./kafka topics --alter --topic s-orders --partitions 6 || echo "(already 6 partitions)"
./kafka topics --describe --topic s-orders | grep PartitionCount

# --- Health checks (no output = healthy) ----------------------------------
#   --under-replicated-partitions   partitions where Isr has fewer brokers than Replicas
#   --unavailable-partitions        partitions with no leader: can't read or write
./kafka topics --describe --under-replicated-partitions
./kafka topics --describe --unavailable-partitions

# Delete a topic (not run here; see 99-cleanup.sh):
#   ./kafka topics --delete --topic s-basics
