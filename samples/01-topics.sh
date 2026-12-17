#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Topic admin: create, list, describe, add partitions, delete.
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-basics --partitions 3 --replication-factor 1
./kafka topics --create --if-not-exists --topic s-orders --partitions 3 --replication-factor 1 \
  --config retention.ms=86400000          # 1 day, set at creation

./kafka topics --list --exclude-internal  # hides __consumer_offsets
./kafka topics --describe --topic s-orders

# Partitions can only grow, never shrink. Growing changes key -> partition mapping!
./kafka topics --alter --topic s-orders --partitions 6 || echo "(already 6 partitions)"
./kafka topics --describe --topic s-orders | grep PartitionCount

# Handy health checks (empty output = healthy)
./kafka topics --describe --under-replicated-partitions
./kafka topics --describe --unavailable-partitions
