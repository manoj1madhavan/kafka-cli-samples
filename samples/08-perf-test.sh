#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Built-in load tools: measure throughput and latency.
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-perf --partitions 3 --replication-factor 1

# 100k records of 100 bytes, no throttle
./kafka producer-perf-test --topic s-perf --num-records 100000 --record-size 100 --throughput -1 \
  --command-property acks=1 linger.ms=5 batch.size=65536

./kafka consumer-perf-test --topic s-perf --num-records 100000 --timeout 30000
