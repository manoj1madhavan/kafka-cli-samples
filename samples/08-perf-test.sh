#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 08 - Built-in load tools: how many messages per second can this setup move?
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-perf --partitions 3 --replication-factor 1

# --- Producer test --------------------------------------------------------
#   --num-records 100000       send 100,000 messages
#   --record-size 100          each message is 100 bytes of random data
#                              (or --payload-file F to send lines from a file)
#   --throughput -1            no rate limit; e.g. 5000 = at most 5,000 msg/s
#   --command-property k=v ... producer settings that change speed:
#     acks=1           wait for the leader only (acks=all is safer but slower)
#     linger.ms=5      wait up to 5 ms to fill a batch -> fewer, bigger requests
#     batch.size=65536 max batch size in bytes per partition (default 16384)
# Output: records/sec, MB/sec, and latency (avg, max, 50th/95th/99th percentile).
./kafka producer-perf-test --topic s-perf --num-records 100000 --record-size 100 --throughput -1 \
  --command-property acks=1 linger.ms=5 batch.size=65536

# --- Consumer test --------------------------------------------------------
#   --num-records 100000    read this many messages, then stop
#   --timeout 30000         give up if no data arrives for 30 s
# Output columns: MB.sec and nMsg.sec are the read speed; fetch.* excludes
# the time spent joining the group (rebalance.time.ms).
./kafka consumer-perf-test --topic s-perf --num-records 100000 --timeout 30000
