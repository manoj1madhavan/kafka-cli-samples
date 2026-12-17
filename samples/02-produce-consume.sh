#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 02 - Send and read messages with the console producer and consumer.
#
# Key ideas
#   Producer   Reads lines from input; each line becomes one message.
#   Consumer   Reads messages and prints them. Without a group it uses a
#              throwaway group, so nothing is remembered between runs.
#   Offset     Position of a message inside its partition: 0, 1, 2, ...
#              Offsets are per partition, not per topic.
set -euo pipefail
cd "$(dirname "$0")/.."

# --- Produce --------------------------------------------------------------
#   --topic s-basics         topic to write to
#   input                    one message per line. Here lines are piped in;
#                            run without a pipe to type them (Ctrl+C to stop)
printf 'msg-1\nmsg-2\nmsg-3\nmsg-4\nmsg-5\n' | ./kafka console-producer --topic s-basics

#   --command-property key=value   any producer setting. Examples:
#     acks=all       wait until all in-sync replicas have the message (safest).
#                    acks=1: leader only (default before Kafka 3.0). acks=0: don't wait.
#     linger.ms=10   wait up to 10 ms to group messages into one batch
#   --compression-codec gzip       compress batches: none, gzip, snappy, lz4, zstd
printf 'safe-1\nsafe-2\n' | ./kafka console-producer --topic s-basics \
  --command-property acks=all --compression-codec gzip

# --- Consume --------------------------------------------------------------
#   --from-beginning         start at the oldest message. Without it, the consumer
#                            only shows messages sent after it starts.
#                            (With --group it applies only if the group has no
#                            saved position yet; see 05.)
#   --max-messages 3         stop after 3 messages
./kafka console-consumer --topic s-basics --from-beginning --max-messages 3

#   --timeout-ms 5000        stop if no message arrives for 5 s. Exits with a
#                            TimeoutException and non-zero code, hence "|| true"
#   --formatter-property print.X=true   add details to each printed line:
#     print.partition   partition number      print.offset     offset in that partition
#     print.timestamp   CreateTime (ms since 1970, set by producer)
#     print.key / print.headers / print.value=false (see 03, 04)
./kafka console-consumer --topic s-basics --from-beginning --timeout-ms 5000 \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true \
  --formatter-property print.timestamp=true || true

# --- Read one partition from a chosen offset ------------------------------
# Messages without a key go to one partition per batch ("sticky partitioner"),
# so most partitions above may be empty. get-offsets prints, per partition,
#   topic:partition:end-offset     (end offset = number of messages written)
./kafka get-offsets --topic s-basics

#   --partition N            read only partition N (no group is used)
#   --offset 2               start at offset 2 (the third message). Needs --partition.
#                            Also accepts "earliest" or "latest".
busiest=$(./kafka get-offsets --topic s-basics | sort -t: -k3 -n | tail -1 | cut -d: -f2)
./kafka console-consumer --topic s-basics --partition "$busiest" --offset 2 --timeout-ms 5000 || true
