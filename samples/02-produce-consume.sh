#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Produce from stdin / a file, consume with limits and metadata.
set -euo pipefail
cd "$(dirname "$0")/.."

# Pipe messages instead of typing them
printf 'msg-1\nmsg-2\nmsg-3\nmsg-4\nmsg-5\n' | ./kafka console-producer --topic s-basics

# Read N messages then exit (no Ctrl+C needed)
./kafka console-consumer --topic s-basics --from-beginning --max-messages 3

# Exit after 5s with no new data; show partition, offset, timestamp
./kafka console-consumer --topic s-basics --from-beginning --timeout-ms 5000 \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true \
  --formatter-property print.timestamp=true || true   # timeout exits non-zero

# Messages without a key are batched onto ONE partition (sticky partitioner).
# get-offsets shows end offset per partition (topic:partition:offset) -> find the busy one
./kafka get-offsets --topic s-basics

# Read one partition from a given offset (offset 2 = third message)
busy=$(./kafka get-offsets --topic s-basics | sort -t: -k3 -n | tail -1 | cut -d: -f2)
./kafka console-consumer --topic s-basics --partition "$busy" --offset 2 --timeout-ms 5000 || true
