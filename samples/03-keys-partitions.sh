#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 03 - Message keys decide the partition.
#
# Key ideas
#   Key        Optional part of a message, e.g. a user id. The producer picks the
#              partition as hash(key) % number-of-partitions, so every message
#              with the same key goes to the same partition, and is read in the
#              order it was sent. Messages for different keys can interleave.
#   No key     Messages are spread in batches over partitions (see 02).
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-keyed --partitions 3 --replication-factor 1

# --- Produce with keys ----------------------------------------------------
#   --reader-property parse.key=true      split each line into key and value
#   --reader-property key.separator=:     text between key and value (default TAB).
#                                         Only the first ':' splits, so JSON values are fine.
#   < data/orders.txt                     lines like  user1:{"order":1,...}
./kafka console-producer --topic s-keyed \
  --reader-property parse.key=true \
  --reader-property key.separator=: < data/orders.txt

# --- Consume and show where each key went ---------------------------------
#   print.key=true          print the key before the value
#   print.partition=true    print the partition number
#   key.separator=" | "     text printed between the fields (default TAB)
# Expected: all user1 lines share one partition, all user2 lines share one.
./kafka console-consumer --topic s-keyed --from-beginning --timeout-ms 5000 \
  --formatter-property print.key=true \
  --formatter-property print.partition=true \
  --formatter-property key.separator=" | " || true

# --- Count messages per partition -----------------------------------------
#   get-offsets --topic X    prints topic:partition:end-offset for each partition
#   --time latest|earliest   end offset (default) or oldest offset still stored
#                            (also accepts a timestamp in ms: first offset at/after it)
./kafka get-offsets --topic s-keyed
