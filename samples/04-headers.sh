#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 04 - Message headers: extra metadata (trace id, source, content type...)
#      carried next to the key and value, without changing the value.
set -euo pipefail
cd "$(dirname "$0")/.."

./kafka topics --create --if-not-exists --topic s-events --partitions 1 --replication-factor 1

# --- Produce with headers -------------------------------------------------
# Each line in data/events-with-headers.txt is:
#     source:web,trace:abc123<TAB>user1<TAB>clicked-buy
#     |------ headers -------|     |key|     |value|
#   --reader-property parse.headers=true   read headers at the start of the line
#   --reader-property parse.key=true       then a key, then the value
# Separators (defaults shown, change with --reader-property):
#   headers.delimiter=\t       between the headers block and the rest of the line
#   headers.separator=,        between two headers
#   headers.key.separator=:    between a header's name and its value
#   key.separator=\t           between key and value
./kafka console-producer --topic s-events \
  --reader-property parse.headers=true \
  --reader-property parse.key=true < data/events-with-headers.txt

# --- Consume and print headers --------------------------------------------
#   print.headers=true   print headers first (NO_HEADERS if a message has none)
#   print.key=true       then the key, then the value
./kafka console-consumer --topic s-events --from-beginning --timeout-ms 5000 \
  --formatter-property print.headers=true \
  --formatter-property print.key=true || true
