#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Groups track offsets. A group re-run reads only NEW messages.
set -euo pipefail
cd "$(dirname "$0")/.."

# First run: group "billing" reads everything and commits offsets
./kafka console-consumer --topic s-keyed --group billing --from-beginning --timeout-ms 5000 || true

# Second run: nothing printed, offsets already committed
./kafka console-consumer --topic s-keyed --group billing --timeout-ms 5000 || true

# A different group reads independently from the start
./kafka console-consumer --topic s-keyed --group analytics --from-beginning --timeout-ms 5000 || true

./kafka consumer-groups --list
# CURRENT-OFFSET vs LOG-END-OFFSET, LAG = unread messages
./kafka consumer-groups --describe --group billing
./kafka consumer-groups --describe --group billing --members   # who owns which partitions (empty when idle)
