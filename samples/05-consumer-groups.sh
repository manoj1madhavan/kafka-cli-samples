#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 05 - Consumer groups.
#
# Key ideas
#   Group          Consumers started with the same --group share the work: each
#                  partition goes to one member. Start 2 consumers in group
#                  "billing" on a 3-partition topic -> one gets 2 partitions, one gets 1.
#   Committed offset  The group saves its position per partition (in the internal
#                  topic __consumer_offsets). Restarting continues from there.
#   Separate groups   Each group has its own positions, so every group gets every
#                  message. Use one group per application.
#   Lag            Messages written but not yet read by the group.
set -euo pipefail
cd "$(dirname "$0")/.."

# --- Read with a group ----------------------------------------------------
#   --group billing     join group "billing" and save positions as it reads
#   --from-beginning    used only when the group has NO saved position yet
./kafka console-consumer --topic s-keyed --group billing --from-beginning --timeout-ms 5000 || true

# Run again: prints nothing. The group already read everything, and
# --from-beginning is ignored because a saved position exists.
./kafka console-consumer --topic s-keyed --group billing --from-beginning --timeout-ms 5000 || true

# Another group starts from scratch and reads all messages again.
./kafka console-consumer --topic s-keyed --group analytics --from-beginning --timeout-ms 5000 || true

# --- Inspect groups -------------------------------------------------------
#   --list                  all group names (console-consumer-NNNN = throwaway groups)
./kafka consumer-groups --list

#   --describe --group X    one row per partition:
#     CURRENT-OFFSET   next offset the group will read (its saved position)
#     LOG-END-OFFSET   offset the next new message will get
#     LAG              LOG-END-OFFSET - CURRENT-OFFSET = unread messages
#     CONSUMER-ID / HOST / CLIENT-ID   member that owns the partition ("-" = none running)
./kafka consumer-groups --describe --group billing

#   --members               one row per running member and how many partitions it has
#   --state                 group state: Stable, Empty (no members), PreparingRebalance...
./kafka consumer-groups --describe --group billing --members
./kafka consumer-groups --describe --group billing --state

# Try it by hand: run this in 2-3 terminals at once, then --describe --members:
#   ./kafka console-consumer --topic s-keyed --group billing
