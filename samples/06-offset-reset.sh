#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
#
# 06 - Move a group's saved position: replay old messages or skip a backlog.
#      The group must have NO running consumers, otherwise the command fails.
#
# Command shape:
#   ./kafka consumer-groups --group G --reset-offsets <scope> <target> <mode>
#   scope   --topic T          all partitions of T
#           --topic T:0,2      only partitions 0 and 2 of T
#           --all-topics       every topic the group has read
#   mode    --dry-run          show the new offsets, change nothing (the default)
#           --execute          apply them
set -euo pipefail
cd "$(dirname "$0")/.."

# Targets - pick one:

#   --to-earliest           oldest message still stored -> replay everything
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-earliest --dry-run
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-earliest --execute

#   --to-latest             end of each partition -> skip everything unread
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-latest --execute

#   --shift-by -1           move back 1 message in every partition (+N moves forward)
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --shift-by -1 --execute

#   --to-offset 0           exact offset (here only partition 0, using T:partition)
./kafka consumer-groups --group billing --topic s-keyed:0 --reset-offsets --to-offset 0 --execute

#   --to-datetime T         first message at or after time T
#                           format YYYY-MM-DDTHH:mm:SS.sss, optional zone like +05:30
#   (other targets: --by-duration PT1H = 1 hour ago, --from-file offsets.csv)
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets \
  --to-datetime 2020-01-01T00:00:00.000 --execute

# Check the result: LAG now shows how much the group will re-read.
./kafka consumer-groups --describe --group billing

# --- Delete a group -------------------------------------------------------
#   --delete --group X      remove the group and its saved positions (no members allowed)
./kafka consumer-groups --delete --group analytics
