#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Rewind or skip a group's position. Group must have no active consumers.
set -euo pipefail
cd "$(dirname "$0")/.."

# Preview only (default is dry run)
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-earliest --dry-run

# Apply: replay everything
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-earliest --execute

# Other strategies:
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --to-latest --execute   # skip backlog
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets --shift-by -1 --execute # back 1 per partition
./kafka consumer-groups --group billing --topic s-keyed:0 --reset-offsets --to-offset 0 --execute # one partition
./kafka consumer-groups --group billing --topic s-keyed --reset-offsets \
  --to-datetime 2020-01-01T00:00:00.000 --execute                                               # by time

./kafka consumer-groups --describe --group billing

# Remove a group entirely
./kafka consumer-groups --delete --group analytics
