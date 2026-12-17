#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Smoke test: run every sample in order, stop at the first failure, then clean up.
set -euo pipefail
cd "$(dirname "$0")"
trap './99-cleanup.sh >/dev/null 2>&1 || true' EXIT
for script in 0[1-8]-*.sh; do
  echo "==> $script"
  ./"$script" > "/tmp/kafka-cli-${script%.sh}.log" 2>&1 || { echo "FAILED: $script (log: /tmp/kafka-cli-${script%.sh}.log)"; exit 1; }
done
echo "All samples passed."
