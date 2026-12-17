#!/usr/bin/env bash
# Author: Manoj Madhavan (https://github.com/manoj1madhavan)
# Delete every sample topic (prefix s-) and sample groups.
set -euo pipefail
cd "$(dirname "$0")/.."
for g in billing analytics; do ./kafka consumer-groups --delete --group "$g" 2>/dev/null || true; done
./kafka topics --list | grep '^s-' | while read -r t; do ./kafka topics --delete --topic "$t" < /dev/null; done   # /dev/null: wrapper uses docker exec -i, would eat the loop input
