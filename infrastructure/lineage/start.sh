#!/bin/bash
set -eu
umask 077
test -n "$LINEAGE_PASSWORD"
sed 's/^  password:.*/  password: ${LINEAGE_PASSWORD}/' marquez.dev.yml > "$MARQUEZ_CONFIG"
exec ./entrypoint.sh
