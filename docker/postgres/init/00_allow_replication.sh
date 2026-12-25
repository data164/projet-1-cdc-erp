#!/bin/bash
# The official image only allows normal connections from other hosts.
# A CDC reader opens a *replication* connection, which needs its own pg_hba.conf line.
set -euo pipefail

echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
