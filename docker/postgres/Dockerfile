# PostgreSQL + wal2json: the logical decoding plugin that turns WAL entries into JSON.
# The official image already ships the PGDG apt repository, so wal2json is one package away.
FROM postgres:18

RUN apt-get update \
    && apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}-wal2json" \
    && rm -rf /var/lib/apt/lists/*

# Runs once, when the data directory is created.
COPY init/00_allow_replication.sh /docker-entrypoint-initdb.d/00_allow_replication.sh
