# PostgreSQL + wal2json: the logical decoding plugin that turns WAL entries into JSON.
# The official image already ships the PGDG apt repository, so wal2json is one package away.
FROM postgres:18

RUN apt-get update \
    && apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}-wal2json" \
    && rm -rf /var/lib/apt/lists/*

# Runs once, when the data directory is created.
# --chmod: Git on Windows does not mark the script as executable, and Linux would then run it differently.
COPY --chmod=755 init/00_allow_replication.sh /docker-entrypoint-initdb.d/00_allow_replication.sh
