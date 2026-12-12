FROM pgvector/pgvector:pg18@sha256:38681dc6eaf55308e2a4c6de392d131652dcfac70e1263e35cd9b5ea3fe39782

ADD --checksum=sha256:50b691812fd7739331c90478f4922f37f80418450aa8951df7e07442774689e3 \
    https://github.com/paradedb/paradedb/releases/download/v0.27.1/postgresql-18-pg-search_0.27.1-1PARADEDB-bookworm_amd64.deb \
    /tmp/pg_search.deb

RUN apt-get update \
    && apt-get install -y --no-install-recommends /tmp/pg_search.deb \
    && rm -rf /var/lib/apt/lists/* /tmp/pg_search.deb

CMD ["postgres", "-c", "shared_preload_libraries=pg_search"]
