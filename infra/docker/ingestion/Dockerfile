# Poller + replayer image (and, with --target dev, the Python test/lint image).
# Build context = repo root (see infra/docker-compose.yml); Dockerfile.dockerignore keeps it small.
# base: Python + runtime dependencies, no code. Both targets build on it, so a code change never
# re-runs a pip install (the dev image used to re-download every tool after each code change).
FROM python:3.12.16-slim-bookworm AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Same uid as the Flume image, so both can use the shared spool volume.
RUN groupadd --gid 1000 adsb && useradd --uid 1000 --gid adsb --create-home adsb \
 && mkdir -p /var/spool/adsb /var/lib/adsb-poller /data/replay \
 && chown adsb:adsb /var/spool/adsb /var/lib/adsb-poller /data/replay

WORKDIR /app
COPY ingestion/requirements.txt ingestion/requirements.txt
RUN pip install -r ingestion/requirements.txt

# --- runtime: poller + replayer ---
FROM base AS runtime
COPY ingestion/ ingestion/

USER adsb
ENTRYPOINT ["python", "-m"]
CMD ["ingestion.replayer", "--help"]

# --- dev: + pytest, coverage, ruff, black. No code inside: the repo is bind-mounted at /app. ---
FROM base AS dev
COPY ingestion/requirements-dev.txt ingestion/requirements-dev.txt
RUN pip install -r ingestion/requirements-dev.txt
USER adsb
ENTRYPOINT []
CMD ["pytest"]
