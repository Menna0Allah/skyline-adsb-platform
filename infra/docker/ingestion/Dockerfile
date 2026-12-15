# Poller + replayer image (and, with --target dev, the Python test/lint image).
# Build context = repo root (see infra/docker-compose.yml); Dockerfile.dockerignore keeps it small.
FROM python:3.12.16-slim-bookworm AS runtime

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
COPY ingestion/ ingestion/

USER adsb
ENTRYPOINT ["python", "-m"]
CMD ["ingestion.replayer", "--help"]

# --- dev: + pytest, coverage, ruff, black. The repo is bind-mounted at /app when it runs. ---
FROM runtime AS dev
USER root
COPY ingestion/requirements-dev.txt ingestion/requirements-dev.txt
RUN pip install -r ingestion/requirements-dev.txt
USER adsb
ENTRYPOINT []
CMD ["pytest"]
