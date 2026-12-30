# Optional runner image for Linux servers: Python 3.11 + a simplified-Chinese font for the charts +
# docker CLI/compose (the shard-scaling benchmark starts 1/2/4-shard clusters itself).
# Build context: bench-chaos/.  See run_in_docker.sh.
FROM docker:28-cli AS dockercli
FROM docker/compose-bin:v2.35.1 AS composebin

FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg
RUN apt-get update && apt-get install -y --no-install-recommends fonts-wqy-microhei \
    && rm -rf /var/lib/apt/lists/*
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=composebin /docker-compose /usr/local/lib/docker/cli-plugins/docker-compose
COPY requirements.txt requirements-test.txt /tmp/
RUN python -m pip install --no-cache-dir -r /tmp/requirements-test.txt
