# Build context: infra/chaos-agent (see docker-compose.yml)
FROM python:3.11-slim-bookworm
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# iproute2 provides `tc`; this same image is reused as the netem helper that joins a
# target's network namespace when the target image has no `tc` of its own.
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 curl \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY chaos_agent/ ./chaos_agent/
EXPOSE 8090
HEALTHCHECK --interval=10s --timeout=3s --retries=3 CMD curl -fsS http://127.0.0.1:8090/health || exit 1
CMD ["python", "-m", "chaos_agent"]
