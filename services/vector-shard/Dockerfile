FROM python:3.11-slim-bookworm AS build
WORKDIR /build
ENV HNSWLIB_NO_NATIVE=1
RUN apt-get update && apt-get install -y --no-install-recommends g++ \
    && rm -rf /var/lib/apt/lists/*
COPY services/vector-shard/requirements*.txt ./
RUN python -m pip install --no-cache-dir -r requirements-build.txt -r requirements-common.txt \
        wheel==0.45.1 pybind11==2.13.6 packaging==24.2 \
    && python -m pip wheel --no-build-isolation --no-cache-dir --wheel-dir=/wheels -r requirements.txt
COPY services/vector-shard/generate.py ./
COPY proto/vector.proto proto/meta.proto /proto/
RUN python generate.py /proto

FROM python:3.11-slim-bookworm
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/* && install -d -o 65534 -g 65534 /data
COPY services/vector-shard/requirements.txt services/vector-shard/requirements-common.txt ./
RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    python -m pip install --no-compile --no-cache-dir --no-index --find-links=/wheels -r requirements.txt
COPY --from=build /build/vec/ ./vec/
COPY services/vector-shard/vec/__init__.py services/vector-shard/vec/config.py \
     services/vector-shard/vec/index.py services/vector-shard/vec/meta.py \
     services/vector-shard/vec/replication.py services/vector-shard/vec/runtime.py \
     services/vector-shard/vec/shard.py services/vector-shard/vec/state.py \
     services/vector-shard/vec/wal.py ./vec/
USER 65534:65534
RUN python -c "from vec.shard import Node; from vec.index import Indexes; Indexes(512)"
EXPOSE 7000 7100
CMD ["python", "-m", "vec.shard"]
