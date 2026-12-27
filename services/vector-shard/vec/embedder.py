"""Local CPU embedding service. Only --prefetch may fetch model files."""

import argparse
import hashlib
import logging
import os
import time
from pathlib import Path

import grpc
import numpy as np

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc
from vec.runtime import MAX_MESSAGE_BYTES, Server, address, serve_forever

DIM = 512
# Packed float32 data plus both nested protobuf tags and lengths.
MAX_TEXTS = (MAX_MESSAGE_BYTES - 8) // (4 * DIM + 6)
DEFAULT_MODEL = "BAAI/bge-small-zh-v1.5"
REVISION = "46fbe35fd4374a00fee7de77dfddaeb6dd6a2c59"  # Qdrant/bge-small-zh-v1.5
ONNX_SHA256 = "1294ea4b6331115a353d81f96b85e8c8d7fdcc284453d5b2fab5b016230aad38"
log = logging.getLogger(__name__)


def load_model(*, prefetch=False):
    if not prefetch:
        os.environ["HF_HUB_OFFLINE"] = "1"
    from fastembed import TextEmbedding

    name = os.getenv("MODEL_NAME", DEFAULT_MODEL)
    desc = next((m for m in TextEmbedding.list_supported_models() if m["model"] == name), None)
    if not desc or desc["dim"] != DIM or not desc["sources"]["hf"]:
        raise ValueError(f"Expected a supported {DIM}-dimensional FastEmbed model, got {name!r}")
    cache = Path(os.getenv("FASTEMBED_CACHE_PATH", "data/models"))
    model_dir = cache / name
    if prefetch:
        from huggingface_hub import snapshot_download

        snapshot_download(
            repo_id=desc["sources"]["hf"],
            revision=REVISION if name == DEFAULT_MODEL else None,
            local_dir=model_dir,
            allow_patterns=["*.json", "*.txt", desc["model_file"], *desc["additional_files"]],
        )
    weights = model_dir / desc["model_file"]
    if not weights.is_file():
        raise FileNotFoundError(f"Missing model in {model_dir}. Run python -m vec.embedder --prefetch")
    if prefetch and name == DEFAULT_MODEL:
        with weights.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != ONNX_SHA256:
                raise ValueError("Downloaded ONNX model failed the SHA-256 integrity check")
    # Pass a concrete directory to bypass FastEmbed's online resolution and fallbacks.
    model = TextEmbedding(
        model_name=name,
        cache_dir=str(cache),
        specific_model_path=str(model_dir),
        local_files_only=True,
        providers=["CPUExecutionProvider"],
        threads=2,
    )
    encode(model, ["预热 warmup"])
    log.info("Loaded and warmed %s from %s", name, model_dir)
    return model


def encode(model, texts, active=None):
    if not texts:
        return []
    result = []
    # Dynamic ONNX quantization can depend on other examples' ranges and padding.
    # Keep each document independent even when the caller batches requests.
    for item in model.embed(list(texts), batch_size=1):
        if active is not None and not active():
            raise InterruptedError("Embedding cancelled")
        vector = np.asarray(item, dtype=np.float32)
        if vector.shape != (DIM,) or not np.isfinite(vector).all():
            raise ValueError(f"Expected a finite {DIM}-dimensional output")
        norm = np.linalg.norm(vector.astype(np.float64))
        if norm == 0:
            raise ValueError("Model produced a zero vector")
        unit = np.divide(vector, norm, dtype=np.float64).astype(np.float32)
        result.append(pb.VectorData(values=unit.tolist()))
    if len(result) != len(texts):
        raise ValueError("Model returned the wrong number of embeddings")
    return result


class Embedder(rpc.EmbedderServiceServicer):
    def __init__(self, model):
        self.model = model

    def Embed(self, request, context):
        start = time.perf_counter()
        if len(request.texts) > MAX_TEXTS:
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, f"split batch into at most {MAX_TEXTS} texts")
        try:
            embeddings = encode(self.model, request.texts, context.is_active)
        except InterruptedError:
            context.abort(grpc.StatusCode.CANCELLED, "Embedding cancelled")
        except Exception as exc:
            log.error("Embedding failed (%s)", type(exc).__name__)
            context.abort(grpc.StatusCode.INTERNAL, "Model inference or output validation failed")
        return pb.EmbedResponse(
            dim=DIM, embeddings=embeddings, latency_ms=(time.perf_counter() - start) * 1000
        )


def make_server(model, grpc_addr, http_addr):
    service = Embedder(model)
    return Server(
        grpc_addr,
        http_addr,
        lambda server: rpc.add_EmbedderServiceServicer_to_server(service, server),
        lambda: {"status": "ok", "node_id": "embedder", "role": "embedder"},
        pb.DESCRIPTOR.services_by_name["EmbedderService"].full_name,
    )


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefetch", action="store_true", help="Download and validate, then exit")
    args = parser.parse_args()
    grpc_addr = os.getenv("GRPC_ADDR", "0.0.0.0:7200")
    http_addr = os.getenv("HTTP_ADDR", "0.0.0.0:7201")
    address(grpc_addr, bind=True)
    address(http_addr, bind=True)
    try:
        model = load_model(prefetch=args.prefetch)
    except Exception:
        log.exception("Embedder startup failed before binding ports")
        raise SystemExit(1)
    if not args.prefetch:
        serve_forever(make_server(model, grpc_addr, http_addr))


if __name__ == "__main__":
    main()
