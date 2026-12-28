"""Generate private gRPC bindings from the repository's frozen contracts."""
import sys
from pathlib import Path

from grpc_tools import protoc

ROOT = Path(__file__).resolve().parent


def generate(proto: Path = ROOT.parent.parent / "proto") -> None:
    (ROOT / "vec").mkdir(exist_ok=True)
    # A virtual include directory makes protoc emit package-qualified Python
    # imports without editing generated files or adding to sys.path.
    result = protoc.main([
        "protoc", f"--proto_path=vec={proto.resolve()}",
        f"--python_out={ROOT}", f"--grpc_python_out={ROOT}",
        "vec/meta.proto", "vec/vector.proto",
    ])
    if result:
        raise SystemExit(result)


if __name__ == "__main__":
    generate(*map(Path, sys.argv[1:]))
