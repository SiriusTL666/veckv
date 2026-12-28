"""Shared lifecycle for the two gRPC/HTTP endpoints."""

import ipaddress
import json
import logging
import re
import signal
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import grpc
from grpc_health.v1 import health as grpc_health, health_pb2, health_pb2_grpc

log = logging.getLogger(__name__)
MAX_MESSAGE_BYTES = 8 << 20
RPC_OPTIONS = (
    ("grpc.enable_http_proxy", 0),
    ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
    ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
)


def address(value: str, *, bind=False) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    if not re.fullmatch(r"[0-9]{1,5}", port) or not 1 <= int(port) <= 65535:
        raise ValueError(f"invalid port in {value!r}")
    if host.startswith("[") and host.endswith("]"):
        ip = ipaddress.IPv6Address(host[1:-1])
    elif re.fullmatch(r"[0-9.]+", host):
        ip = ipaddress.IPv4Address(host)
    elif len(host) <= 253 and all(
        re.fullmatch(r"[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?", part)
        for part in host.split(".")
    ):
        ip = None
    else:
        raise ValueError(f"invalid host in {value!r}")
    if not bind and ip and ip.is_unspecified:
        raise ValueError(f"wildcard address is not routable: {value!r}")
    return host, int(port)


class Server:
    def __init__(self, grpc_addr, http_addr, register, health, service_name):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/health":
                    self.send_error(404)
                    return
                status = health()
                data = json.dumps(status).encode()
                self.send_response(200 if status["status"] == "ok" else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        host, _, port = http_addr.rpartition(":")
        http = ThreadingHTTPServer
        if host.startswith("["):
            class HttpV6(ThreadingHTTPServer):
                address_family = socket.AF_INET6

            http = HttpV6
        self.http = http((host.strip("[]"), int(port)), Handler)
        self.http_port = self.http.server_port
        self.thread = threading.Thread(target=self.http.serve_forever, args=(0.05,), name="http")
        self.pool = ThreadPoolExecutor(max_workers=12, thread_name_prefix="rpc")
        self.grpc = grpc.server(self.pool, options=RPC_OPTIONS + (("grpc.so_reuseport", 0),))
        self.grpc_health = grpc_health.HealthServicer()
        self.service_name = service_name
        try:
            register(self.grpc)
            health_pb2_grpc.add_HealthServicer_to_server(self.grpc_health, self.grpc)
            self.set_serving(True)
            self.grpc_port = self.grpc.add_insecure_port(grpc_addr)
            if not self.grpc_port:
                raise OSError(f"cannot bind {grpc_addr}")
        except Exception:
            self.http.server_close()
            self.pool.shutdown()
            raise

    def set_serving(self, ready):
        response = health_pb2.HealthCheckResponse
        for name in ("", self.service_name):
            self.grpc_health.set(name, response.SERVING if ready else response.NOT_SERVING)

    def __enter__(self):
        self.grpc.start()
        self.thread.start()
        log.info("Ready grpc=%d http=%d", self.grpc_port, self.http_port)
        return self

    def __exit__(self, *args):
        self.grpc_health.enter_graceful_shutdown()
        drained = self.grpc.stop(1.5)
        self.http.shutdown()
        self.thread.join()
        self.http.server_close()
        drained.wait()
        self.pool.shutdown(wait=True)


def serve_forever(server):
    stop = threading.Event()

    def shutdown(*args):
        stop.set()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    with server:
        while not stop.wait(0.5):  # allow Windows to dispatch Ctrl+C too
            pass
        log.info("Stopping servers")
