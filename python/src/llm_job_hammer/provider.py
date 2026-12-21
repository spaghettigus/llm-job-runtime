"""Lightweight local HTTP provider speaking the llm-job-runtime SSE wire contract."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


@dataclass(frozen=True)
class ProviderRequest:
    job_id: str
    attempt: int
    call_id: str
    prompt: str


@dataclass(frozen=True)
class StreamResponse:
    chunks: tuple[str, ...] = ("hello ", "world")
    input_tokens: int = 10
    output_tokens: int = 5
    cost_micro: int = 100
    finish_reason: str = "stop"
    keep_alive_before_first: bool = False
    on_first_chunk: threading.Event | None = None
    hold_after_first_chunk: threading.Event | None = None
    hold_timeout_s: float = 10.0


@dataclass(frozen=True)
class ErrorResponse:
    status: int
    message: str = "error"
    retry_after: str | None = None


ProviderAction = StreamResponse | ErrorResponse
RequestHandlerFn = Callable[[ProviderRequest, int], ProviderAction]


def _format_sse(event: str, payload: dict[str, Any]) -> bytes:
    return f"event: {event}\ndata: {json.dumps(payload)}\n\n".encode()


class _ProviderHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_fn: RequestHandlerFn,
    ) -> None:
        self.handler_fn = handler_fn
        self.lock = threading.Lock()
        self.request_count = 0
        self.requests: list[ProviderRequest] = []
        super().__init__(server_address, _ProviderRequestHandler)


class _ProviderRequestHandler(BaseHTTPRequestHandler):
    server: _ProviderHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        # Silence per-request stderr noise during hammer runs.
        return

    def do_POST(self) -> None:
        if self.path != "/v1/generate":
            self.send_response(404)
            self.end_headers()
            return

        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw_body.decode("utf-8"))
        except json.JSONDecodeError:
            body = {}

        req = ProviderRequest(
            job_id=str(body.get("jobId", "")),
            attempt=int(body.get("attempt", 0)),
            call_id=str(body.get("callId", "")),
            prompt=str(body.get("prompt", "")),
        )

        with self.server.lock:
            self.server.request_count += 1
            seq = self.server.request_count
            self.server.requests.append(req)

        action = self.server.handler_fn(req, seq)

        try:
            if isinstance(action, ErrorResponse):
                payload = json.dumps({"error": action.message}).encode("utf-8")
                self.send_response(action.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                if action.retry_after is not None:
                    self.send_header("Retry-After", action.retry_after)
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()
                return

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()

            if action.keep_alive_before_first:
                self.wfile.write(b": keep-alive\n\n")
                self.wfile.flush()

            for idx, chunk in enumerate(action.chunks):
                self.wfile.write(_format_sse("content_delta", {"text": chunk}))
                self.wfile.flush()
                if idx == 0:
                    if action.on_first_chunk is not None:
                        action.on_first_chunk.set()
                    if action.hold_after_first_chunk is not None:
                        action.hold_after_first_chunk.wait(timeout=action.hold_timeout_s)

            self.wfile.write(
                _format_sse(
                    "usage",
                    {
                        "inputTokens": action.input_tokens,
                        "outputTokens": action.output_tokens,
                        "costMicro": action.cost_micro,
                    },
                )
            )
            self.wfile.write(_format_sse("done", {"finishReason": action.finish_reason}))
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            # Expected when a worker is SIGKILLed mid-stream.
            return


@dataclass
class LocalProvider:
    """Context-managed local scripted provider listening on 127.0.0.1:0."""

    handler_fn: RequestHandlerFn
    _server: _ProviderHTTPServer | None = field(default=None, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("LocalProvider has not been started")
        host, port = self._server.server_address[:2]
        host_str = host.decode("ascii") if isinstance(host, bytes) else str(host)
        return f"http://{host_str}:{port}"

    @property
    def request_count(self) -> int:
        if self._server is None:
            return 0
        with self._server.lock:
            return self._server.request_count

    @property
    def requests(self) -> list[ProviderRequest]:
        if self._server is None:
            return []
        with self._server.lock:
            return list(self._server.requests)

    def start(self) -> LocalProvider:
        self._server = _ProviderHTTPServer(("127.0.0.1", 0), self.handler_fn)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> LocalProvider:
        return self.start()

    def __exit__(self, *_: object) -> None:
        self.stop()
