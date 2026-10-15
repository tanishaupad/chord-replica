"""HTTP transport and lookup for Chord peers.

The complete membership list is used only to prepare node configurations.
Each running node receives its own successor and fingers, never the full ring.
The mutable node implementation supplies live snapshots to this transport.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen
from urllib.request import Request

from .ring import Ring, in_interval


@dataclass(frozen=True)
class Peer:
    identifier: int
    url: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Peer":
        return cls(identifier=int(data["identifier"]), url=str(data["url"]).rstrip("/"))

    def to_dict(self) -> dict[str, Any]:
        return {"identifier": self.identifier, "url": self.url}


@dataclass(frozen=True)
class NodeConfig:
    self_peer: Peer
    successor: Peer
    fingers: tuple[Peer, ...]
    bits: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "NodeConfig":
        config = cls(
            self_peer=Peer.from_dict(data["self"]),
            successor=Peer.from_dict(data["successor"]),
            fingers=tuple(Peer.from_dict(finger) for finger in data["fingers"]),
            bits=int(data["bits"]),
        )
        modulus = 1 << config.bits
        if not 1 <= config.bits <= 256 or len(config.fingers) != config.bits:
            raise ValueError("invalid identifier width or finger table length")
        if any(not 0 <= peer.identifier < modulus for peer in (config.self_peer, config.successor, *config.fingers)):
            raise ValueError("peer identifier outside ring")
        if not config.self_peer.url.startswith("http://"):
            raise ValueError("node URL must use http://")
        if config.fingers[0] != config.successor:
            raise ValueError("first finger must be the successor")
        return config

    def to_dict(self) -> dict[str, Any]:
        return {
            "self": self.self_peer.to_dict(),
            "successor": self.successor.to_dict(),
            "fingers": [finger.to_dict() for finger in self.fingers],
            "bits": self.bits,
        }


def build_static_configs(peers: list[Peer], bits: int = 6) -> list[NodeConfig]:
    """Build reference topology for tests and the demo launcher only."""
    ring = Ring([peer.identifier for peer in peers], bits)
    by_id = {peer.identifier: peer for peer in peers}
    return [
        NodeConfig(
            self_peer=by_id[node],
            successor=by_id[ring.successor(node)],
            fingers=tuple(by_id[identifier] for identifier in ring.fingers(node)),
            bits=bits,
        )
        for node in ring.nodes
    ]


def routing_step(config: NodeConfig, identifier: int) -> dict[str, Any]:
    """Return either the owner or one closer peer using local state only."""
    modulus = 1 << config.bits
    if not 0 <= identifier < modulus:
        raise ValueError("identifier outside ring")
    current = config.self_peer
    successor = config.successor
    if identifier == current.identifier or successor == current:
        return {"owner": current.to_dict()}
    if in_interval(identifier, current.identifier, successor.identifier, modulus, include_end=True):
        return {"owner": successor.to_dict()}
    for finger in reversed(config.fingers):
        if in_interval(finger.identifier, current.identifier, identifier, modulus):
            return {"next": finger.to_dict()}
    return {"next": successor.to_dict()}


def get_json(url: str, timeout: float = 1.0) -> dict[str, Any]:
    with urlopen(url, timeout=timeout) as response:
        return json.load(response)


def post_json(url: str, value: dict[str, Any], timeout: float = 1.0) -> dict[str, Any]:
    request = Request(
        url,
        data=json.dumps(value).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


def lookup(config: NodeConfig, identifier: int, timeout: float = 1.0) -> dict[str, Any]:
    """Iteratively contact nodes until one identifies the owner."""
    if not 0 <= identifier < (1 << config.bits):
        raise ValueError("identifier outside ring")
    current = config.self_peer
    path: list[int] = []
    seen: set[int] = set()
    # A corrupt or stale static topology must fail explicitly, not loop forever.
    for _ in range(1 << min(config.bits, 10)):
        if current.identifier in seen:
            raise RuntimeError("lookup encountered a routing cycle")
        seen.add(current.identifier)
        path.append(current.identifier)
        try:
            step = (
                routing_step(config, identifier)
                if current == config.self_peer
                else get_json(f"{current.url}/step?identifier={identifier}", timeout)
            )
        except (OSError, URLError, HTTPError) as exc:
            raise RuntimeError(f"peer {current.identifier} is unavailable") from exc
        if "owner" in step:
            owner = Peer.from_dict(step["owner"])
            if owner.identifier != path[-1]:
                path.append(owner.identifier)
            return {"owner": owner.to_dict(), "path": path, "hops": len(path) - 1}
        current = Peer.from_dict(step["next"])
    raise RuntimeError("lookup exceeded hop limit")


def make_handler(node: Any) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            try:
                config = node.snapshot() if hasattr(node, "snapshot") else node
                if parsed.path == "/health":
                    self.send_json(200, {"status": "ok", "node": config.self_peer.to_dict()})
                    return
                if parsed.path == "/state":
                    state = config.to_dict()
                    if hasattr(node, "predecessor"):
                        predecessor = node.predecessor()
                        state["predecessor"] = predecessor.to_dict() if predecessor else None
                    self.send_json(200, state)
                    return
                if parsed.path == "/predecessor" and hasattr(node, "predecessor"):
                    predecessor = node.predecessor()
                    self.send_json(200, {"predecessor": predecessor.to_dict() if predecessor else None})
                    return
                if parsed.path not in ("/step", "/lookup"):
                    self.send_json(404, {"error": "unknown endpoint"})
                    return
                values = parse_qs(parsed.query).get("identifier", [])
                if len(values) != 1:
                    raise ValueError("provide one identifier")
                identifier = int(values[0])
                result = routing_step(config, identifier) if parsed.path == "/step" else lookup(config, identifier)
                self.send_json(200, result)
            except ValueError as exc:
                self.send_json(400, {"error": str(exc)})
            except RuntimeError as exc:
                self.send_json(503, {"error": str(exc)})

        def do_POST(self) -> None:
            if self.path != "/notify" or not hasattr(node, "notify"):
                self.send_json(404, {"error": "unknown endpoint"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 4096:
                    raise ValueError("invalid request length")
                body = json.loads(self.rfile.read(length))
                node.notify(Peer.from_dict(body["peer"]))
                self.send_json(200, {"status": "ok"})
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                self.send_json(400, {"error": str(exc)})

        def send_json(self, status: int, value: dict[str, Any]) -> None:
            payload = json.dumps(value).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            pass

    return Handler


def serve(node: Any, host: str, port: int, *, join: str | None = None, interval: float = 0.2) -> None:
    server = ThreadingHTTPServer((host, port), make_handler(node))
    stop = None
    maintenance = None
    try:
        if join is not None:
            node.join(join)
        if hasattr(node, "maintenance_loop"):
            import threading
            stop = threading.Event()
            maintenance = threading.Thread(target=node.maintenance_loop, args=(stop, interval), daemon=True)
            maintenance.start()
        server.serve_forever()
    finally:
        if stop is not None:
            stop.set()
        if maintenance is not None:
            maintenance.join(timeout=2)
        server.server_close()
