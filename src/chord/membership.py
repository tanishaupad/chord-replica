"""Dynamic Chord membership: join and periodic routing maintenance."""

from __future__ import annotations

import threading

from .network import NodeConfig, Peer, get_json, lookup, post_json
from .ring import in_interval
from .store import Store


class MutableNode:
    """One peer's local routing state; no complete membership list is stored."""

    def __init__(self, self_peer: Peer, bits: int = 6):
        if not 1 <= bits <= 256 or not 0 <= self_peer.identifier < (1 << bits):
            raise ValueError("invalid identifier width or node identifier")
        self.self_peer = self_peer
        self.bits = bits
        self._lock = threading.RLock()
        self._successor = self_peer
        self._predecessor: Peer | None = None
        self._fingers = [self_peer] * bits
        self._next_finger = 1 if bits > 1 else 0
        self.store = Store(bits, self_peer.identifier)

    def snapshot(self) -> NodeConfig:
        with self._lock:
            return NodeConfig(self.self_peer, self._successor, tuple(self._fingers), self.bits)

    def predecessor(self) -> Peer | None:
        with self._lock:
            return self._predecessor

    def set_successor(self, peer: Peer) -> None:
        with self._lock:
            self._successor = peer
            self._fingers[0] = peer

    def notify(self, candidate: Peer) -> None:
        if candidate.identifier == self.self_peer.identifier:
            return
        if not 0 <= candidate.identifier < (1 << self.bits):
            raise ValueError("peer identifier outside ring")
        with self._lock:
            old = self._predecessor
            if old is None or in_interval(
                candidate.identifier, old.identifier, self.self_peer.identifier,
                1 << self.bits,
            ):
                self._predecessor = candidate

    def join(self, bootstrap_url: str) -> None:
        bootstrap_url = bootstrap_url.rstrip("/")
        remote_state = get_json(f"{bootstrap_url}/state")
        if int(remote_state["bits"]) != self.bits:
            raise ValueError("bootstrap node uses a different identifier width")
        result = get_json(f"{bootstrap_url}/lookup?identifier={self.self_peer.identifier}")
        successor = Peer.from_dict(result["owner"])
        if successor.identifier == self.self_peer.identifier:
            raise ValueError("node identifier already exists in the ring")
        with self._lock:
            self._successor = successor
            self._fingers = [successor] * self.bits
            self._predecessor = None
        handoff = post_json(f"{successor.url}/handoff/begin", {"peer": self.self_peer.to_dict()})
        token = handoff["token"]
        try:
            self.store.install(handoff["records"])
            post_json(f"{successor.url}/handoff/finish", {"token": token})
        except Exception:
            try:
                post_json(f"{successor.url}/handoff/abort", {"token": token})
            except OSError:
                pass
            raise
        # The source now redirects old routes to this live node. If this
        # notification is lost, periodic stabilization will send it again.
        try:
            post_json(f"{successor.url}/notify", {"peer": self.self_peer.to_dict()})
        except OSError:
            pass

    def begin_handoff(self, joining: Peer) -> dict:
        with self._lock:
            predecessor = self._predecessor
            successor = self._successor
        if predecessor is None and successor != self.self_peer:
            raise RuntimeError("owner's predecessor is not known yet; retry join")
        start = predecessor.identifier if predecessor is not None else self.self_peer.identifier
        return self.store.begin_handoff(start, joining)

    def stabilize(self) -> None:
        with self._lock:
            successor = self._successor
            predecessor = self._predecessor
        if successor == self.self_peer:
            if predecessor is None:
                return
            self.set_successor(predecessor)
            successor = predecessor
        response = get_json(f"{successor.url}/predecessor")
        candidate_data = response["predecessor"]
        if candidate_data is not None:
            candidate = Peer.from_dict(candidate_data)
            if candidate != self.self_peer and in_interval(
                candidate.identifier, self.self_peer.identifier, successor.identifier,
                1 << self.bits,
            ):
                self.set_successor(candidate)
                successor = candidate
        post_json(f"{successor.url}/notify", {"peer": self.self_peer.to_dict()})

    def fix_finger(self) -> None:
        if self.bits == 1:
            return
        with self._lock:
            index = self._next_finger
            self._next_finger = 1 + (index % (self.bits - 1))
        target = (self.self_peer.identifier + (1 << index)) % (1 << self.bits)
        owner = Peer.from_dict(lookup(self.snapshot(), target)["owner"])
        with self._lock:
            self._fingers[index] = owner

    def check_predecessor(self) -> None:
        predecessor = self.predecessor()
        if predecessor is None:
            return
        try:
            get_json(f"{predecessor.url}/health", timeout=0.3)
        except OSError:
            with self._lock:
                if self._predecessor == predecessor:
                    self._predecessor = None

    def maintenance_loop(self, stop: threading.Event, interval: float) -> None:
        while not stop.wait(interval):
            for action in (self.stabilize, self.fix_finger, self.check_predecessor):
                try:
                    action()
                except (OSError, RuntimeError, ValueError):
                    # Temporary failures or stale routes are retried next tick.
                    pass
