"""Dynamic Chord membership: join and periodic routing maintenance."""

from __future__ import annotations

import threading
import time
import json
from uuid import uuid4

from .network import NodeConfig, Peer, get_json, lookup, post_json
from .ring import in_interval
from .store import Store


class MutableNode:
    """One peer's local routing state; no complete membership list is stored."""

    def __init__(self, self_peer: Peer, bits: int = 6, *, joining: bool = False,
                 db_path: str | None = None, retry_window: float = 86400,
                 replication_mode: str = "delta"):
        if not 1 <= bits <= 256 or not 0 <= self_peer.identifier < (1 << bits):
            raise ValueError("invalid identifier width or node identifier")
        if replication_mode not in ("delta", "full"):
            raise ValueError("replication mode must be delta or full")
        self.self_peer = self_peer
        self.bits = bits
        self._lock = threading.RLock()
        self._replication_lock = threading.RLock()
        self._seeded_successor: Peer | None = None
        self._last_replica_sync = 0.0
        self._reconcile_interval = 5.0
        self._replication_mode = replication_mode
        self._replication_bytes = 0
        self._replication_messages = {"full": 0, "delta": 0}
        self._successor = self_peer
        self._successors = [self_peer]
        self._predecessor: Peer | None = None
        self._fingers = [self_peer] * bits
        self._next_finger = 1 if bits > 1 else 0
        self._leaving = False
        self._ready = not joining
        self.stop_requested = threading.Event()
        self.store = Store(bits, self_peer.identifier, db_path=db_path, retry_window=retry_window)

    def snapshot(self) -> NodeConfig:
        with self._lock:
            return NodeConfig(self.self_peer, self._successor, tuple(self._fingers),
                              self.bits, tuple(self._successors))

    def predecessor(self) -> Peer | None:
        with self._lock:
            return self._predecessor

    def ready(self) -> bool:
        with self._lock:
            return self._ready

    def set_successor(self, peer: Peer) -> None:
        with self._replication_lock:
            with self._lock:
                if peer != self._successor:
                    self._seeded_successor = None
                self._successor = peer
                self._fingers[0] = peer
                self._successors = [peer] + [candidate for candidate in self._successors
                                             if candidate not in (peer, self.self_peer)][:2]

    def operate_record(self, action: str, key: str, value: str | None = None,
                       request_id: str | None = None) -> dict:
        with self._replication_lock:
            with self._lock:
                if not self._ready:
                    raise RuntimeError("node is joining; retry shortly")
                if self._leaving:
                    raise RuntimeError("node is leaving; retry shortly")
            if action in ("put", "delete") and request_id is None:
                request_id = uuid4().hex
            result = self.store.operate(action, key, value, request_id)
            if action in ("put", "delete") and "redirect" not in result:
                successor = self.snapshot().successor
                if successor != self.self_peer:
                    if self._replication_mode == "full" or self._seeded_successor != successor:
                        self.sync_replica()
                    else:
                        response = self._send_replica(successor, "update", {
                            "owner_id": self.self_peer.identifier,
                            "update": self.store.replication_update(request_id),
                        })
                        if response.get("status") == "needs-sync":
                            self.sync_replica()
            return result

    def _send_replica(self, successor: Peer, kind: str, body: dict) -> dict:
        self._replication_bytes += len(json.dumps(body).encode("utf-8"))
        self._replication_messages["full" if kind == "sync" else "delta"] += 1
        return post_json(f"{successor.url}/replica/{kind}", body)

    def replication_stats(self) -> dict:
        with self._replication_lock:
            return {"mode": self._replication_mode, "bytes_sent": self._replication_bytes,
                    "full_messages": self._replication_messages["full"],
                    "delta_messages": self._replication_messages["delta"]}

    def sync_replica(self) -> None:
        with self._replication_lock:
            successor = self.snapshot().successor
            if successor != self.self_peer:
                self._send_replica(successor, "sync", {
                    "owner_id": self.self_peer.identifier,
                    "snapshot": self.store.snapshot(),
                })
                self._seeded_successor = successor
                self._last_replica_sync = time.monotonic()

    def reconcile_replica(self) -> None:
        with self._replication_lock:
            successor = self.snapshot().successor
            if successor != self.self_peer and (
                successor != self._seeded_successor
                or time.monotonic() - self._last_replica_sync >= self._reconcile_interval
            ):
                self.sync_replica()

    def set_predecessor(self, peer: Peer) -> None:
        with self._lock:
            self._predecessor = peer

    def leave(self) -> None:
        """Hand primary records to the successor before unlinking this peer."""
        with self._lock:
            if self.store.has_pending_handoff():
                raise RuntimeError("a join handoff is in progress")
            self._leaving = True
            successor = self._successor
            predecessor = self._predecessor
        try:
            if successor != self.self_peer:
                if predecessor is None:
                    raise RuntimeError("predecessor is not known; retry shortly")
                post_json(f"{successor.url}/depart/absorb", {
                    "records": self.store.export(), "requests": self.store.export_requests(),
                })
                post_json(f"{successor.url}/depart/predecessor", {"peer": predecessor.to_dict()})
                post_json(f"{predecessor.url}/depart/successor", {"peer": successor.to_dict()})
        except Exception:
            # Keep writes frozen. A repeated /leave resumes the same steps.
            raise
        self.stop_requested.set()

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
        self._seeded_successor = None
        handoff_url = f"{successor.url}/handoff"
        handoff = self._retry_post(f"{handoff_url}/begin", {"peer": self.self_peer.to_dict()})
        token = handoff["token"]
        try:
            self.store.install(handoff["records"], handoff.get("requests", {}))
            # The source holds a backup before it removes the old primary.
            self.sync_replica()
            try:
                self._retry_post(f"{handoff_url}/finish", {"token": token})
            except OSError:
                status = get_json(f"{handoff_url}/status?token={token}")["status"]
                if status != "committed":
                    raise RuntimeError(f"handoff did not commit: {status}")
        except Exception:
            try:
                post_json(f"{handoff_url}/abort", {"token": token})
            except OSError:
                pass
            raise
        with self._lock:
            self._ready = True
        # The source now redirects old routes to this live node. If this
        # notification is lost, periodic stabilization will send it again.
        try:
            post_json(f"{successor.url}/notify", {"peer": self.self_peer.to_dict()})
        except OSError:
            pass
        self.reconcile_replica()

    @staticmethod
    def _retry_post(url: str, body: dict, attempts: int = 3) -> dict:
        for attempt in range(attempts):
            try:
                return post_json(url, body)
            except OSError:
                if attempt == attempts - 1:
                    raise
                time.sleep(0.1)
        raise RuntimeError("unreachable retry state")

    def begin_handoff(self, joining: Peer) -> dict:
        with self._lock:
            predecessor = self._predecessor
            successor = self._successor
        if predecessor is None and successor != self.self_peer:
            raise RuntimeError("owner's predecessor is not known yet; retry join")
        start = predecessor.identifier if predecessor is not None else self.self_peer.identifier
        return self.store.begin_handoff(start, joining)

    def stabilize(self) -> None:
        self.check_successor()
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
        state = get_json(f"{successor.url}/state")
        following = [Peer.from_dict(peer) for peer in state.get("successors", [])]
        if not following:
            following = [Peer.from_dict(state["successor"])]
        with self._lock:
            if self._successor == successor:
                ordered = [successor] + following
                self._successors = []
                for peer in ordered:
                    if peer != self.self_peer and peer not in self._successors:
                        self._successors.append(peer)
                    if len(self._successors) >= 3:
                        break
        self.reconcile_replica()

    def check_successor(self) -> None:
        with self._lock:
            successor = self._successor
            candidates = list(self._successors)
        if successor == self.self_peer:
            return
        try:
            get_json(f"{successor.url}/health", timeout=0.3)
            return
        except OSError:
            pass
        for candidate in candidates:
            if candidate in (self.self_peer, successor):
                continue
            try:
                get_json(f"{candidate.url}/health", timeout=0.3)
                self.set_successor(candidate)
                with self._lock:
                    self._successors = [peer for peer in self._successors if peer != successor]
                return
            except OSError:
                continue
        if self.predecessor() == successor:
            self.set_successor(self.self_peer)
            with self._lock:
                self._successors = [self.self_peer]
            return
        raise RuntimeError("no live successor is known")

    def check_fingers(self) -> None:
        config = self.snapshot()
        for finger in set(config.fingers):
            if finger in (self.self_peer, config.successor):
                continue
            try:
                get_json(f"{finger.url}/health", timeout=0.2)
            except OSError:
                with self._lock:
                    self._fingers = [config.successor if item == finger else item for item in self._fingers]

    def check_redirects(self) -> None:
        predecessor = self.predecessor()
        current_start = predecessor.identifier if predecessor is not None else self.self_peer.identifier
        for start, target in self.store.redirect_targets():
            if start != current_start:
                continue
            try:
                get_json(f"{target.url}/health", timeout=0.2)
            except OSError:
                self.store.promote_replica(target.identifier)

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
            self.store.promote_replica(predecessor.identifier)
            try:
                self.sync_replica()
            except OSError:
                pass

    def maintenance_loop(self, stop: threading.Event, interval: float) -> None:
        while not stop.wait(interval):
            self.store.expire_handoff(max_age=10.0)
            with self._lock:
                if self._leaving:
                    continue
            for action in (self.check_successor, self.check_predecessor,
                           self.check_redirects, self.check_fingers,
                           self.stabilize, self.fix_finger):
                try:
                    action()
                except (OSError, RuntimeError, ValueError):
                    # Temporary failures or stale routes are retried next tick.
                    pass
