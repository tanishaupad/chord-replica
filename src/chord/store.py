"""In-memory key/value storage and safe, one-at-a-time join handoffs."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from uuid import uuid4

from .network import Peer
from .ring import hash_identifier, in_interval


@dataclass
class Transfer:
    token: str
    start: int
    end: int
    target: Peer
    started_at: float


@dataclass(frozen=True)
class Record:
    value: str | None
    version: int

    @classmethod
    def from_dict(cls, data: dict) -> "Record":
        value = data["value"]
        version = data["version"]
        if value is not None and not isinstance(value, str):
            raise ValueError("record value must be a string or null")
        if not isinstance(version, int) or version < 1:
            raise ValueError("invalid record version")
        return cls(value, version)

    def to_dict(self) -> dict:
        return {"value": self.value, "version": self.version}


class Store:
    def __init__(self, bits: int, owner_id: int):
        self.bits = bits
        self.owner_id = owner_id
        self._records: dict[str, Record] = {}
        self._generation = 0
        self._replicas: dict[int, dict[str, Record]] = {}
        self._replica_generations: dict[int, int] = {}
        self._requests: dict[str, dict] = {}
        self._replica_requests: dict[int, dict[str, dict]] = {}
        self._lock = threading.RLock()
        self._pending: Transfer | None = None
        self._redirects: list[Transfer] = []
        self._completed: set[str] = set()

    def operate(self, action: str, key: str, value: str | None = None,
                request_id: str | None = None) -> dict:
        if action not in ("get", "put", "delete") or not key:
            raise ValueError("invalid record operation")
        if action == "put" and not isinstance(value, str):
            raise ValueError("put requires a string value")
        if request_id is not None and (not isinstance(request_id, str) or not 1 <= len(request_id) <= 128):
            raise ValueError("request ID must be a nonempty string of at most 128 characters")
        identifier = hash_identifier(key, self.bits)
        modulus = 1 << self.bits
        with self._lock:
            pending = self._pending
            if pending and in_interval(identifier, pending.start, pending.end, modulus, include_end=True):
                raise RuntimeError("key range is being transferred; retry shortly")
            for transfer in reversed(self._redirects):
                if in_interval(identifier, transfer.start, transfer.end, modulus, include_end=True):
                    return {"redirect": transfer.target.to_dict()}
            if action == "get":
                record = self._records.get(key)
                return {"found": record is not None and record.value is not None,
                        "value": record.value if record is not None else None}
            request_id = request_id or uuid4().hex
            previous = self._requests.get(request_id)
            if previous is not None:
                if (previous["action"], previous["key"], previous["value"]) != (action, key, value):
                    raise ValueError("request ID was already used for a different operation")
                return dict(previous["result"])
            old = self._records.get(key)
            next_version = old.version + 1 if old is not None else 1
            if action == "delete":
                self._records[key] = Record(None, next_version)
                self._generation += 1
                result = {"deleted": old is not None and old.value is not None,
                          "request_id": request_id, "version": next_version}
            else:
                self._records[key] = Record(value, next_version)
                self._generation += 1
                result = {"stored": True, "request_id": request_id, "version": next_version}
            self._requests[request_id] = {
                "action": action, "key": key, "value": value, "result": result,
            }
            return dict(result)

    def begin_handoff(self, start: int, joining: Peer) -> dict:
        modulus = 1 << self.bits
        if joining.identifier == self.owner_id or (
            start != self.owner_id
            and not in_interval(joining.identifier, start, self.owner_id, modulus)
        ):
            raise ValueError("joining node is outside this node's owned range")
        with self._lock:
            if self._pending is not None:
                if self._pending.target != joining or self._pending.start != start:
                    raise RuntimeError("another handoff is in progress")
                transfer = self._pending
            else:
                transfer = Transfer(uuid4().hex, start, joining.identifier, joining, time.monotonic())
                self._pending = transfer
            records = {
                key: record.to_dict() for key, record in self._records.items()
                if in_interval(hash_identifier(key, self.bits), start, joining.identifier, modulus, include_end=True)
            }
            requests = {request_id: dict(entry) for request_id, entry in self._requests.items()
                        if in_interval(hash_identifier(entry["key"], self.bits), start,
                                       joining.identifier, modulus, include_end=True)}
            return {"token": transfer.token, "records": records, "requests": requests}

    def install(self, records: dict[str, dict], requests: dict[str, dict] | None = None) -> None:
        parsed = {key: Record.from_dict(value) for key, value in records.items()}
        if not all(isinstance(key, str) and key for key in parsed):
            raise ValueError("invalid handoff key")
        requests = requests or {}
        for request_id, entry in requests.items():
            if not isinstance(request_id, str) or not isinstance(entry, dict) or entry.get("key") not in parsed:
                raise ValueError("invalid handoff request ledger")
        with self._lock:
            for key, record in parsed.items():
                old = self._records.get(key)
                if old is None or record.version > old.version:
                    self._records[key] = record
                    self._generation += 1
            for request_id, entry in requests.items():
                self._requests.setdefault(request_id, dict(entry))

    def finish_handoff(self, token: str) -> None:
        with self._lock:
            if token in self._completed:
                return
            transfer = self._require_transfer(token)
            for key in list(self._records):
                if in_interval(hash_identifier(key, self.bits), transfer.start, transfer.end, 1 << self.bits, include_end=True):
                    del self._records[key]
                    self._generation += 1
            for request_id, entry in list(self._requests.items()):
                if in_interval(hash_identifier(entry["key"], self.bits), transfer.start,
                               transfer.end, 1 << self.bits, include_end=True):
                    del self._requests[request_id]
                    self._generation += 1
            self._redirects.append(transfer)
            self._completed.add(token)
            self._pending = None

    def abort_handoff(self, token: str) -> None:
        with self._lock:
            if token in self._completed:
                return
            self._require_transfer(token)
            self._pending = None

    def _require_transfer(self, token: str) -> Transfer:
        if self._pending is None or self._pending.token != token:
            raise ValueError("unknown handoff token")
        return self._pending

    def count(self) -> int:
        with self._lock:
            return sum(record.value is not None for record in self._records.values())

    def has_pending_handoff(self) -> bool:
        with self._lock:
            return self._pending is not None

    def expire_handoff(self, max_age: float, now: float | None = None) -> bool:
        with self._lock:
            if self._pending is None:
                return False
            current = time.monotonic() if now is None else now
            if current - self._pending.started_at < max_age:
                return False
            self._pending = None
            return True

    def handoff_status(self, token: str) -> str:
        with self._lock:
            if token in self._completed:
                return "committed"
            if self._pending is not None and self._pending.token == token:
                return "pending"
            return "unknown"

    def export(self) -> dict[str, dict]:
        with self._lock:
            return {key: record.to_dict() for key, record in self._records.items()}

    def export_requests(self) -> dict[str, dict]:
        with self._lock:
            return {request_id: dict(entry) for request_id, entry in self._requests.items()}

    def snapshot(self) -> dict:
        with self._lock:
            return {"generation": self._generation, "records": self.export(),
                    "requests": self.export_requests()}

    def sync_replica(self, owner_id: int, snapshot: dict) -> None:
        if not isinstance(owner_id, int) or owner_id == self.owner_id:
            raise ValueError("invalid replica owner")
        generation = snapshot["generation"]
        if not isinstance(generation, int) or generation < 0:
            raise ValueError("invalid replica generation")
        records = {key: Record.from_dict(value) for key, value in snapshot["records"].items()}
        requests = snapshot.get("requests", {})
        with self._lock:
            if generation >= self._replica_generations.get(owner_id, -1):
                self._replicas[owner_id] = records
                self._replica_requests[owner_id] = {request_id: dict(entry)
                                                    for request_id, entry in requests.items()}
                self._replica_generations[owner_id] = generation

    def promote_replica(self, owner_id: int) -> int:
        with self._lock:
            if owner_id not in self._replicas:
                return 0
            records = self._replicas.pop(owner_id, {})
            requests = self._replica_requests.pop(owner_id, {})
            self._replica_generations.pop(owner_id, None)
            self._redirects = [transfer for transfer in self._redirects
                               if transfer.target.identifier != owner_id]
            promoted = 0
            for key, record in records.items():
                old = self._records.get(key)
                if old is None or record.version > old.version:
                    self._records[key] = record
                    self._generation += 1
                    promoted += 1
            for request_id, entry in requests.items():
                self._requests.setdefault(request_id, entry)
            return promoted

    def replica_count(self) -> int:
        with self._lock:
            return sum(len(records) for records in self._replicas.values())

    def redirect_targets(self) -> tuple[tuple[int, Peer], ...]:
        with self._lock:
            return tuple({(transfer.start, transfer.target) for transfer in self._redirects})
