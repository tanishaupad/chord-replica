"""In-memory key/value storage and safe, one-at-a-time join handoffs."""

from __future__ import annotations

import threading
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


class Store:
    def __init__(self, bits: int, owner_id: int):
        self.bits = bits
        self.owner_id = owner_id
        self._records: dict[str, str] = {}
        self._lock = threading.RLock()
        self._pending: Transfer | None = None
        self._redirects: list[Transfer] = []
        self._completed: set[str] = set()

    def operate(self, action: str, key: str, value: str | None = None) -> dict:
        if action not in ("get", "put", "delete") or not key:
            raise ValueError("invalid record operation")
        if action == "put" and not isinstance(value, str):
            raise ValueError("put requires a string value")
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
                return {"found": key in self._records, "value": self._records.get(key)}
            if action == "delete":
                return {"deleted": self._records.pop(key, None) is not None}
            self._records[key] = value
            return {"stored": True}

    def begin_handoff(self, start: int, joining: Peer) -> dict:
        modulus = 1 << self.bits
        if joining.identifier == self.owner_id or (
            start != self.owner_id
            and not in_interval(joining.identifier, start, self.owner_id, modulus)
        ):
            raise ValueError("joining node is outside this node's owned range")
        with self._lock:
            if self._pending is not None:
                raise RuntimeError("another handoff is in progress")
            transfer = Transfer(uuid4().hex, start, joining.identifier, joining)
            self._pending = transfer
            records = {
                key: value for key, value in self._records.items()
                if in_interval(hash_identifier(key, self.bits), start, joining.identifier, modulus, include_end=True)
            }
            return {"token": transfer.token, "records": records}

    def install(self, records: dict[str, str]) -> None:
        if not all(isinstance(key, str) and isinstance(value, str) for key, value in records.items()):
            raise ValueError("invalid handoff records")
        with self._lock:
            self._records.update(records)

    def finish_handoff(self, token: str) -> None:
        with self._lock:
            if token in self._completed:
                return
            transfer = self._require_transfer(token)
            for key in list(self._records):
                if in_interval(hash_identifier(key, self.bits), transfer.start, transfer.end, 1 << self.bits, include_end=True):
                    del self._records[key]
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
            return len(self._records)
