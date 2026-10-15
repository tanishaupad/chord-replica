"""Key/value storage and safe, one-at-a-time join handoffs."""

from __future__ import annotations

import threading
import time
import json
import sqlite3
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
    def __init__(self, bits: int, owner_id: int, *, db_path: str | None = None,
                 retry_window: float = 86400):
        if retry_window <= 0:
            raise ValueError("retry window must be positive")
        self.bits = bits
        self.owner_id = owner_id
        self.retry_window = retry_window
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
        self._db = sqlite3.connect(db_path, check_same_thread=False) if db_path else None
        if self._db is not None:
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS metadata (name TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS primary_records
                    (record_key TEXT PRIMARY KEY, value TEXT, version INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS request_results
                    (request_id TEXT PRIMARY KEY, entry TEXT NOT NULL, expires_at REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS request_expiry ON request_results(expires_at);
                CREATE TABLE IF NOT EXISTS replica_records
                    (owner_id INTEGER NOT NULL, record_key TEXT NOT NULL, value TEXT,
                     version INTEGER NOT NULL, PRIMARY KEY (owner_id, record_key));
                CREATE TABLE IF NOT EXISTS replica_requests
                    (owner_id INTEGER NOT NULL, request_id TEXT NOT NULL, entry TEXT NOT NULL,
                     PRIMARY KEY (owner_id, request_id));
                CREATE TABLE IF NOT EXISTS replica_generations
                    (owner_id INTEGER PRIMARY KEY, generation INTEGER NOT NULL);
            """)
            identity = self._db.execute("SELECT value FROM metadata WHERE name = 'bits'").fetchone()
            if identity is not None:
                self._load_tables()
            else:
                legacy = self._db.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'state'"
                ).fetchone()
                row = self._db.execute("SELECT payload FROM state WHERE id = 1").fetchone() if legacy else None
                if row:
                    self._load(json.loads(row[0]))
                self._persist()

    def _load(self, data: dict) -> None:
        if data["bits"] != self.bits or data["owner_id"] != self.owner_id:
            raise ValueError("database belongs to a different node")
        self._records = {key: Record.from_dict(value) for key, value in data["records"].items()}
        self._generation = data["generation"]
        self._requests = {key: self._normalize_entry(entry)
                          for key, entry in data["requests"].items()}
        self._replicas = {int(owner): {key: Record.from_dict(value) for key, value in records.items()}
                          for owner, records in data["replicas"].items()}
        self._replica_generations = {int(k): v for k, v in data["replica_generations"].items()}
        self._replica_requests = {
            int(owner): {key: self._normalize_entry(entry) for key, entry in requests.items()}
            for owner, requests in data["replica_requests"].items()
        }
        self._pending = self._transfer_from_dict(data.get("pending"))
        self._redirects = [self._transfer_from_dict(value) for value in data.get("redirects", [])]
        self._completed = set(data.get("completed", []))

    @staticmethod
    def _transfer_from_dict(value: dict | None) -> Transfer | None:
        if value is None:
            return None
        return Transfer(value["token"], value["start"], value["end"],
                        Peer.from_dict(value["target"]), value["started_at"])

    @staticmethod
    def _transfer_to_dict(value: Transfer | None) -> dict | None:
        if value is None:
            return None
        return {"token": value.token, "start": value.start, "end": value.end,
                "target": value.target.to_dict(), "started_at": value.started_at}

    def _normalize_entry(self, entry: dict) -> dict:
        result = dict(entry)
        result.setdefault("expires_at", time.time() + self.retry_window)
        return result

    def _load_tables(self) -> None:
        values = {name: json.loads(value) for name, value in self._db.execute(
            "SELECT name, value FROM metadata")}
        if values["bits"] != self.bits or values["owner_id"] != self.owner_id:
            raise ValueError("database belongs to a different node")
        self._generation = values["generation"]
        self._records = {key: Record(value, version) for key, value, version in
                         self._db.execute("SELECT record_key, value, version FROM primary_records")}
        self._requests = {request_id: self._normalize_entry(json.loads(entry)) for request_id, entry in
                          self._db.execute("SELECT request_id, entry FROM request_results")}
        self._replicas = {}
        for owner, key, value, version in self._db.execute(
            "SELECT owner_id, record_key, value, version FROM replica_records"):
            self._replicas.setdefault(owner, {})[key] = Record(value, version)
        self._replica_requests = {}
        for owner, request_id, entry in self._db.execute(
            "SELECT owner_id, request_id, entry FROM replica_requests"):
            self._replica_requests.setdefault(owner, {})[request_id] = self._normalize_entry(json.loads(entry))
        self._replica_generations = dict(self._db.execute(
            "SELECT owner_id, generation FROM replica_generations"))
        self._pending = self._transfer_from_dict(values["pending"])
        self._redirects = [self._transfer_from_dict(value) for value in values["redirects"]]
        self._completed = set(values["completed"])

    def _persist_write(self, key: str, request_id: str) -> None:
        if self._db is None:
            return
        record = self._records[key]
        entry = self._requests[request_id]
        try:
            with self._db:
                self._db.execute("DELETE FROM request_results WHERE expires_at <= ?", (time.time(),))
                self._db.execute(
                    "INSERT INTO primary_records VALUES (?, ?, ?) "
                    "ON CONFLICT(record_key) DO UPDATE SET value=excluded.value, version=excluded.version",
                    (key, record.value, record.version))
                self._db.execute("INSERT INTO request_results VALUES (?, ?, ?)",
                                 (request_id, json.dumps(entry), entry["expires_at"]))
                self._db.execute("UPDATE metadata SET value = ? WHERE name = 'generation'",
                                 (json.dumps(self._generation),))
        except Exception:
            self._load_tables()
            raise

    def _persist_metadata(self) -> None:
        if self._db is None:
            return
        values = {
            "pending": self._transfer_to_dict(self._pending),
            "redirects": [self._transfer_to_dict(value) for value in self._redirects],
            "completed": sorted(self._completed),
        }
        try:
            with self._db:
                self._db.executemany("UPDATE metadata SET value = ? WHERE name = ?",
                                     [(json.dumps(value), name) for name, value in values.items()])
        except Exception:
            self._load_tables()
            raise

    def _persist_replica(self, owner_id: int) -> None:
        if self._db is None:
            return
        try:
            with self._db:
                self._db.execute("DELETE FROM replica_records WHERE owner_id = ?", (owner_id,))
                self._db.executemany("INSERT INTO replica_records VALUES (?, ?, ?, ?)",
                                     [(owner_id, key, record.value, record.version)
                                      for key, record in self._replicas[owner_id].items()])
                self._db.execute("DELETE FROM replica_requests WHERE owner_id = ?", (owner_id,))
                self._db.executemany("INSERT INTO replica_requests VALUES (?, ?, ?)",
                                     [(owner_id, request_id, json.dumps(entry))
                                      for request_id, entry in self._replica_requests[owner_id].items()])
                self._db.execute("INSERT OR REPLACE INTO replica_generations VALUES (?, ?)",
                                 (owner_id, self._replica_generations[owner_id]))
        except Exception:
            self._load_tables()
            raise

    def _persist_replica_update(self, owner_id: int, key: str, request_id: str) -> None:
        if self._db is None:
            return
        record = self._replicas[owner_id][key]
        entry = self._replica_requests[owner_id][request_id]
        try:
            with self._db:
                self._db.execute(
                    "INSERT INTO replica_records VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(owner_id, record_key) DO UPDATE SET "
                    "value=excluded.value, version=excluded.version",
                    (owner_id, key, record.value, record.version))
                self._db.execute(
                    "INSERT INTO replica_requests VALUES (?, ?, ?) "
                    "ON CONFLICT(owner_id, request_id) DO UPDATE SET entry=excluded.entry",
                    (owner_id, request_id, json.dumps(entry)))
                self._db.execute("INSERT OR REPLACE INTO replica_generations VALUES (?, ?)",
                                 (owner_id, self._replica_generations[owner_id]))
        except Exception:
            self._load_tables()
            raise

    def _persist(self) -> None:
        if self._db is None:
            return
        metadata = {
            "bits": self.bits, "owner_id": self.owner_id,
            "generation": self._generation,
            "pending": self._transfer_to_dict(self._pending),
            "redirects": [self._transfer_to_dict(value) for value in self._redirects],
            "completed": sorted(self._completed),
        }
        try:
            with self._db:
                self._db.executemany("INSERT OR REPLACE INTO metadata VALUES (?, ?)",
                                     [(name, json.dumps(value)) for name, value in metadata.items()])
                self._db.execute("DELETE FROM primary_records")
                self._db.executemany("INSERT INTO primary_records VALUES (?, ?, ?)",
                                     [(key, record.value, record.version)
                                      for key, record in self._records.items()])
                self._db.execute("DELETE FROM request_results")
                self._db.executemany("INSERT INTO request_results VALUES (?, ?, ?)",
                                     [(request_id, json.dumps(entry), entry["expires_at"])
                                      for request_id, entry in self._requests.items()])
                self._db.execute("DELETE FROM replica_records")
                self._db.executemany("INSERT INTO replica_records VALUES (?, ?, ?, ?)",
                                     [(owner, key, record.value, record.version)
                                      for owner, records in self._replicas.items()
                                      for key, record in records.items()])
                self._db.execute("DELETE FROM replica_requests")
                self._db.executemany("INSERT INTO replica_requests VALUES (?, ?, ?)",
                                     [(owner, request_id, json.dumps(entry))
                                      for owner, requests in self._replica_requests.items()
                                      for request_id, entry in requests.items()])
                self._db.execute("DELETE FROM replica_generations")
                self._db.executemany("INSERT INTO replica_generations VALUES (?, ?)",
                                     list(self._replica_generations.items()))
                self._db.execute("DROP TABLE IF EXISTS state")
        except Exception:
            if self._db.execute("SELECT 1 FROM metadata WHERE name = 'bits'").fetchone():
                self._load_tables()
            raise

    def _prune_requests(self) -> None:
        now = time.time()
        self._requests = {key: entry for key, entry in self._requests.items()
                          if entry.get("expires_at", now + self.retry_window) > now}
        for owner, entries in self._replica_requests.items():
            self._replica_requests[owner] = {
                key: entry for key, entry in entries.items()
                if entry.get("expires_at", now + self.retry_window) > now
            }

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
            self._prune_requests()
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
                "expires_at": time.time() + self.retry_window,
            }
            self._persist_write(key, request_id)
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
                transfer = Transfer(uuid4().hex, start, joining.identifier, joining, time.time())
                self._pending = transfer
                self._persist_metadata()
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
            self._prune_requests()
            for key, record in parsed.items():
                old = self._records.get(key)
                if old is None or record.version > old.version:
                    self._records[key] = record
                    self._generation += 1
            for request_id, entry in requests.items():
                self._requests.setdefault(request_id, self._normalize_entry(entry))
            self._persist()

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
            self._persist()

    def abort_handoff(self, token: str) -> None:
        with self._lock:
            if token in self._completed:
                return
            self._require_transfer(token)
            self._pending = None
            self._persist_metadata()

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
            current = time.time() if now is None else now
            if current - self._pending.started_at < max_age:
                return False
            self._pending = None
            self._persist_metadata()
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
            self._prune_requests()
            return {request_id: dict(entry) for request_id, entry in self._requests.items()}

    def snapshot(self) -> dict:
        with self._lock:
            return {"generation": self._generation, "records": self.export(),
                    "requests": self.export_requests()}

    def replication_update(self, request_id: str) -> dict:
        """Return the current key state plus one durable write result for a backup."""
        with self._lock:
            entry = self._requests[request_id]
            key = entry["key"]
            return {"generation": self._generation, "key": key,
                    "record": self._records[key].to_dict(), "request_id": request_id,
                    "request": dict(entry)}

    def apply_replica_update(self, owner_id: int, update: dict) -> bool:
        if not isinstance(owner_id, int) or owner_id == self.owner_id:
            raise ValueError("invalid replica owner")
        generation = update["generation"]
        key = update["key"]
        request_id = update["request_id"]
        entry = update["request"]
        record = Record.from_dict(update["record"])
        if (not isinstance(generation, int) or generation < 0
                or not isinstance(key, str) or not key
                or not isinstance(request_id, str) or not request_id
                or not isinstance(entry, dict) or entry.get("key") != key
                or entry.get("action") not in ("put", "delete")
                or not isinstance(entry.get("result"), dict)
                or entry["result"].get("request_id") != request_id
                or not isinstance(entry["result"].get("version"), int)
                or entry["result"]["version"] > record.version):
            raise ValueError("invalid replica update")
        with self._lock:
            current = self._replica_generations.get(owner_id)
            if current is None or generation < current or generation > current + 1:
                return False
            old = self._replicas.setdefault(owner_id, {}).get(key)
            if old is None or record.version >= old.version:
                self._replicas[owner_id][key] = record
            self._replica_requests.setdefault(owner_id, {})[request_id] = self._normalize_entry(entry)
            self._replica_generations[owner_id] = generation
            self._persist_replica_update(owner_id, key, request_id)
            return True

    def sync_replica(self, owner_id: int, snapshot: dict) -> None:
        if not isinstance(owner_id, int) or owner_id == self.owner_id:
            raise ValueError("invalid replica owner")
        generation = snapshot["generation"]
        if not isinstance(generation, int) or generation < 0:
            raise ValueError("invalid replica generation")
        records = {key: Record.from_dict(value) for key, value in snapshot["records"].items()}
        requests = snapshot.get("requests", {})
        with self._lock:
            self._prune_requests()
            if generation >= self._replica_generations.get(owner_id, -1):
                self._replicas[owner_id] = records
                self._replica_requests[owner_id] = {request_id: self._normalize_entry(entry)
                                                    for request_id, entry in requests.items()}
                self._replica_generations[owner_id] = generation
                self._persist_replica(owner_id)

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
            self._persist()
            return promoted

    def replica_count(self) -> int:
        with self._lock:
            return sum(len(records) for records in self._replicas.values())

    def redirect_targets(self) -> tuple[tuple[int, Peer], ...]:
        with self._lock:
            return tuple({(transfer.start, transfer.target) for transfer in self._redirects})
