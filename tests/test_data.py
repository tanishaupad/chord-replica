import json
import os
import sqlite3
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from chord.network import Peer, get_json, post_json
from chord.membership import MutableNode
from chord.ring import Ring, hash_identifier, in_interval
from chord.store import Store


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def request_json(url, method, payload=None, request_id=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if request_id is not None:
        headers["X-Request-ID"] = request_id
    request = Request(url, data=data, headers=headers, method=method)
    with urlopen(request, timeout=1) as response:
        return json.load(response)


def key_url(peer, key):
    return f"{peer.url}/kv?key={quote(key)}"


class StoreTests(unittest.TestCase):
    def test_delta_ack_loss_retries_without_new_version(self):
        owner = MutableNode(Peer(5, "http://127.0.0.1:9005"))
        backup = Store(6, 38)
        owner.set_successor(Peer(38, "http://127.0.0.1:9038"))
        calls = []
        lose_update_ack = True

        def deliver(url, body):
            nonlocal lose_update_ack
            calls.append(url)
            if url.endswith("/replica/sync"):
                backup.sync_replica(body["owner_id"], body["snapshot"])
            else:
                backup.apply_replica_update(body["owner_id"], body["update"])
                if lose_update_ack:
                    lose_update_ack = False
                    raise OSError("backup applied update but response was lost")
            return {"status": "ok"}

        with patch("chord.membership.post_json", side_effect=deliver):
            owner.operate_record("put", "delta-key", "first", "write-1")
            with self.assertRaises(OSError):
                owner.operate_record("put", "delta-key", "second", "write-2")
            result = owner.operate_record("put", "delta-key", "second", "write-2")
        self.assertEqual(result["version"], 2)
        self.assertEqual(sum(url.endswith("/replica/sync") for url in calls), 1)
        self.assertEqual(sum(url.endswith("/replica/update") for url in calls), 2)
        backup.promote_replica(5)
        self.assertEqual(backup.operate("get", "delta-key")["value"], "second")
        self.assertEqual(backup.operate("put", "delta-key", "second", "write-2"), result)

    def test_periodic_reconciliation_is_not_run_on_every_tick(self):
        node = MutableNode(Peer(5, "http://127.0.0.1:9005"))
        node.set_successor(Peer(38, "http://127.0.0.1:9038"))
        with patch("chord.membership.post_json", return_value={"status": "ok"}) as send:
            with patch("chord.membership.time.monotonic", return_value=100):
                node.reconcile_replica()
                node.reconcile_replica()
            with patch("chord.membership.time.monotonic", return_value=106):
                node.reconcile_replica()
        self.assertEqual(send.call_count, 2)
        self.assertTrue(all(call.args[0].endswith("/replica/sync") for call in send.call_args_list))

    def test_stale_delta_cannot_revive_deleted_value(self):
        owner = Store(6, 5)
        backup = Store(6, 38)
        backup.sync_replica(5, owner.snapshot())
        owner.operate("put", "delta-key", "value", "write-1")
        older = owner.replication_update("write-1")
        owner.operate("delete", "delta-key", request_id="delete-1")
        newer = owner.replication_update("delete-1")
        self.assertFalse(backup.apply_replica_update(5, newer))
        self.assertTrue(backup.apply_replica_update(5, older))
        self.assertTrue(backup.apply_replica_update(5, newer))
        self.assertFalse(backup.apply_replica_update(5, older))
        backup.promote_replica(5)
        self.assertFalse(backup.operate("get", "delta-key")["found"])
        self.assertEqual(backup.snapshot()["records"]["delta-key"]["version"], 2)

    def test_delta_backup_survives_sqlite_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = Store(6, 5)
            backup = Store(6, 38, db_path=str(Path(directory) / "backup.sqlite3"))
            backup.sync_replica(5, owner.snapshot())
            result = owner.operate("put", "delta-key", "saved", "write-1")
            backup.apply_replica_update(5, owner.replication_update("write-1"))
            backup._db.close()
            restored = Store(6, 38, db_path=str(Path(directory) / "backup.sqlite3"))
            restored.promote_replica(5)
            self.assertEqual(restored.operate("get", "delta-key")["value"], "saved")
            self.assertEqual(restored.operate("put", "delta-key", "saved", "write-1"), result)
            restored._db.close()

    def test_empty_backup_requests_full_sync_before_acknowledging_write(self):
        owner = MutableNode(Peer(5, "http://127.0.0.1:9005"))
        owner.set_successor(Peer(38, "http://127.0.0.1:9038"))
        first_backup = Store(6, 38)
        backup = first_backup
        calls = []

        def deliver(url, body):
            nonlocal backup
            calls.append(url)
            if url.endswith("/replica/sync"):
                backup.sync_replica(body["owner_id"], body["snapshot"])
                return {"status": "ok"}
            applied = backup.apply_replica_update(body["owner_id"], body["update"])
            return {"status": "ok" if applied else "needs-sync"}

        with patch("chord.membership.post_json", side_effect=deliver):
            owner.operate_record("put", "old-key", "first", "write-1")
            backup = Store(6, 38)  # The same successor restarted without its data.
            owner.operate_record("put", "new-key", "second", "write-2")
        self.assertEqual(sum(url.endswith("/replica/sync") for url in calls), 2)
        backup.promote_replica(5)
        self.assertEqual(backup.operate("get", "old-key")["value"], "first")
        self.assertEqual(backup.operate("get", "new-key")["value"], "second")

    def test_database_restores_write_and_request_result(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "node.sqlite3")
            first = Store(6, 38, db_path=path)
            result = first.operate("put", "durable", "hello", "retry-me")
            first._db.close()
            restarted = Store(6, 38, db_path=path)
            self.assertEqual(restarted.operate("get", "durable")["value"], "hello")
            self.assertEqual(restarted.operate("put", "durable", "hello", "retry-me"), result)
            self.assertEqual(restarted.snapshot()["records"]["durable"]["version"], 1)
            restarted._db.close()

    def test_write_updates_only_its_record_and_request_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(6, 38, db_path=str(Path(directory) / "node.sqlite3"))
            store.operate("put", "one", "first", "one-request")
            statements = []
            store._db.set_trace_callback(statements.append)
            store.operate("put", "two", "second", "two-request")
            store._db.set_trace_callback(None)
            sql = "\n".join(statements).upper()
            self.assertIn("INSERT INTO PRIMARY_RECORDS", sql)
            self.assertIn("INSERT INTO REQUEST_RESULTS", sql)
            self.assertNotIn("DELETE FROM PRIMARY_RECORDS", sql)
            self.assertNotIn("DELETE FROM REPLICA_RECORDS", sql)
            self.assertEqual(store.operate("get", "one")["value"], "first")
            store._db.close()

    def test_previous_database_format_is_migrated(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "node.sqlite3")
            old_state = {
                "bits": 6, "owner_id": 38, "generation": 1,
                "records": {"saved": {"value": "before-upgrade", "version": 1}},
                "requests": {}, "replicas": {}, "replica_generations": {},
                "replica_requests": {}, "pending": None, "redirects": [], "completed": [],
            }
            db = sqlite3.connect(path)
            with db:
                db.execute("CREATE TABLE state (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
                db.execute("INSERT INTO state VALUES (1, ?)", (json.dumps(old_state),))
            db.close()
            migrated = Store(6, 38, db_path=path)
            self.assertEqual(migrated.operate("get", "saved")["value"], "before-upgrade")
            self.assertIsNone(migrated._db.execute(
                "SELECT name FROM sqlite_master WHERE name = 'state'").fetchone())
            migrated._db.close()

    def test_retry_window_expires_without_dropping_record(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "node.sqlite3")
            with patch("chord.store.time.time", return_value=1000):
                first = Store(6, 38, db_path=path, retry_window=10)
                first.operate("put", "durable", "hello", "retry-me")
                first._db.close()
            with patch("chord.store.time.time", return_value=1011):
                restarted = Store(6, 38, db_path=path, retry_window=10)
                self.assertEqual(restarted.export_requests(), {})
                self.assertEqual(restarted.operate("get", "durable")["value"], "hello")
                self.assertEqual(restarted.operate("put", "durable", "hello", "retry-me")["version"], 2)
                restarted._db.close()

    def test_database_restores_backup_and_handoff_token(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "node.sqlite3")
            store = Store(6, 38, db_path=path)
            store.sync_replica(17, {"generation": 1, "records": {
                "backup-key": {"value": "saved", "version": 1}}, "requests": {}})
            handoff = store.begin_handoff(17, Peer(29, "http://127.0.0.1:9999"))
            store._db.close()
            restarted = Store(6, 38, db_path=path)
            self.assertEqual(restarted.handoff_status(handoff["token"]), "pending")
            self.assertEqual(restarted.promote_replica(17), 1)
            restarted.abort_handoff(handoff["token"])
            self.assertEqual(restarted.operate("get", "backup-key")["value"], "saved")
            restarted._db.close()

    def test_abandoned_handoff_expires_after_database_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "node.sqlite3")
            source = Store(6, 5, db_path=path)
            key = next(f"expired-restart-{i}" for i in range(1000)
                       if 5 < hash_identifier(f"expired-restart-{i}", 6) <= 38)
            source.operate("put", key, "kept", "initial-write")
            transfer = source.begin_handoff(5, Peer(38, "http://127.0.0.1:9038"))
            source._db.close()
            restarted = Store(6, 5, db_path=path)
            self.assertEqual(restarted.handoff_status(transfer["token"]), "pending")
            self.assertTrue(restarted.expire_handoff(10, now=time.time() + 11))
            self.assertEqual(restarted.operate("get", key)["value"], "kept")
            restarted._db.close()

    def test_leave_retries_after_partial_neighbor_update(self):
        node = MutableNode(Peer(17, "http://127.0.0.1:9017"))
        node.set_predecessor(Peer(5, "http://127.0.0.1:9005"))
        node.set_successor(Peer(38, "http://127.0.0.1:9038"))
        node.store.operate("put", "leave-key", "safe", "before-leave")
        calls = []

        def flaky_post(url, body):
            calls.append(url)
            if len(calls) == 2:
                raise OSError("response lost")
            return {"status": "ok"}

        with patch("chord.membership.post_json", side_effect=flaky_post):
            with self.assertRaises(OSError):
                node.leave()
            with self.assertRaises(RuntimeError):
                node.operate_record("put", "leave-key", "unsafe", "during-leave")
            node.leave()
        self.assertTrue(node.stop_requested.is_set())
        self.assertEqual(node.store.operate("get", "leave-key")["value"], "safe")
        self.assertEqual(len(calls), 5)

    def test_crash_after_handoff_commit_restores_source_backup(self):
        source = MutableNode(Peer(5, "http://127.0.0.1:9005"))
        joining = Peer(38, "http://127.0.0.1:9038")
        target_store = Store(6, 38)
        key = next(f"commit-{i}" for i in range(1000)
                   if 5 < hash_identifier(f"commit-{i}", 6) <= 38)
        source.store.operate("put", key, "survives", "original-write")
        transfer = source.store.begin_handoff(5, joining)
        target_store.install(transfer["records"], transfer["requests"])
        source.store.sync_replica(38, target_store.snapshot())
        source.store.finish_handoff(transfer["token"])
        self.assertIn("redirect", source.store.operate("get", key))
        with patch("chord.membership.get_json", side_effect=OSError("target crashed")):
            source.check_redirects()
        self.assertEqual(source.store.operate("get", key)["value"], "survives")
        self.assertEqual(source.store.operate("put", key, "survives", "original-write")["version"], 1)

    def test_interrupted_http_join_can_abort_then_join(self):
        ports = [free_port(), free_port()]
        first = Peer(5, f"http://127.0.0.1:{ports[0]}")
        second = Peer(38, f"http://127.0.0.1:{ports[1]}")
        processes = []
        key = next(f"http-handoff-{i}" for i in range(1000)
                   if 5 < hash_identifier(f"http-handoff-{i}", 6) <= 38)
        try:
            processes.append(subprocess.Popen(
                [sys.executable, "-m", "chord.node", "--id", "5", "--port", str(ports[0]),
                 "--interval", "0.05"], env={**os.environ, "PYTHONPATH": "src"},
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            ))
            deadline = time.monotonic() + 5
            while True:
                try:
                    get_json(f"{first.url}/health", timeout=0.2)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        self.fail("first node did not start")
                    time.sleep(0.03)
            request_json(key_url(first, key), "PUT", {"value": "safe"}, request_id="handoff-write")
            payload = {"peer": second.to_dict()}
            begun = post_json(f"{first.url}/handoff/begin", payload)
            self.assertEqual(post_json(f"{first.url}/handoff/begin", payload)["token"], begun["token"])
            self.assertEqual(get_json(f"{first.url}/handoff/status?token={begun['token']}")["status"], "pending")
            with self.assertRaises(HTTPError) as unavailable:
                get_json(key_url(first, key))
            self.assertEqual(unavailable.exception.code, 503)
            unavailable.exception.close()
            post_json(f"{first.url}/handoff/abort", {"token": begun["token"]})
            self.assertEqual(get_json(key_url(first, key))["value"], "safe")
            processes.append(subprocess.Popen(
                [sys.executable, "-m", "chord.node", "--id", "38", "--port", str(ports[1]),
                 "--interval", "0.05", "--join", first.url],
                env={**os.environ, "PYTHONPATH": "src"},
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            ))
            deadline = time.monotonic() + 5
            while True:
                try:
                    state = get_json(f"{second.url}/state", timeout=0.2)
                    if state["predecessor"] is not None and get_json(f"{second.url}/health")["status"] == "ok":
                        break
                except OSError:
                    pass
                if time.monotonic() >= deadline:
                    self.fail("join did not resume after aborted handoff")
                time.sleep(0.03)
            self.assertEqual(get_json(key_url(second, key))["value"], "safe")
            repeated = request_json(key_url(second, key), "PUT", {"value": "safe"},
                                    request_id="handoff-write")
            self.assertEqual(repeated["version"], 1)
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
            for process in processes:
                try:
                    process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()

    def test_request_id_survives_handoff_and_duplicate_delete(self):
        source = Store(6, 38)
        target = Store(6, 29)
        key = next(f"retry-{i}" for i in range(1000)
                   if 17 < hash_identifier(f"retry-{i}", 6) <= 29)
        first = source.operate("put", key, "value", "write-1")
        self.assertEqual(first["version"], 1)
        transfer = source.begin_handoff(17, Peer(29, "http://127.0.0.1:9999"))
        target.install(transfer["records"], transfer["requests"])
        source.finish_handoff(transfer["token"])
        self.assertEqual(target.operate("put", key, "value", "write-1"), first)
        self.assertEqual(target.snapshot()["records"][key]["version"], 1)
        with self.assertRaises(ValueError):
            target.operate("put", key, "different", "write-1")
        deleted = target.operate("delete", key, request_id="delete-1")
        self.assertTrue(deleted["deleted"])
        self.assertEqual(target.operate("delete", key, request_id="delete-1"), deleted)
        self.assertEqual(target.snapshot()["records"][key]["version"], 2)

    def test_interrupted_handoff_can_resume_or_expire(self):
        source = Store(6, 38)
        key = next(f"handoff-{i}" for i in range(1000)
                   if 17 < hash_identifier(f"handoff-{i}", 6) <= 29)
        source.operate("put", key, "safe", "initial")
        joining = Peer(29, "http://127.0.0.1:9999")
        first = source.begin_handoff(17, joining)
        self.assertEqual(source.begin_handoff(17, joining)["token"], first["token"])
        self.assertEqual(source.handoff_status(first["token"]), "pending")
        with self.assertRaises(RuntimeError):
            source.operate("put", key, "blocked", "later")
        self.assertTrue(source.expire_handoff(10, now=time.time() + 11))
        self.assertEqual(source.handoff_status(first["token"]), "unknown")
        self.assertEqual(source.operate("get", key)["value"], "safe")
        with self.assertRaises(ValueError):
            source.finish_handoff(first["token"])
        resumed = source.begin_handoff(17, joining)
        self.assertNotEqual(resumed["token"], first["token"])
        source.abort_handoff(resumed["token"])
        self.assertEqual(source.operate("get", key)["value"], "safe")

    def test_replica_ignores_older_snapshot_and_keeps_tombstone(self):
        store = Store(6, 38)
        store.sync_replica(17, {"generation": 2, "records": {
            "deleted": {"value": None, "version": 2},
            "live": {"value": "new", "version": 2},
        }})
        store.sync_replica(17, {"generation": 1, "records": {
            "deleted": {"value": "old", "version": 1},
            "live": {"value": "old", "version": 1},
        }})
        store.promote_replica(17)
        self.assertFalse(store.operate("get", "deleted")["found"])
        self.assertEqual(store.operate("get", "live")["value"], "new")

    def test_handoff_freezes_range_then_redirects(self):
        store = Store(6, 38)
        inside = next(f"key-{i}" for i in range(1000) if 17 < hash_identifier(f"key-{i}", 6) <= 29)
        outside = next(f"other-{i}" for i in range(1000) if 29 < hash_identifier(f"other-{i}", 6) <= 38)
        store.operate("put", inside, "moved")
        store.operate("put", outside, "stays")
        transfer = store.begin_handoff(17, Peer(29, "http://127.0.0.1:9999"))
        self.assertEqual(transfer["records"], {inside: {"value": "moved", "version": 1}})
        with self.assertRaises(RuntimeError):
            store.operate("put", inside, "new")
        self.assertEqual(store.operate("get", outside)["value"], "stays")
        store.finish_handoff(transfer["token"])
        store.finish_handoff(transfer["token"])
        self.assertEqual(store.operate("get", inside)["redirect"]["identifier"], 29)
        self.assertEqual(store.operate("get", outside)["value"], "stays")

    def test_put_get_delete_across_joins(self):
        ids = [5, 38, 17, 52]
        ports = [free_port() for _ in ids]
        peers = [Peer(node, f"http://127.0.0.1:{port}") for node, port in zip(ids, ports)]
        processes = []
        keys = [f"record-{i}" for i in range(24)]
        expected = {key: f"value-{index}" for index, key in enumerate(keys)}
        retry_key = next(f"migrating-{i}" for i in range(1000)
                         if 5 < hash_identifier(f"migrating-{i}", 6) <= 17)
        expected[retry_key] = "stable"
        self.assertEqual(len({Ring(ids).owner(hash_identifier(key, 6)) for key in keys}), 4)
        try:
            for index, peer in enumerate(peers):
                command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                           "--port", str(ports[index]), "--interval", "0.05"]
                if index:
                    command += ["--join", peers[index - 1].url]
                processes.append(subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE))
                ring = Ring(ids[:index + 1])
                deadline = time.monotonic() + 8
                while True:
                    try:
                        states = [get_json(f"{active.url}/state", timeout=0.2) for active in peers[:index + 1]]
                        if index == 0 or all(
                            state["successor"]["identifier"] == ring.successor(state["self"]["identifier"])
                            and state["predecessor"] is not None
                            and state["predecessor"]["identifier"] == ring.predecessor(state["self"]["identifier"])
                            for state in states
                        ):
                            break
                    except OSError:
                        pass
                    if time.monotonic() >= deadline:
                        self.fail(f"ring did not converge after join {peer.identifier}")
                    time.sleep(0.03)
                if index == 0:
                    for key, value in expected.items():
                        request_json(key_url(peer, key), "PUT", {"value": value},
                                     request_id="migrating-write" if key == retry_key else None)
                    expected[keys[0]] = "overwritten"
                    request_json(key_url(peer, keys[0]), "PUT", {"value": "overwritten"})
                    del expected[keys[1]]
                    request_json(key_url(peer, keys[1]), "DELETE")
                for entry in peers[:index + 1]:
                    for key, value in expected.items():
                        with self.subTest(join=index, entry=entry.identifier, key=key):
                            result = get_json(key_url(entry, key))
                            self.assertEqual(result["value"], value)
                            self.assertEqual(result["owner"]["identifier"], ring.owner(hash_identifier(key, 6)))
                repeated = request_json(key_url(peer, retry_key), "PUT", {"value": "stable"},
                                        request_id="migrating-write")
                self.assertEqual(repeated["version"], 1)
                if index == len(peers) - 1:
                    with self.assertRaises(HTTPError) as conflict:
                        request_json(key_url(peers[0], retry_key), "PUT", {"value": "different"},
                                     request_id="migrating-write")
                    self.assertEqual(conflict.exception.code, 400)
                    conflict.exception.close()
                current_states = [get_json(f"{active.url}/state") for active in peers[:index + 1]]
                self.assertEqual(sum(state["record_count"] for state in current_states), len(expected))
            # A stale owner still knows where to send a transferred record.
            moved = next(key for key in expected if in_interval(hash_identifier(key, 6), 5, 38, 64, include_end=True))
            response = post_json(f"{peers[0].url}/record", {"action": "get", "key": moved})
            self.assertIn("redirect", response)
            request_json(key_url(peers[2], moved), "DELETE")
            for entry in peers:
                with self.assertRaises(HTTPError) as missing:
                    get_json(key_url(entry, moved))
                self.assertEqual(missing.exception.code, 404)
                missing.exception.close()
            expected.pop(moved)
            request_json(f"{peers[1].url}/leave", "POST", {})
            deadline = time.monotonic() + 8
            survivors = [peers[index] for index in (0, 2, 3)]
            remaining_ring = Ring([peer.identifier for peer in survivors])
            while True:
                try:
                    states = [get_json(f"{peer.url}/state", timeout=0.2) for peer in survivors]
                    if all(
                        state["successor"]["identifier"] == remaining_ring.successor(state["self"]["identifier"])
                        and state["predecessor"]["identifier"] == remaining_ring.predecessor(state["self"]["identifier"])
                        and [finger["identifier"] for finger in state["fingers"]]
                        == list(remaining_ring.fingers(state["self"]["identifier"]))
                        for state in states
                    ):
                        break
                except (OSError, TypeError):
                    pass
                if time.monotonic() >= deadline:
                    self.fail("ring did not converge after graceful leave")
                time.sleep(0.05)
            for entry in survivors:
                for key, value in expected.items():
                    with self.subTest(after_leave=entry.identifier, key=key):
                        result = get_json(key_url(entry, key))
                        self.assertEqual(result["value"], value)
                        self.assertEqual(result["owner"]["identifier"], remaining_ring.owner(hash_identifier(key, 6)))
            self.assertEqual(sum(state["record_count"] for state in states), len(expected))
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()

    def test_completed_writes_survive_one_abrupt_failure(self):
        ids = [5, 17, 38, 52]
        ports = [free_port() for _ in ids]
        peers = [Peer(node, f"http://127.0.0.1:{port}") for node, port in zip(ids, ports)]
        processes = []
        try:
            for index, peer in enumerate(peers):
                command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                           "--port", str(ports[index]), "--interval", "0.05"]
                if index:
                    command += ["--join", peers[index - 1].url]
                processes.append(subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE))
                deadline = time.monotonic() + 8
                while True:
                    try:
                        get_json(f"{peer.url}/health", timeout=0.2)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            self.fail(f"node {peer.identifier} did not start")
                        time.sleep(0.03)
            ring = Ring(ids)
            deadline = time.monotonic() + 8
            while True:
                try:
                    states = [get_json(f"{peer.url}/state", timeout=0.2) for peer in peers]
                    if all(
                        state["successor"]["identifier"] == ring.successor(state["self"]["identifier"])
                        and state["predecessor"] is not None
                        and state["predecessor"]["identifier"] == ring.predecessor(state["self"]["identifier"])
                        for state in states
                    ) and [peer["identifier"] for peer in states[0]["successors"]][:2] == [17, 38]:
                        break
                except OSError:
                    pass
                if time.monotonic() >= deadline:
                    self.fail("ring or successor list did not converge before failure")
                time.sleep(0.05)
            keys_by_owner = {node: [] for node in ids}
            for index in range(1000):
                key = f"crash-{index}"
                owner = ring.owner(hash_identifier(key, 6))
                if len(keys_by_owner[owner]) < 3:
                    keys_by_owner[owner].append(key)
                if all(len(keys) == 3 for keys in keys_by_owner.values()):
                    break
            expected = {key: f"value-{key}" for keys in keys_by_owner.values() for key in keys}
            retry_key = keys_by_owner[17][1]
            for key, value in expected.items():
                request_json(key_url(peers[0], key), "PUT", {"value": value},
                             request_id="crash-write" if key == retry_key else None)
            deleted = keys_by_owner[17][0]
            request_json(key_url(peers[2], deleted), "DELETE")
            del expected[deleted]
            self.assertGreater(get_json(f"{peers[2].url}/state")["replica_count"], 0)
            processes[1].kill()
            processes[1].wait(timeout=3)
            survivors = [peers[index] for index in (0, 2, 3)]
            remaining_ring = Ring([peer.identifier for peer in survivors])
            deadline = time.monotonic() + 8
            while True:
                try:
                    states = [get_json(f"{peer.url}/state", timeout=0.2) for peer in survivors]
                    if all(
                        state["successor"]["identifier"] == remaining_ring.successor(state["self"]["identifier"])
                        and state["predecessor"] is not None
                        and state["predecessor"]["identifier"] == remaining_ring.predecessor(state["self"]["identifier"])
                        and [finger["identifier"] for finger in state["fingers"]]
                        == list(remaining_ring.fingers(state["self"]["identifier"]))
                        for state in states
                    ):
                        break
                except OSError:
                    pass
                if time.monotonic() >= deadline:
                    self.fail("ring did not recover after abrupt failure")
                time.sleep(0.05)
            for entry in survivors:
                repeated = request_json(key_url(entry, retry_key), "PUT",
                                        {"value": expected[retry_key]}, request_id="crash-write")
                self.assertEqual(repeated["version"], 1)
                for key, value in expected.items():
                    with self.subTest(after_crash=entry.identifier, key=key):
                        result = get_json(key_url(entry, key))
                        self.assertEqual(result["value"], value)
                        self.assertEqual(result["owner"]["identifier"], remaining_ring.owner(hash_identifier(key, 6)))
                with self.assertRaises(HTTPError) as missing:
                    get_json(key_url(entry, deleted))
                self.assertEqual(missing.exception.code, 404)
                missing.exception.close()
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
            for process in processes:
                try:
                    process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()

    def test_two_node_ring_recovers_as_singleton(self):
        ids = [5, 38]
        ports = [free_port() for _ in ids]
        peers = [Peer(node, f"http://127.0.0.1:{port}") for node, port in zip(ids, ports)]
        processes = []
        try:
            for index, peer in enumerate(peers):
                command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                           "--port", str(ports[index]), "--interval", "0.05"]
                if index:
                    command += ["--join", peers[0].url]
                processes.append(subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE))
                deadline = time.monotonic() + 5
                while True:
                    try:
                        get_json(f"{peer.url}/health", timeout=0.2)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            self.fail("node did not start")
                        time.sleep(0.03)
            key = next(f"singleton-{i}" for i in range(1000)
                       if Ring(ids).owner(hash_identifier(f"singleton-{i}", 6)) == 5)
            deadline = time.monotonic() + 5
            while True:
                states = [get_json(f"{peer.url}/state") for peer in peers]
                if all(state["successor"]["identifier"] == ids[1 - index]
                       and state["predecessor"] is not None
                       and state["predecessor"]["identifier"] == ids[1 - index]
                       for index, state in enumerate(states)):
                    break
                if time.monotonic() >= deadline:
                    self.fail("two-node ring did not converge")
                time.sleep(0.03)
            request_json(key_url(peers[1], key), "PUT", {"value": "survives"})
            self.assertGreater(get_json(f"{peers[1].url}/state")["replica_count"], 0)
            processes[0].kill()
            processes[0].wait(timeout=3)
            deadline = time.monotonic() + 5
            while True:
                state = get_json(f"{peers[1].url}/state")
                if state["successor"]["identifier"] == 38 and state["record_count"] == 1:
                    break
                if time.monotonic() >= deadline:
                    self.fail("survivor did not promote the replica")
                time.sleep(0.03)
            self.assertEqual(get_json(key_url(peers[1], key))["value"], "survives")
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
            for process in processes:
                try:
                    process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()


if __name__ == "__main__":
    unittest.main()
