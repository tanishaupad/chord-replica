"""Live process restart and failover checks for durable nodes."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from chord.network import Peer, get_json, post_json
from chord.ring import Ring, hash_identifier


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(predicate, description, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, KeyError, TypeError) as exc:
            if isinstance(exc, HTTPError):
                exc.close()
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {description}")


def put(peer, key, value, request_id):
    request = Request(f"{peer.url}/kv?key={quote(key)}",
                      data=json.dumps({"value": value}).encode(),
                      headers={"Content-Type": "application/json", "X-Request-ID": request_id},
                      method="PUT")
    with urlopen(request, timeout=2) as response:
        return json.load(response)


class LiveRestartTests(unittest.TestCase):
    def test_source_restarts_during_join_handoff(self):
        ports = [free_port(), free_port()]
        source = Peer(5, f"http://127.0.0.1:{ports[0]}")
        joining = Peer(38, f"http://127.0.0.1:{ports[1]}")
        key = next(f"handoff-restart-{i}" for i in range(1000)
                   if 5 < hash_identifier(f"handoff-restart-{i}", 6) <= 38)
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            source_db = str(Path(directory) / "source.sqlite3")
            joining_db = str(Path(directory) / "joining.sqlite3")

            def launch(peer, db_path, join_url=None):
                command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                           "--port", str(ports[0] if peer == source else ports[1]),
                           "--interval", "0.05", "--db", db_path]
                if join_url:
                    command += ["--join", join_url]
                process = subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                processes.append(process)
                wait_for(lambda: get_json(f"{peer.url}/health", timeout=0.2)["status"] == "ok",
                         f"node {peer.identifier} startup")
                return process

            try:
                original = launch(source, source_db)
                first = put(source, key, "survives-handoff", "handoff-restart-write")
                handoff = post_json(f"{source.url}/handoff/begin", {"peer": joining.to_dict()})
                self.assertIn(key, handoff["records"])
                self.assertIn("handoff-restart-write", handoff["requests"])
                original.kill()
                original.wait(timeout=3)
                launch(source, source_db)
                self.assertEqual(get_json(f"{source.url}/handoff/status?token={handoff['token']}")["status"],
                                 "pending")
                with self.assertRaises(HTTPError) as frozen:
                    put(source, key, "unwanted", "frozen-write")
                self.assertEqual(frozen.exception.code, 503)
                frozen.exception.close()

                launch(joining, joining_db, source.url)
                wait_for(lambda: get_json(
                    f"{source.url}/handoff/status?token={handoff['token']}")["status"] == "committed",
                    "handoff commit after source restart")
                wait_for(lambda: get_json(f"{source.url}/state")["successor"]["identifier"] == 38,
                         "ring convergence after handoff")
                self.assertEqual(get_json(f"{joining.url}/kv?key={quote(key)}")["value"],
                                 "survives-handoff")
                self.assertEqual(put(joining, key, "survives-handoff", "handoff-restart-write")["version"],
                                 first["version"])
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

    def test_backup_restarts_then_survives_owner_crash(self):
        ports = [free_port(), free_port()]
        peers = [Peer(5, f"http://127.0.0.1:{ports[0]}"),
                 Peer(38, f"http://127.0.0.1:{ports[1]}")]
        ring = Ring([5, 38])
        keys = []
        index = 0
        while len(keys) < 10:
            key = f"restart-{index}"
            if ring.owner(hash_identifier(key, 6)) == 5:
                keys.append(key)
            index += 1
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            paths = [str(Path(directory) / f"node-{peer.identifier}.sqlite3") for peer in peers]

            def start(index, joining=False):
                command = [sys.executable, "-m", "chord.node", "--id", str(peers[index].identifier),
                           "--port", str(ports[index]), "--interval", "0.05", "--db", paths[index]]
                if joining:
                    command += ["--join", peers[0].url]
                process = subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                processes.append(process)
                wait_for(lambda: get_json(f"{peers[index].url}/health", timeout=0.2)["status"] == "ok",
                         f"node {peers[index].identifier} startup")
                return process

            try:
                owner = start(0)
                backup = start(1, joining=True)

                def paired():
                    states = [get_json(f"{peer.url}/state", timeout=0.2) for peer in peers]
                    return all(state["successor"]["identifier"] == ring.successor(
                        state["self"]["identifier"]) and state["predecessor"] is not None
                        for state in states)

                wait_for(paired, "two-node convergence")
                first = put(peers[0], keys[0], "before-restart", "restart-write-1")
                self.assertEqual(first["version"], 1)
                wait_for(lambda: get_json(f"{peers[1].url}/state")["replica_count"] > 0,
                         "first backup copy")

                backup.kill()
                backup.wait(timeout=3)
                wait_for(lambda: get_json(f"{peers[0].url}/state")["successor"]["identifier"] == 5,
                         "singleton after backup failure")
                backup = start(1, joining=True)
                wait_for(paired, "ring convergence after backup restart")
                second = put(peers[0], keys[1], "after-restart", "restart-write-2")
                self.assertEqual(second["version"], 1)
                with ThreadPoolExecutor(max_workers=4) as executor:
                    results = list(executor.map(
                        lambda item: put(peers[0], item[1], f"concurrent-{item[0]}",
                                         f"concurrent-write-{item[0]}"),
                        enumerate(keys[2:], start=2)))
                self.assertTrue(all(result["version"] == 1 for result in results))
                wait_for(lambda: get_json(f"{peers[1].url}/state")["replica_count"] >= len(keys),
                         "restarted backup catch-up")

                owner.kill()
                owner.wait(timeout=3)
                def promoted_singleton():
                    state = get_json(f"{peers[1].url}/state")
                    return (state["record_count"] >= len(keys)
                            and state["successor"]["identifier"] == 38)

                wait_for(promoted_singleton, "backup promotion and routing after owner crash")
                values = ["before-restart", "after-restart"] + [f"concurrent-{i}" for i in range(2, len(keys))]
                for key, value in zip(keys, values):
                    self.assertEqual(get_json(f"{peers[1].url}/kv?key={quote(key)}")["value"], value)
                self.assertEqual(put(peers[1], keys[0], "before-restart", "restart-write-1")["version"], 1)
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
