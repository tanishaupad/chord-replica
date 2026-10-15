"""Live membership conflicts and one-way network fault scenarios."""

import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit

from chord.network import Peer, get_json, post_json
from chord.ring import Ring, hash_identifier
from test_restart import free_port, put, wait_for


FAULT_DIR = Path(__file__).parent / "fault_injection"


class AdversarialTests(unittest.TestCase):
    def test_concurrent_joins_with_different_sources(self):
        ids = [5, 38, 52, 17, 45]
        peers = {identifier: Peer(identifier, f"http://127.0.0.1:{free_port()}")
                 for identifier in ids}
        processes = []
        key_a = next(f"parallel-a-{i}" for i in range(1000)
                     if 5 < hash_identifier(f"parallel-a-{i}", 6) <= 17)
        key_b = next(f"parallel-b-{i}" for i in range(1000)
                     if 38 < hash_identifier(f"parallel-b-{i}", 6) <= 45)

        def launch(identifier, bootstrap=None, ready=True):
            peer = peers[identifier]
            command = [sys.executable, "-m", "chord.node", "--id", str(identifier),
                       "--port", str(urlsplit(peer.url).port), "--interval", "0.05"]
            if bootstrap is not None:
                command += ["--join", peers[bootstrap].url]
            process = subprocess.Popen(command, env={**os.environ, "PYTHONPATH": "src"},
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            processes.append(process)
            if ready:
                wait_for(lambda: get_json(f"{peer.url}/health", timeout=0.2)["status"] == "ok",
                         f"node {identifier} startup")
            return process

        def stable(active):
            ring = Ring(active)
            for identifier in active:
                state = get_json(f"{peers[identifier].url}/state", timeout=0.2)
                if (state["successor"]["identifier"] != ring.successor(identifier)
                        or state["predecessor"] is None
                        or state["predecessor"]["identifier"] != ring.predecessor(identifier)):
                    return False
            return True

        try:
            launch(5)
            launch(38, 5)
            launch(52, 38)
            wait_for(lambda: stable([5, 38, 52]), "initial ring")
            put(peers[5], key_a, "to-17", "parallel-write-a")
            put(peers[5], key_b, "to-45", "parallel-write-b")
            first = launch(17, 5, ready=False)
            second = launch(45, 5, ready=False)
            wait_for(lambda: stable([5, 17, 38, 45, 52]), "parallel join convergence")
            self.assertIsNone(first.poll())
            self.assertIsNone(second.poll())
            self.assertEqual(get_json(f"{peers[17].url}/kv?key={quote(key_a)}")["value"], "to-17")
            self.assertEqual(get_json(f"{peers[45].url}/kv?key={quote(key_b)}")["value"], "to-45")
            self.assertEqual(put(peers[5], key_a, "to-17", "parallel-write-a")["version"], 1)
            self.assertEqual(put(peers[5], key_b, "to-45", "parallel-write-b")["version"], 1)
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

    def test_one_way_peer_partition_reconverges_after_heal(self):
        peers = {identifier: Peer(identifier, f"http://127.0.0.1:{free_port()}")
                 for identifier in (5, 38)}
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            rule_file = Path(directory) / "block-peer.txt"

            def launch(identifier, bootstrap=None, faulted=False):
                peer = peers[identifier]
                command = [sys.executable, "-m", "chord.node", "--id", str(identifier),
                           "--port", str(urlsplit(peer.url).port), "--interval", "0.05"]
                if bootstrap is not None:
                    command += ["--join", peers[bootstrap].url]
                env = {**os.environ, "PYTHONPATH": "src"}
                if faulted:
                    env["PYTHONPATH"] = f"{FAULT_DIR}:src"
                    env["CHORD_TEST_BLOCK_PREFIX_FILE"] = str(rule_file)
                process = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.PIPE)
                processes.append(process)
                wait_for(lambda: get_json(f"{peer.url}/health", timeout=0.2)["status"] == "ok",
                         f"node {identifier} startup")

            def paired():
                states = {identifier: get_json(f"{peer.url}/state")
                          for identifier, peer in peers.items()}
                return (states[5]["successor"]["identifier"] == 38
                        and states[38]["successor"]["identifier"] == 5)

            try:
                launch(5, faulted=True)
                launch(38, bootstrap=5)
                wait_for(paired, "initial pair")
                rule_file.write_text(peers[38].url, encoding="utf-8")
                wait_for(lambda: get_json(f"{peers[5].url}/state")["successor"]["identifier"] == 5,
                         "one-way partition detection")
                isolated_key = next(f"isolated-{i}" for i in range(1000)
                                    if Ring([5, 38]).owner(hash_identifier(f"isolated-{i}", 6)) == 5)
                self.assertEqual(put(peers[5], isolated_key, "temporarily-unreplicated",
                                     "isolated-write")["version"], 1)
                self.assertEqual(get_json(f"{peers[38].url}/state")["replica_count"], 0)
                rule_file.unlink()
                wait_for(paired, "ring convergence after partition heals")
                wait_for(lambda: get_json(f"{peers[38].url}/state")["replica_count"] >= 1,
                         "backup repair after partition heals")
                key = next(f"healed-{i}" for i in range(1000)
                           if Ring([5, 38]).owner(hash_identifier(f"healed-{i}", 6)) == 5)
                self.assertEqual(put(peers[5], key, "after-heal", "after-heal-write")["version"], 1)
                wait_for(lambda: get_json(f"{peers[38].url}/state")["replica_count"] >= 2,
                         "backup after partition heals")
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

    def test_replication_link_partition_requires_retry_before_ack(self):
        peers = {identifier: Peer(identifier, f"http://127.0.0.1:{free_port()}")
                 for identifier in (5, 38)}
        ring = Ring([5, 38])
        keys = []
        index = 0
        while len(keys) < 2:
            key = f"partition-{index}"
            if ring.owner(hash_identifier(key, 6)) == 5:
                keys.append(key)
            index += 1
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            rule_file = Path(directory) / "block.txt"

            def launch(identifier, bootstrap=None, faulted=False):
                peer = peers[identifier]
                command = [sys.executable, "-m", "chord.node", "--id", str(identifier),
                           "--port", str(urlsplit(peer.url).port), "--interval", "0.05"]
                if bootstrap is not None:
                    command += ["--join", peers[bootstrap].url]
                env = {**os.environ, "PYTHONPATH": "src"}
                if faulted:
                    env["PYTHONPATH"] = f"{FAULT_DIR}:src"
                    env["CHORD_TEST_BLOCK_PREFIX_FILE"] = str(rule_file)
                process = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.PIPE)
                processes.append(process)
                wait_for(lambda: get_json(f"{peer.url}/health", timeout=0.2)["status"] == "ok",
                         f"node {identifier} startup")
                return process

            try:
                owner = launch(5, faulted=True)
                launch(38, bootstrap=5)
                wait_for(lambda: get_json(f"{peers[5].url}/state")["successor"]["identifier"] == 38,
                         "backup placement")
                put(peers[5], keys[0], "safe", "partition-write-1")
                wait_for(lambda: get_json(f"{peers[38].url}/state")["replica_count"] == 1,
                         "initial backup record")

                rule_file.write_text(f"{peers[38].url}/replica/", encoding="utf-8")
                with self.assertRaises(HTTPError) as blocked:
                    put(peers[5], keys[1], "retry-me", "partition-write-2")
                self.assertEqual(blocked.exception.code, 503)
                blocked.exception.close()
                self.assertEqual(get_json(f"{peers[38].url}/state")["replica_count"], 1)

                rule_file.unlink()
                retried = put(peers[5], keys[1], "retry-me", "partition-write-2")
                self.assertEqual(retried["version"], 1)
                wait_for(lambda: get_json(f"{peers[38].url}/state")["replica_count"] == 2,
                         "backup catch-up after link heals")

                owner.kill()
                owner.wait(timeout=3)

                def promoted():
                    state = get_json(f"{peers[38].url}/state")
                    return state["record_count"] == 2 and state["successor"]["identifier"] == 38

                wait_for(promoted, "backup promotion after link heals")
                self.assertEqual(get_json(f"{peers[38].url}/kv?key={quote(keys[0])}")["value"], "safe")
                self.assertEqual(get_json(f"{peers[38].url}/kv?key={quote(keys[1])}")["value"], "retry-me")
                self.assertEqual(put(peers[38], keys[1], "retry-me", "partition-write-2")["version"], 1)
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

    def test_joiner_restart_and_conflicting_join_in_larger_ring(self):
        ids = [5, 38, 52, 17, 29]
        peers = {identifier: Peer(identifier, f"http://127.0.0.1:{free_port()}")
                 for identifier in ids}
        key_a = next(f"join-a-{i}" for i in range(1000)
                     if 5 < hash_identifier(f"join-a-{i}", 6) <= 17)
        key_b = next(f"join-b-{i}" for i in range(1000)
                     if 17 < hash_identifier(f"join-b-{i}", 6) <= 29)
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            joining_db = str(Path(directory) / "node-17.sqlite3")

            def launch(identifier, bootstrap=None, *, hold_finish=False, db=None, ready=True):
                peer = peers[identifier]
                port = urlsplit(peer.url).port
                command = [sys.executable, "-m", "chord.node", "--id", str(identifier),
                           "--port", str(port), "--interval", "0.05"]
                if bootstrap is not None:
                    command += ["--join", peers[bootstrap].url]
                if db is not None:
                    command += ["--db", db]
                env = {**os.environ, "PYTHONPATH": "src"}
                if hold_finish:
                    env["PYTHONPATH"] = f"{FAULT_DIR}:src"
                    env["CHORD_TEST_HOLD_FINISH"] = "1"
                process = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.PIPE)
                processes.append(process)
                if ready:
                    wait_for(lambda: get_json(f"{peer.url}/health", timeout=0.2)["status"] == "ok",
                             f"node {identifier} startup")
                return process

            def stable(active):
                ring = Ring(active)
                for identifier in active:
                    state = get_json(f"{peers[identifier].url}/state", timeout=0.2)
                    if (state["successor"]["identifier"] != ring.successor(identifier)
                            or state["predecessor"] is None
                            or state["predecessor"]["identifier"] != ring.predecessor(identifier)):
                        return False
                return True

            try:
                launch(5)
                launch(38, 5)
                launch(52, 38)
                wait_for(lambda: stable([5, 38, 52]), "initial three-node ring")
                first = put(peers[5], key_a, "moved-to-17", "join-write-a")
                second = put(peers[5], key_b, "moved-to-29", "join-write-b")
                self.assertEqual(first["owner"]["identifier"], 38)
                self.assertEqual(second["owner"]["identifier"], 38)

                source = peers[38]
                handoff = post_json(f"{source.url}/handoff/begin", {"peer": peers[17].to_dict()})
                held = launch(17, 5, hold_finish=True, db=joining_db, ready=False)

                def copied_to_joiner():
                    if not Path(joining_db).exists():
                        return False
                    try:
                        with closing(sqlite3.connect(f"file:{joining_db}?mode=ro", uri=True)) as db:
                            return db.execute("SELECT 1 FROM primary_records WHERE record_key = ?",
                                              (key_a,)).fetchone() is not None
                    except sqlite3.Error:
                        return False

                wait_for(copied_to_joiner, "joining node's durable copy")
                self.assertEqual(get_json(
                    f"{source.url}/handoff/status?token={handoff['token']}")["status"], "pending")

                conflict = launch(29, 5, ready=False)
                wait_for(lambda: conflict.poll() is not None, "conflicting join rejection")
                self.assertNotEqual(conflict.returncode, 0)
                self.assertEqual(get_json(
                    f"{source.url}/handoff/status?token={handoff['token']}")["status"], "pending")

                held.kill()
                held.wait(timeout=3)
                launch(17, 5, db=joining_db)
                wait_for(lambda: stable([5, 17, 38, 52]), "ring after joining-node restart")
                self.assertEqual(get_json(
                    f"{source.url}/handoff/status?token={handoff['token']}")["status"], "committed")
                self.assertEqual(get_json(f"{peers[17].url}/kv?key={quote(key_a)}")["value"], "moved-to-17")
                self.assertEqual(put(peers[5], key_a, "moved-to-17", "join-write-a")["version"], 1)

                launch(29, 5)
                wait_for(lambda: stable([5, 17, 29, 38, 52]), "ring after retrying second join")
                self.assertEqual(get_json(f"{peers[29].url}/kv?key={quote(key_b)}")["value"], "moved-to-29")
                self.assertEqual(put(peers[5], key_b, "moved-to-29", "join-write-b")["version"], 1)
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
