import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError

from chord.network import Peer, build_static_configs, get_json, routing_step
from chord.ring import Ring


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class NetworkTests(unittest.TestCase):
    def test_step_uses_local_fingers(self):
        peers = [Peer(node, f"http://127.0.0.1:{9000 + node}") for node in (5, 17, 38, 52)]
        config = build_static_configs(peers)[0]
        self.assertEqual(routing_step(config, 25)["next"]["identifier"], 17)
        self.assertEqual(routing_step(config, 38)["next"]["identifier"], 17)
        self.assertEqual(routing_step(config, 12)["owner"]["identifier"], 17)

    def test_independent_processes_route_all_identifiers(self):
        ids = [5, 17, 38, 52]
        ring = Ring(ids)
        ports = [free_port() for _ in ids]
        peers = [Peer(node, f"http://127.0.0.1:{port}") for node, port in zip(ids, ports)]
        configs = build_static_configs(peers)
        processes = []
        with tempfile.TemporaryDirectory() as directory:
            try:
                for config, port in zip(configs, ports):
                    path = Path(directory) / f"{config.self_peer.identifier}.json"
                    path.write_text(json.dumps(config.to_dict()))
                    processes.append(
                        subprocess.Popen(
                            [sys.executable, "-m", "chord.node", str(path), "--port", str(port)],
                            env={**os.environ, "PYTHONPATH": "src"},
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE,
                        )
                    )
                deadline = time.monotonic() + 5
                for peer in peers:
                    while True:
                        try:
                            get_json(f"{peer.url}/health", timeout=0.2)
                            break
                        except OSError:
                            if time.monotonic() >= deadline:
                                self.fail(f"node {peer.identifier} did not start")
                            time.sleep(0.02)
                for entry in peers:
                    for identifier in range(ring.modulus):
                        with self.subTest(entry=entry.identifier, identifier=identifier):
                            result = get_json(f"{entry.url}/lookup?identifier={identifier}")
                            self.assertEqual(result["owner"]["identifier"], ring.owner(identifier))
                            self.assertEqual(result["path"][0], entry.identifier)
                            self.assertEqual(result["path"][-1], ring.owner(identifier))
                with self.assertRaises(HTTPError) as invalid:
                    get_json(f"{peers[0].url}/lookup?identifier=64")
                self.assertEqual(invalid.exception.code, 400)
                invalid.exception.close()
            finally:
                for process in processes:
                    process.terminate()
                for process in processes:
                    try:
                        process.communicate(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.communicate()

    def test_live_nodes_join_and_converge(self):
        ids = [5, 38, 17, 52]
        ports = [free_port() for _ in ids]
        peers = [Peer(node, f"http://127.0.0.1:{port}") for node, port in zip(ids, ports)]
        processes = []
        try:
            for index, peer in enumerate(peers):
                command = [
                    sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                    "--port", str(ports[index]), "--interval", "0.05",
                ]
                if index:
                    command += ["--join", peers[index - 1].url]
                processes.append(
                    subprocess.Popen(
                        command,
                        env={**os.environ, "PYTHONPATH": "src"},
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                    )
                )
                ring = Ring(ids[:index + 1])
                deadline = time.monotonic() + 8
                while True:
                    try:
                        states = [get_json(f"{active.url}/state", timeout=0.2) for active in peers[:index + 1]]
                        stable = all(
                            state["successor"]["identifier"] == ring.successor(state["self"]["identifier"])
                            and state["predecessor"] is not None
                            and state["predecessor"]["identifier"] == ring.predecessor(state["self"]["identifier"])
                            for state in states
                        ) if index else len(states) == 1
                        if stable:
                            break
                    except OSError:
                        pass
                    if time.monotonic() >= deadline:
                        self.fail(f"ring did not converge after node {peer.identifier} joined")
                    time.sleep(0.03)
                for entry in peers[:index + 1]:
                    for identifier in range(ring.modulus):
                        with self.subTest(members=ids[:index + 1], entry=entry.identifier, identifier=identifier):
                            result = get_json(f"{entry.url}/lookup?identifier={identifier}")
                            self.assertEqual(result["owner"]["identifier"], ring.owner(identifier))
            deadline = time.monotonic() + 8
            while True:
                states = [get_json(f"{peer.url}/state") for peer in peers]
                if all(
                    [finger["identifier"] for finger in state["fingers"]]
                    == list(Ring(ids).fingers(state["self"]["identifier"]))
                    for state in states
                ):
                    break
                if time.monotonic() >= deadline:
                    self.fail("finger tables did not converge")
                time.sleep(0.05)
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()


if __name__ == "__main__":
    unittest.main()
