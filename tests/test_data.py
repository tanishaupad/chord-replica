import json
import os
import socket
import subprocess
import sys
import time
import unittest
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from chord.network import Peer, get_json, post_json
from chord.ring import Ring, hash_identifier, in_interval
from chord.store import Store


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def request_json(url, method, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    request = Request(url, data=data, headers={"Content-Type": "application/json"}, method=method)
    with urlopen(request, timeout=1) as response:
        return json.load(response)


def key_url(peer, key):
    return f"{peer.url}/kv?key={quote(key)}"


class StoreTests(unittest.TestCase):
    def test_handoff_freezes_range_then_redirects(self):
        store = Store(6, 38)
        inside = next(f"key-{i}" for i in range(1000) if 17 < hash_identifier(f"key-{i}", 6) <= 29)
        outside = next(f"other-{i}" for i in range(1000) if 29 < hash_identifier(f"other-{i}", 6) <= 38)
        store.operate("put", inside, "moved")
        store.operate("put", outside, "stays")
        transfer = store.begin_handoff(17, Peer(29, "http://127.0.0.1:9999"))
        self.assertEqual(transfer["records"], {inside: "moved"})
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
                        request_json(key_url(peer, key), "PUT", {"value": value})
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
