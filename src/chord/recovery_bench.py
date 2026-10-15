"""Measure recovery after one failure; characterize two adjacent failures."""

import argparse
import json
import os
import subprocess
import sys
import time
from urllib.parse import quote
from urllib.request import Request, urlopen

from .network import Peer, get_json
from .ring import Ring, hash_identifier


def wait_for(predicate, seconds: float, description: str) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except OSError:
            pass
        time.sleep(0.03)
    raise RuntimeError(f"timed out waiting for {description}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure Chord single-crash recovery")
    parser.add_argument("--base-port", type=int, default=8600)
    parser.add_argument("--keys", type=int, default=8)
    parser.add_argument("--fail-count", type=int, choices=(1, 2), default=1,
                        help="kill the owner, or the owner and its backup")
    args = parser.parse_args()
    if args.keys < 1:
        parser.error("--keys must be positive")
    ids = [5, 17, 38, 52]
    peers = [Peer(identifier, f"http://127.0.0.1:{args.base_port + index}")
             for index, identifier in enumerate(ids)]
    processes = []
    try:
        for index, peer in enumerate(peers):
            command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                       "--port", str(args.base_port + index), "--interval", "0.05"]
            if index:
                command += ["--join", peers[index - 1].url]
            processes.append(subprocess.Popen(command, env=os.environ.copy(),
                                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            wait_for(lambda: get_json(f"{peer.url}/health")["status"] == "ok", 5, "node startup")
        ring = Ring(ids)

        def stable() -> bool:
            states = [get_json(f"{peer.url}/state") for peer in peers]
            return all(
                state["successor"]["identifier"] == ring.successor(state["self"]["identifier"])
                and state["predecessor"] is not None
                and state["predecessor"]["identifier"] == ring.predecessor(state["self"]["identifier"])
                for state in states
            ) and [peer["identifier"] for peer in states[0]["successors"]][:args.fail_count + 1] == (
                [17, 38] if args.fail_count == 1 else [17, 38, 52])

        wait_for(stable, 8, "initial ring convergence")
        keys = []
        index = 0
        while len(keys) < args.keys:
            key = f"recovery-{index}"
            if ring.owner(hash_identifier(key, 6)) == 17:
                keys.append(key)
            index += 1
        for key in keys:
            request = Request(f"{peers[0].url}/kv?key={quote(key)}",
                              data=json.dumps({"value": key}).encode(),
                              headers={"Content-Type": "application/json"}, method="PUT")
            with urlopen(request, timeout=2):
                pass
        failed_indexes = (1,) if args.fail_count == 1 else (1, 2)
        for failed_index in failed_indexes:
            processes[failed_index].kill()
            processes[failed_index].wait(timeout=3)
        started = time.perf_counter()
        survivors = [peer for index, peer in enumerate(peers) if index not in failed_indexes]
        surviving_ring = Ring([peer.identifier for peer in survivors])

        def routing_recovered() -> bool:
            states = [get_json(f"{peer.url}/state", timeout=0.3) for peer in survivors]
            return all(state["successor"]["identifier"] == surviving_ring.successor(
                state["self"]["identifier"]) for state in states)

        def recovered() -> bool:
            if not routing_recovered():
                return False
            for peer in survivors:
                for key in keys:
                    if get_json(f"{peer.url}/kv?key={quote(key)}", timeout=0.3)["value"] != key:
                        return False
            return True

        if args.fail_count == 1:
            wait_for(recovered, 10, "all survivor reads")
            recovered_keys = len(keys)
            routing_converged = True
        else:
            try:
                wait_for(routing_recovered, 5, "survivor routing")
                routing_converged = True
            except RuntimeError:
                routing_converged = False
            recovered_keys = 0
            for key in keys:
                try:
                    if get_json(f"{survivors[0].url}/kv?key={quote(key)}", timeout=0.3)["value"] == key:
                        recovered_keys += 1
                except OSError:
                    pass
        print(json.dumps({"failed_nodes": [peers[index].identifier for index in failed_indexes],
                          "survivors": len(survivors), "keys": len(keys),
                          "recovered_keys": recovered_keys,
                          "routing_converged": routing_converged,
                          "recovery_ms": round((time.perf_counter() - started) * 1000, 3)}))
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    main()
