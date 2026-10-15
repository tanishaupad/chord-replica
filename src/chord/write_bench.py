"""Compare acknowledged write cost under full-snapshot and delta replication."""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import subprocess
import sys
import time
from urllib.parse import quote
from urllib.request import Request, urlopen

from .network import Peer, get_json
from .recovery_bench import wait_for
from .ring import Ring, hash_identifier


def run_mode(mode: str, base_port: int, keys: list[str], value: str) -> dict:
    peers = [Peer(5, f"http://127.0.0.1:{base_port}"),
             Peer(38, f"http://127.0.0.1:{base_port + 1}")]
    processes = []
    try:
        for index, peer in enumerate(peers):
            command = [sys.executable, "-m", "chord.node", "--id", str(peer.identifier),
                       "--port", str(base_port + index), "--interval", "0.05",
                       "--replication-mode", mode]
            if index:
                command += ["--join", peers[0].url]
            processes.append(subprocess.Popen(command, env=os.environ.copy(),
                                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            wait_for(lambda: get_json(f"{peer.url}/health")["status"] == "ok",
                     8, f"{mode} node {peer.identifier} startup")

        def stable() -> bool:
            states = [get_json(f"{peer.url}/state") for peer in peers]
            return all(state["successor"]["identifier"] != state["self"]["identifier"]
                       and state["predecessor"] is not None for state in states)

        wait_for(stable, 8, f"{mode} ring convergence")
        # Count only the measured writes, excluding initial backup seeding.
        wait_for(lambda: get_json(f"{peers[0].url}/state")["replication"]["full_messages"] > 0,
                 8, f"{mode} initial backup copy")
        before = get_json(f"{peers[0].url}/state")["replication"]
        latencies = []
        for index, key in enumerate(keys):
            request = Request(f"{peers[0].url}/kv?key={quote(key)}",
                              data=json.dumps({"value": value}).encode(),
                              headers={"Content-Type": "application/json",
                                       "X-Request-ID": f"bench-{index}"}, method="PUT")
            started = time.perf_counter()
            with urlopen(request, timeout=5) as response:
                if json.load(response)["version"] != 1:
                    raise RuntimeError("unexpected write version")
            latencies.append((time.perf_counter() - started) * 1000)
        after = get_json(f"{peers[0].url}/state")["replication"]
        ordered = sorted(latencies)
        return {
            "mode": mode, "writes": len(keys),
            "median_write_ms": round(statistics.median(latencies), 3),
            "p95_write_ms": round(ordered[math.ceil(0.95 * len(ordered)) - 1], 3),
            "replication_bytes": after["bytes_sent"] - before["bytes_sent"],
            "full_messages": after["full_messages"] - before["full_messages"],
            "delta_messages": after["delta_messages"] - before["delta_messages"],
        }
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


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare full and delta write replication")
    parser.add_argument("--base-port", type=int, default=8700)
    parser.add_argument("--keys", type=int, default=100)
    parser.add_argument("--value-bytes", type=int, default=100)
    args = parser.parse_args()
    if args.keys < 1 or args.value_bytes < 1 or not 1 <= args.base_port <= 65532:
        parser.error("choose positive keys/value-bytes and a base port between 1 and 65532")
    ring = Ring([5, 38])
    keys = []
    index = 0
    while len(keys) < args.keys:
        key = f"write-bench-{index}"
        if ring.owner(hash_identifier(key, 6)) == 5:
            keys.append(key)
        index += 1
    value = "x" * args.value_bytes
    full = run_mode("full", args.base_port, keys, value)
    delta = run_mode("delta", args.base_port + 2, keys, value)
    print(json.dumps({"full": full, "delta": delta,
                      "bytes_ratio_full_over_delta": round(
                          full["replication_bytes"] / delta["replication_bytes"], 2)}))


if __name__ == "__main__":
    main()
